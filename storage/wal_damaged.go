package storage

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"os"
	"strings"
)

// WALDamagedError is returned when opening a log finds damage in a segment
// that is not a torn tail: a failed checksum, implausible length, non-rising
// sequence or zero word with at least one whole frame after it, and by the
// reader when it finds any known damage while the log is open. The open changes
// nothing on disk; the fields name what it found and what an offline repair
// would discard.
type WALDamagedError struct {
	// Segment is the segment file's name, e.g. wal_00014.log, and Path its
	// full path.
	Segment string
	Path    string
	// Offset is where the scan stopped (or the first frame that failed its
	// check), and Reason the sentence describing the failure.
	Offset int64
	Reason string
	// LastGoodSeq and LastGoodOffset describe the last entry before the
	// damage. LastGoodOffset is -1 when the damage is the segment's first
	// frame; LastGoodSeq is then the last sequence of the segment below, or 0.
	LastGoodSeq    uint64
	LastGoodOffset int64
	// Whole is the number of whole frames found after the damage, with their
	// first and last sequence numbers. It is 0 when the reader refused a lower
	// segment's entry without probing the bytes after it.
	Whole         int
	FirstWholeSeq uint64
	LastWholeSeq  uint64
	// Undecided is true when the probe hit a work cap before it could tell
	// whether whole frames follow; Whole then counts only what it found before
	// the cap.
	Undecided bool
	// BelowNewest is true when the damaged segment is below the newest one.
	BelowNewest bool
	// LaterSegments is how many segment files lie above the damaged one.
	LaterSegments int
	// ChainFloor is the chain's floor when the log was opened: the last link's
	// base or the last skip's end, whichever is higher, or 0 for no chain.
	ChainFloor uint64
	// DiscardBytes is the number of bytes from Offset to the end of the
	// segment, plus every later segment.
	DiscardBytes int64
	// FoundByReader is true when the reader refused damage while the log was
	// open, so its text names the repair command and never claims an open
	// refused it.
	FoundByReader bool
	// HeaderDamaged is true when the damage is the segment's header:
	// Offset is then 0 and every entry of the segment is behind the damage
	// (BUG-1264).
	HeaderDamaged bool
}

// lastGoodEntrySentence states the last entry before damage for refusals.
func lastGoodEntrySentence(seq uint64, offset int64) string {
	switch {
	case offset >= 0:
		return fmt.Sprintf("The last good entry is sequence %d at offset %d.", seq, offset)
	case seq > 0:
		return fmt.Sprintf("The last good entry is sequence %d in an earlier segment.", seq)
	default:
		return "This segment holds no good entry before the damage."
	}
}

// Error explains the damage, the last good entry, the way out and what opening
// would discard.
func (e *WALDamagedError) Error() string {
	var b strings.Builder
	where := "in its middle"
	if e.HeaderDamaged {
		where = "in its segment header"
	}
	fmt.Fprintf(&b, "WAL segment %s is damaged %s (file %s): ", e.Segment, where, e.Path)
	if e.FoundByReader {
		// The same words for every node: a member repairs its log the same way, and an older copy
		// of the log put back under the current store would give acknowledged sequences again
		// (BUG-1265).
		fmt.Fprintf(&b, "the %s. %s The log is damaged there and the entries after the damage cannot be trusted. Stop the node, then run, with the same -config and environment the node starts with, 'hoarddb-server -repair-log %s:%d' to discard the entries from the damage on; it copies what it changes aside first. Keep the data directory: do not put back an older copy of the log, and do not move or delete segments by hand: the node would reuse sequence numbers it already acknowledged",
			e.Reason, lastGoodEntrySentence(e.LastGoodSeq, e.LastGoodOffset), e.Segment, e.Offset)
		return b.String()
	}
	if e.HeaderDamaged {
		fmt.Fprintf(&b, "the %s, so none of its entries can be checked", e.Reason)
	} else {
		if e.LastGoodOffset < 0 {
			b.WriteString("the first entry of this segment failed its check")
		} else {
			fmt.Fprintf(&b, "the %s", e.Reason)
		}
		b.WriteString(e.afterDamage())
	}
	b.WriteString(". ")
	b.WriteString(lastGoodEntrySentence(e.LastGoodSeq, e.LastGoodOffset))
	fmt.Fprintf(&b, " Opening the log would discard everything from offset %d on (%d bytes), so it was not opened and nothing was changed",
		e.Offset, e.DiscardBytes)
	return b.String()
}

// afterDamage says what the open found past the damage, and claims nothing it
// did not find: the bytes after a damaged entry of a lower segment are not
// always searched, and then only the segment files above it are known.
func (e *WALDamagedError) afterDamage() string {
	switch {
	case e.Undecided:
		return ", and the open could not tell within its time budget whether whole entries follow it"
	case e.Whole == 1:
		return fmt.Sprintf(", and 1 whole entry follows it (sequence %d)", e.FirstWholeSeq)
	case e.Whole > 1:
		return fmt.Sprintf(", and %d whole entries follow it (sequences %d to %d)", e.Whole, e.FirstWholeSeq, e.LastWholeSeq)
	case e.LaterSegments == 1:
		return ", and 1 later segment file lies above this one"
	case e.LaterSegments > 1:
		return fmt.Sprintf(", and %d later segment files lie above this one", e.LaterSegments)
	default:
		return ""
	}
}

// walProbeChecksumCapFactor bounds the probe's checksum bytes at this multiple
// of the bytes after the scan stopped. Reaching it refuses with an undecided
// WALDamagedError instead of cutting.
const walProbeChecksumCapFactor = 2

const (
	walProbeWindowBytes   = 1 << 20
	walProbeChecksumChunk = 64 << 10
)

// probeMinFrame is the smallest possible frame for the format: the framing
// plus the minimum body.
func (sf walSegmentFormat) probeMinFrame() int64 {
	if sf.sealed {
		return 8 + walSeqFieldLen + int64(walSealedMinOnDisk)
	}
	return 8 + int64(walMinEntrySize)
}

// walProbeFrame is one whole frame the probe found after the damage.
type walProbeFrame struct {
	offset int64
	size   int64
	seq    uint64
}

// walProbeResult is what the probe found after the scan stopped, with the
// work it did: checksum bytes hashed, direct successor reads and window
// refills.
type walProbeResult struct {
	whole          int
	firstSeq       uint64
	lastSeq        uint64
	undecided      bool
	frames         []walProbeFrame
	checksumBytes  int64
	successorReads int64
	windowRefills  int64
}

// walProbeChecksumObserver, when non-nil, receives the segment name and the
// number of bytes the probe actually checksummed every time a probe returns.
// It is a test seam; production leaves it nil.
var walProbeChecksumObserver func(segment string, bytes int64)

// walProbeWorkObserver, when non-nil, receives the segment name and all three
// work counts every time a probe returns. It is a test seam.
var walProbeWorkObserver func(segment string, checksumBytes, successorReads, windowRefills int64)

func reportWalProbeChecksum(segment string, bytes int64) {
	if walProbeChecksumObserver != nil {
		walProbeChecksumObserver(segment, bytes)
	}
}

func reportWalProbeResult(segment string, res walProbeResult) {
	reportWalProbeChecksum(segment, res.checksumBytes)
	if walProbeWorkObserver != nil {
		walProbeWorkObserver(segment, res.checksumBytes, res.successorReads, res.windowRefills)
	}
}

// walProbeWindow serves the probe's checks from a 1 MiB sliding window so a
// pass over the damaged region does not read the file for each offset.
type walProbeWindow struct {
	f       *os.File
	size    int64
	buf     []byte
	off     int64
	n       int
	refills int64
}

func (w *walProbeWindow) read(offset int64, length int) ([]byte, error) {
	if w.buf == nil {
		w.buf = make([]byte, walProbeWindowBytes)
	}
	if w.n > 0 && offset >= w.off && offset+int64(length) <= w.off+int64(w.n) {
		return w.buf[offset-w.off : offset-w.off+int64(length)], nil
	}
	if offset < 0 || offset+int64(length) > w.size {
		return nil, fmt.Errorf("offset %d length %d is outside the %d-byte segment", offset, length, w.size)
	}
	want := int64(len(w.buf))
	if want > w.size-offset {
		want = w.size - offset
	}
	if want < int64(length) {
		want = int64(length)
	}
	if _, err := w.f.ReadAt(w.buf[:want], offset); err != nil {
		return nil, err
	}
	w.off = offset
	w.n = int(want)
	w.refills++
	return w.buf[:length], nil
}

// walProbeHead is the candidate frame's validated length and clear sequence,
// with the sequence bytes the sealed checksum covers.
type walProbeHead struct {
	checksum   uint32
	seq        uint64
	seqField   [walSeqFieldLen]byte
	payloadLen int64
	end        int64
}

// walProbe walks the bytes after a scan stop looking for a whole frame with a
// plausible length, a rising sequence in the segment's window, a plausible end
// and finally a matching checksum.
type walProbe struct {
	format         walSegmentFormat
	name           string
	f              *os.File
	size           int64
	extentEnd      int64
	lastGood       uint64
	floor          uint64
	n              uint64
	window         walProbeWindow
	checksumBuf    []byte
	checksumBytes  int64
	capBytes       int64
	successorReads int64
	successorCap   int64
	res            walProbeResult
}

// sequenceInProbeWindow reports whether seq lies in (lastGood,
// max(lastGood, floor) + n], with the sum saturating at 2^64 - 1.
func sequenceInProbeWindow(seq, lastGood, floor, n uint64) bool {
	if seq <= lastGood {
		return false
	}
	base := max(lastGood, floor)
	if n > ^uint64(0)-base {
		return true
	}
	return seq <= base+n
}

// headAt applies check 1 (length) and reads the clear sequence for check 2
// from the sliding window.
func (p *walProbe) headAt(offset int64) (walProbeHead, bool, error) {
	if offset < 0 || offset+16 > p.size {
		return walProbeHead{}, false, nil
	}
	framing, err := p.window.read(offset, 16)
	if err != nil {
		return walProbeHead{}, false, fmt.Errorf("reading WAL segment %s at offset %d: %w", p.name, offset, err)
	}
	head, ok := p.parseHead(framing, offset)
	return head, ok, nil
}

// successorHeadAt is check 3's successor read: one direct 16-byte read that
// does not move the sliding window, counted against its own work cap.
func (p *walProbe) successorHeadAt(offset int64) (walProbeHead, bool, error) {
	if offset < 0 || offset+16 > p.size {
		return walProbeHead{}, false, nil
	}
	if p.successorReads >= p.successorCap {
		p.res.undecided = true
		return walProbeHead{}, false, nil
	}
	var framing [16]byte
	if _, err := p.f.ReadAt(framing[:], offset); err != nil {
		return walProbeHead{}, false, fmt.Errorf("reading WAL segment %s at offset %d: %w", p.name, offset, err)
	}
	p.successorReads++
	head, ok := p.parseHead(framing[:], offset)
	return head, ok, nil
}

// parseHead applies check 1 to 16 bytes of a frame's start and returns its
// clear sequence and end.
func (p *walProbe) parseHead(framing []byte, offset int64) (walProbeHead, bool) {
	word := binary.BigEndian.Uint64(framing[:8])
	head := walProbeHead{
		checksum: uint32(word >> 32),
		seq:      binary.BigEndian.Uint64(framing[8:16]),
	}
	copy(head.seqField[:], framing[8:16])
	if head.checksum == 0 {
		return walProbeHead{}, false
	}
	if p.format.sealed {
		onDiskLen := int64(uint32(word))
		if onDiskLen < walSealedMinOnDisk || onDiskLen > int64(walSealedMaxOnDisk) {
			return walProbeHead{}, false
		}
		head.payloadLen = onDiskLen
		head.end = offset + 8 + walSeqFieldLen + onDiskLen
	} else {
		bodyLen, _, _ := decodeWALHeader(word)
		if bodyLen < walMinEntrySize || bodyLen > walMaxEntrySize {
			return walProbeHead{}, false
		}
		head.payloadLen = int64(bodyLen)
		head.end = offset + 8 + int64(bodyLen)
	}
	if head.end > p.size {
		return walProbeHead{}, false
	}
	return head, true
}

// checksumAt computes the frame checksum from the file in chunks, counting
// every byte it hashes so the cap measures the real checksum work.
func (p *walProbe) checksumAt(seqField []byte, offset, length int64) (uint32, error) {
	var sum uint32
	if p.format.v2 {
		var gen [8]byte
		binary.BigEndian.PutUint64(gen[:], p.format.gen)
		sum = crc32.Update(sum, crc32cTable, gen[:])
		p.checksumBytes += int64(len(gen))
	}
	if len(seqField) > 0 {
		sum = crc32.Update(sum, crc32cTable, seqField)
		p.checksumBytes += int64(len(seqField))
	}
	if p.checksumBuf == nil {
		p.checksumBuf = make([]byte, walProbeChecksumChunk)
	}
	for read := int64(0); read < length; {
		n := min(int64(len(p.checksumBuf)), length-read)
		if _, err := p.f.ReadAt(p.checksumBuf[:n], offset+read); err != nil {
			return 0, err
		}
		sum = crc32.Update(sum, crc32cTable, p.checksumBuf[:n])
		p.checksumBytes += n
		read += n
	}
	return sum, nil
}

// verifyChecksum applies check 4, refusing before it hashes anything that
// would take the probe over its checksum-work cap.
func (p *walProbe) verifyChecksum(offset int64, head walProbeHead) (bool, error) {
	var seqField []byte
	payloadOffset := offset + 8
	if p.format.sealed {
		seqField = head.seqField[:]
		payloadOffset = offset + 8 + walSeqFieldLen
	}
	count := head.payloadLen + int64(len(seqField))
	if p.format.v2 {
		count += 8 // the generation checksumAt hashes first
	}
	if p.checksumBytes+count > p.capBytes {
		p.res.undecided = true
		return false, nil
	}
	got, err := p.checksumAt(seqField, payloadOffset, head.payloadLen)
	if err != nil {
		return false, fmt.Errorf("checksumming WAL segment %s at offset %d: %w", p.name, offset, err)
	}
	return got == head.checksum, nil
}

func (p *walProbe) recordFrame(offset int64, head walProbeHead) {
	p.res.frames = append(p.res.frames, walProbeFrame{offset: offset, size: head.end - offset, seq: head.seq})
	p.res.whole = len(p.res.frames)
	if p.res.whole == 1 {
		p.res.firstSeq = head.seq
	}
	p.res.lastSeq = head.seq
}

// walProbeRequest is what the probe needs to look for whole frames after a
// scan stop: the segment, the stop and extent, the last good sequence, the
// chain floor and any bytes before this segment that are still unverified.
type walProbeRequest struct {
	file             *os.File
	name             string
	size             int64
	format           walSegmentFormat
	stop             int64
	extentEnd        int64
	lastGood         uint64
	chainFloor       uint64
	unverifiedBefore int64
}

// probeDamagedMiddle probes offsets after req.stop for at least one whole
// frame. req.extentEnd is the end of the non-zero extent, so zeros after it
// are a zero tail and not damage.
func probeDamagedMiddle(req walProbeRequest) (walProbeResult, error) {
	if req.extentEnd <= req.stop || req.size <= req.stop {
		reportWalProbeResult(req.name, walProbeResult{})
		return walProbeResult{}, nil
	}
	rem := req.size - req.stop
	minFrame := req.format.probeMinFrame()
	unverified := req.unverifiedBefore + rem
	localFrames := (rem-1)/minFrame + 1
	p := &walProbe{
		format:       req.format,
		name:         req.name,
		f:            req.file,
		size:         req.size,
		extentEnd:    req.extentEnd,
		lastGood:     req.lastGood,
		floor:        req.chainFloor,
		n:            uint64((unverified-1)/minFrame + 1),
		capBytes:     rem * walProbeChecksumCapFactor,
		successorCap: 2 * localFrames,
		window:       walProbeWindow{f: req.file, size: req.size},
	}
	res, err := p.walk(req.stop + 1)
	res.checksumBytes = p.checksumBytes
	res.successorReads = p.successorReads
	res.windowRefills = p.window.refills
	reportWalProbeResult(req.name, res)
	return res, err
}

// walk probes offsets from y up to the non-zero extent for whole frames.
func (p *walProbe) walk(y int64) (walProbeResult, error) {
	prevSeq := p.lastGood
outer:
	for y < p.extentEnd {
		head, ok, err := p.headAt(y)
		if err != nil {
			return p.res, err
		}
		if !ok || head.seq <= prevSeq || !sequenceInProbeWindow(head.seq, p.lastGood, p.floor, p.n) {
			y++
			continue
		}
		if head.end < p.extentEnd {
			successor, ok, err := p.successorHeadAt(head.end)
			if err != nil {
				return p.res, err
			}
			if p.res.undecided {
				return p.res, nil
			}
			if !ok || successor.seq <= head.seq || !sequenceInProbeWindow(successor.seq, p.lastGood, p.floor, p.n) {
				y++
				continue
			}
		}
		whole, err := p.verifyChecksum(y, head)
		if err != nil {
			return p.res, err
		}
		if p.res.undecided {
			return p.res, nil
		}
		if !whole {
			y++
			continue
		}
		p.recordFrame(y, head)
		prevSeq = head.seq
		z := head.end
		for z < p.extentEnd {
			next, ok, err := p.headAt(z)
			if err != nil {
				return p.res, err
			}
			if !ok || next.seq <= prevSeq {
				y = z + 1
				continue outer
			}
			whole, err := p.verifyChecksum(z, next)
			if err != nil {
				return p.res, err
			}
			if p.res.undecided {
				return p.res, nil
			}
			if !whole {
				y = z + 1
				continue outer
			}
			p.recordFrame(z, next)
			prevSeq = next.seq
			z = next.end
		}
		break
	}
	return p.res, nil
}
