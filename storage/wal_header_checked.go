package storage

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"slices"
)

// Segment format 3. The header is 32 bytes: the 24 of format 2 with another
// flag, the segment's number, and a CRC32C of everything before it. Entries are framed and checksummed as in
// format 2. The checksum finds a changed header by itself, whatever the
// entries say, and the number finds a whole header that belongs to another
// segment (BUG-1264).
const (
	// WALSegmentHeaderLen is how many bytes of a segment file say how it frames
	// its entries: the longest header any format writes.
	WALSegmentHeaderLen = 32
	// walV3FlagFormat3 is set on every format 3 segment, whose walV2FlagFormat2
	// is clear: every earlier build refuses the byte and changes nothing.
	walV3FlagFormat3 byte = 0x04
	// walV3NumberOffset is where the segment's number is.
	walV3NumberOffset = 24
	// walV3ChecksumOffset is where the checksum is; it covers every byte before.
	walV3ChecksumOffset = 28
)

// newWALv3Format is the format of a format 3 segment about to be born under
// number, with a fresh generation. epochID is 0 for a plain segment.
func newWALv3Format(sealedEntries bool, epochID uint64, number int) walSegmentFormat {
	format := newWALv2Format(sealedEntries, epochID)
	format.checked, format.number = true, uint32(number)
	format.header[6] = format.header[6]&^walV2FlagFormat2 | walV3FlagFormat3
	return format
}

// encodedHeader is the header as it is on disk: format.header, and in format 3
// the number and the checksum after it.
func (sf walSegmentFormat) encodedHeader() []byte {
	encoded := append(make([]byte, 0, WALSegmentHeaderLen), sf.header...)
	if !sf.checked {
		return encoded
	}
	encoded = binary.BigEndian.AppendUint32(encoded, sf.number)
	return binary.BigEndian.AppendUint32(encoded, crc32.Checksum(encoded, crc32cTable))
}

// parseWALv3Header checks a format 3 header. The checksum is checked first: a
// header that fails it says nothing else worth reporting.
func parseWALv3Header(header []byte) (walSegmentFormat, error) {
	if len(header) < WALSegmentHeaderLen {
		return walSegmentFormat{}, fmt.Errorf("a segment format 3 header is %d bytes, this has %d", WALSegmentHeaderLen, len(header))
	}
	stored := binary.BigEndian.Uint32(header[walV3ChecksumOffset:])
	if computed := crc32.Checksum(header[:walV3ChecksumOffset], crc32cTable); computed != stored {
		return walSegmentFormat{}, fmt.Errorf("its checksum at offset %d is %08x and its bytes give %08x", walV3ChecksumOffset, stored, computed)
	}
	if !isFileSealedWAL(header) {
		return walSegmentFormat{}, fmt.Errorf("its first 6 bytes %x are not the segment signature", header[:6])
	}
	flags := header[6]
	if flags&^walV2FlagSealed != walV3FlagFormat3 {
		return walSegmentFormat{}, fmt.Errorf("flags %02x at offset 6 are not segment format 3 (04, or 06 when sealed)", flags)
	}
	if header[7] != 0 {
		return walSegmentFormat{}, fmt.Errorf("reserved byte %02x at offset 7 must be 00", header[7])
	}
	format := walSegmentFormat{
		v2:      true,
		checked: true,
		sealed:  flags&walV2FlagSealed != 0,
		header:  append([]byte(nil), header[:walFileHeaderLen]...),
		epochID: binary.BigEndian.Uint64(header[8:16]),
		gen:     binary.BigEndian.Uint64(header[16:24]),
		number:  binary.BigEndian.Uint32(header[walV3NumberOffset:]),
	}
	if format.gen == 0 {
		return walSegmentFormat{}, errors.New("the generation at offset 16 is zero")
	}
	if format.number == 0 {
		return walSegmentFormat{}, fmt.Errorf("the segment number at offset %d is zero", walV3NumberOffset)
	}
	return format, nil
}

// walHeaderRules is what the chain file says about the headers of a log's
// segments. The checksum alone cannot tell a damaged format 3 header from an
// older segment, which has none, so the log records where format 3 starts.
type walHeaderRules struct {
	// checkedFrom is the lowest segment number born in format 3; 0 when none
	// was. Every segment at or above it is format 3 or damaged.
	checkedFrom int
	// emptied are the segments at or above checkedFrom that a repair of their
	// damaged header cut to 0 bytes, in ascending order. Any other 0-byte file
	// there has lost its header.
	emptied []int
}

// readFormat decides how the segment seg in f, of the given size, frames its
// entries. A damaged header is a *walHeaderDamageError.
func (r walHeaderRules) readFormat(f io.ReaderAt, size int64, seg segmentRef) (walSegmentFormat, error) {
	header := make([]byte, min(size, WALSegmentHeaderLen))
	if _, err := f.ReadAt(header, 0); err != nil && size > 0 {
		return walSegmentFormat{}, fmt.Errorf("reading the header of WAL segment %s: %w", seg.name, err)
	}
	format, err := parseWALv3Header(header)
	if err == nil {
		if format.number != uint32(seg.index) {
			return walSegmentFormat{}, &walHeaderDamageError{segment: seg.name, reason: fmt.Sprintf(
				"it is the header of segment %s", segmentFileName(int(format.number)))}
		}
		return format, nil
	}
	if r.checkedFrom == 0 || seg.index < r.checkedFrom {
		return readUncheckedFormat(f, size, seg.name)
	}
	if size == 0 && slices.Contains(r.emptied, seg.index) {
		return walSegmentFormat{}, nil
	}
	return walSegmentFormat{}, &walHeaderDamageError{segment: seg.name, reason: err.Error()}
}

// lowerToHeaders lowers checkedFrom to the lowest of segments, which are in
// index order, that has a whole format 3 header. The chain file is one copy
// and a log without it still opens; its format 3 segments must not be judged
// by the older rules then. It reads one header for each segment below
// checkedFrom, so nothing once the last older segment is gone.
func (r *walHeaderRules) lowerToHeaders(dir string, segments []segmentRef) error {
	for _, seg := range segments {
		if r.checkedFrom != 0 && seg.index >= r.checkedFrom {
			return nil
		}
		header, err := readSegmentHeader(filepath.Join(dir, seg.name))
		if err != nil {
			return fmt.Errorf("reading the header of WAL segment %s: %w", seg.name, err)
		}
		if format, err := parseWALv3Header(header); err == nil && format.number == uint32(seg.index) {
			r.checkedFrom = seg.index
			return nil
		}
	}
	return nil
}

// readSegmentHeader returns the first bytes of the file at path, fewer than a
// header when the file is shorter.
func readSegmentHeader(path string) ([]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	header := make([]byte, WALSegmentHeaderLen)
	n, err := f.ReadAt(header, 0)
	if errors.Is(err, io.EOF) {
		err = nil
	}
	return header[:n], errors.Join(err, f.Close())
}

// keepEmptied drops the emptied segments that are not in segments any more, so
// a number used again after its segment was moved aside is not excused.
func (r *walHeaderRules) keepEmptied(segments []segmentRef) {
	var kept []int
	for _, seg := range segments {
		if slices.Contains(r.emptied, seg.index) {
			kept = append(kept, seg.index)
		}
	}
	r.emptied = kept
}

// afterRepair is the rules a repair that cuts segment index at offset records:
// it moves every later segment aside, and offset 0 leaves the segment empty.
func (r walHeaderRules) afterRepair(index int, offset int64) walHeaderRules {
	var emptied []int
	for _, earlier := range r.emptied {
		if earlier < index {
			emptied = append(emptied, earlier)
		}
	}
	if offset == 0 && r.checkedFrom != 0 && index >= r.checkedFrom {
		emptied = append(emptied, index)
	}
	return walHeaderRules{checkedFrom: r.checkedFrom, emptied: emptied}
}

// encodeEmptied packs segment numbers, 4 big-endian bytes each, or returns nil
// for none so the field is left out.
func encodeEmptied(emptied []int) []byte {
	var encoded []byte
	for _, index := range emptied {
		encoded = binary.BigEndian.AppendUint32(encoded, uint32(index))
	}
	return encoded
}

// decodeHeaderRules reads the rules out of the chain file's fields.
func decodeHeaderRules(checkedFrom int64, emptied []byte) (walHeaderRules, error) {
	if checkedFrom < 0 {
		return walHeaderRules{}, fmt.Errorf("its checked_from is %d, which is no segment number", checkedFrom)
	}
	if len(emptied)%4 != 0 {
		return walHeaderRules{}, fmt.Errorf("its emptied segments are %d bytes, not a whole number of 4-byte numbers", len(emptied))
	}
	rules := walHeaderRules{checkedFrom: int(checkedFrom)}
	for start := 0; start < len(emptied); start += 4 {
		rules.emptied = append(rules.emptied, int(binary.BigEndian.Uint32(emptied[start:])))
	}
	return rules, nil
}

// rules is the log's header rules; a WAL built without an open has none.
func (w *WAL) rules() walHeaderRules {
	if stored := w.headerRules.Load(); stored != nil {
		return *stored
	}
	return walHeaderRules{}
}

// recordCheckedFrom makes it durable that segment index is born in format 3,
// before the segment has a name. A reader that meets the segment therefore
// always meets the record too. It writes only when the record does not already
// cover index: once in the life of a log.
func (w *WAL) recordCheckedFrom(index int) error {
	rules := w.rules()
	if rules.checkedFrom != 0 && rules.checkedFrom <= index {
		return nil
	}
	rules.checkedFrom = index
	record := w.chainRecord()
	record.rules = rules
	if err := writeIncarnationChain(w.dir, record); err != nil {
		return fmt.Errorf("recording that WAL segment %s has a checksummed header: %w", segmentFileName(index), err)
	}
	w.headerRules.Store(&rules)
	return nil
}

// birthFormat is the format of a segment this log gives birth to under number:
// this run's key mode and epoch, a fresh generation, and format 3 when checked.
func (w *WAL) birthFormat(number int, checked bool) walSegmentFormat {
	var epochID uint64
	if w.keys != nil {
		epochID = w.keys.CurrentEpoch()
	}
	if checked {
		return newWALv3Format(w.keys != nil, epochID, number)
	}
	return newWALv2Format(w.keys != nil, epochID)
}

// writesChecked reports whether a segment born now is format 3.
func (w *WAL) writesChecked() bool { return !w.holdFormat2.Load() }

// segmentHeaderFormat is the format header claims, for a caller that has a
// segment's first bytes and neither its number nor the log's rules.
func segmentHeaderFormat(header []byte) (walSegmentFormat, error) {
	if format, err := parseWALv3Header(header); err == nil {
		return format, nil
	}
	return readUncheckedFormat(bytes.NewReader(header), int64(len(header)), "")
}

// claimsFormat3 reports whether header, which failed the format 3 check,
// still says it is one.
func claimsFormat3(header []byte) bool {
	return isFileSealedWAL(header) && header[6]&walV3FlagFormat3 != 0
}
