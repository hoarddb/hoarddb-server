package storage

import (
	"crypto/rand"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
	"math/bits"

	"github.com/hoarddb/hoarddb-server/sealed"
)

// Segment format 2. Release 1.3 writes it, and this build while a return to 1.3
// is allowed (WALOptions.HoldFormat2). A segment has a 24-byte header, plain or
// sealed, laid out like a v1 sealed header: magic, version 0x02 and purpose
// 0x04 unchanged, flags, a reserved zero, the epoch (0 on a plain segment) and
// a random per-segment generation.
//
// The flags byte is what makes a build from before format 2 refuse a v2 log
// rather than truncate it: bytes 0 to 5 are the v1 sealed signature, so that
// build parses the header with sealed.ParseFileHeader, which refuses any flags
// other than 0x00. A new version or purpose byte would have made it read the
// header as a plain entry, fail the CRC and cut the segment to 0.
const (
	// walV2FlagFormat2 is set on every v2 segment.
	walV2FlagFormat2 byte = 0x01
	// walV2FlagSealed is set when the segment's entries are sealed.
	walV2FlagSealed byte = 0x02
)

// walGeneration draws a segment's generation. It is a variable so the tests
// that freeze v2 bytes (the plain fixture, the origin vectors) can fix it; a
// generation is drawn when a segment is born, which happens inside the open,
// before a test could replace the returned WAL's syscall table.
var walGeneration = randomWALGeneration

// randomWALGeneration returns 8 random bytes, never zero. The generation
// guards nothing reachable without recycling, but a zero one would
// read as "no generation" to a later build that recycles. crypto/rand.Read
// cannot fail since Go 1.24 (it aborts the process instead), and go.mod is
// above that, so there is no failure to return.
func randomWALGeneration() uint64 {
	var drawn [8]byte
	for {
		_, _ = rand.Read(drawn[:])
		if gen := binary.BigEndian.Uint64(drawn[:]); gen != 0 {
			return gen
		}
	}
}

// walSegmentFormat is how one segment frames its entries.
type walSegmentFormat struct {
	// v2 is true for a segment whose entries are framed as format 2 frames
	// them: one with a format 2 or a format 3 header.
	v2 bool
	// checked is true for a format 3 header, which carries its own checksum.
	checked bool
	// number is the segment number a format 3 header names.
	number uint32
	// sealed is true when the entries are sealed: every v1 segment with a
	// header, and a v2 one with walV2FlagSealed.
	sealed bool
	// header is the first 24 header bytes, nil for a v1 plain segment. On a
	// sealed segment they start every entry's AAD, in format 3 too.
	header  []byte
	epochID uint64
	// gen is the v2 generation, covered by every entry's CRC; 0 on v1.
	gen uint64
}

// entryStart is the offset of a segment's first entry.
func (sf walSegmentFormat) entryStart() int64 {
	switch {
	case sf.header == nil:
		return 0
	case sf.checked:
		return WALSegmentHeaderLen
	default:
		return walFileHeaderLen
	}
}

// framingLen is the clear framing in front of an entry's checksummed bytes:
// the length+CRC word, plus the clear sequence on a sealed segment.
func (sf walSegmentFormat) framingLen() int64 {
	if sf.sealed {
		return 8 + walSeqFieldLen
	}
	return 8
}

// checksum is the CRC32C an entry's word carries. A v1 entry's covers its
// body (plain) or its on-disk bytes (sealed). A v2 entry's also covers the
// generation, and on a sealed segment the clear sequence, so a stale entry from
// another generation or a torn sequence fails the CRC and reads as the end of
// the log, rather than passing it and failing the AEAD, which is reported as
// corruption. seqField is nil on a plain segment, whose body carries the
// sequence.
func (sf walSegmentFormat) checksum(seqField, payload []byte) uint32 {
	if !sf.v2 {
		return crc32.Checksum(payload, crc32cTable)
	}
	var gen [8]byte
	binary.BigEndian.PutUint64(gen[:], sf.gen)
	sum := crc32.Update(0, crc32cTable, gen[:])
	sum = crc32.Update(sum, crc32cTable, seqField)
	return crc32.Update(sum, crc32cTable, payload)
}

// checksumVerified reports whether a stored checksum must match. Only a v1
// plain entry may carry none: a zero high half was the "no checksum" of the
// build before the checksum existed. In v2 a computed CRC of 0 is verified like
// any other.
func (sf walSegmentFormat) checksumVerified(stored uint32) bool {
	return sf.v2 || sf.sealed || stored != 0
}

// frameWord is the 8-byte word in front of an entry: the length in the low
// half, the checksum in the high half.
func frameWord(length int, checksum uint32) []byte {
	return binary.BigEndian.AppendUint64(make([]byte, 0, 8), uint64(uint32(length))|uint64(checksum)<<32)
}

// newWALv2Format is the format of a segment about to be born in the given key
// mode, with its header and a fresh generation. epochID is 0 for a plain
// segment.
func newWALv2Format(sealedEntries bool, epochID uint64) walSegmentFormat {
	flags := walV2FlagFormat2
	if sealedEntries {
		flags |= walV2FlagSealed
	}
	gen := walGeneration()
	header := make([]byte, 0, walFileHeaderLen)
	header = binary.BigEndian.AppendUint32(header, sealed.Magic)
	header = append(header, sealed.FileVersion, sealed.PurposeWALEntry, flags, 0x00)
	header = binary.BigEndian.AppendUint64(header, epochID)
	header = binary.BigEndian.AppendUint64(header, gen)
	return walSegmentFormat{v2: true, sealed: sealedEntries, header: header, epochID: epochID, gen: gen}
}

// parseWALv2Header checks a v2 header. It is the WAL's own parser:
// sealed.ParseFileHeader stays strict, because its refusal of non-zero flags is
// what stops an old build.
func parseWALv2Header(header []byte) (walSegmentFormat, error) {
	if len(header) < walFileHeaderLen {
		return walSegmentFormat{}, fmt.Errorf("a segment format 2 header is %d bytes, this has %d", walFileHeaderLen, len(header))
	}
	if magic := binary.BigEndian.Uint32(header[0:4]); magic != sealed.Magic {
		return walSegmentFormat{}, fmt.Errorf("bad magic %08x at offset 0", magic)
	}
	if header[4] != sealed.FileVersion || header[5] != sealed.PurposeWALEntry {
		return walSegmentFormat{}, fmt.Errorf("version %02x and purpose %02x at offsets 4 and 5, want %02x and %02x",
			header[4], header[5], sealed.FileVersion, sealed.PurposeWALEntry)
	}
	flags := header[6]
	if flags&walV2FlagFormat2 == 0 || flags&^(walV2FlagFormat2|walV2FlagSealed) != 0 {
		return walSegmentFormat{}, fmt.Errorf("flags %02x at offset 6 are not segment format 2 (01, or 03 when sealed)", flags)
	}
	if header[7] != 0 {
		return walSegmentFormat{}, fmt.Errorf("reserved byte %02x at offset 7 must be 00", header[7])
	}
	gen := binary.BigEndian.Uint64(header[16:24])
	if gen == 0 {
		return walSegmentFormat{}, fmt.Errorf("the generation at offset 16 is zero")
	}
	return walSegmentFormat{
		v2:      true,
		sealed:  flags&walV2FlagSealed != 0,
		header:  append([]byte(nil), header[:walFileHeaderLen]...),
		epochID: binary.BigEndian.Uint64(header[8:16]),
		gen:     gen,
	}, nil
}

// walHeaderDamageError is a segment whose header is not one this log writes.
// A segment at or above checked_from must have a whole format 3 header with
// its own number (walHeaderRules.readFormat). No checksum covers an older
// header, so there it is one that does not parse as the format it claims, is a
// few bits away from the format 2 signature, or parses while its entries are
// framed whole and fail their checksums under it. The open, the reader and the
// repair all treat it as damage at offset 0 of the segment (BUG-1264).
type walHeaderDamageError struct {
	segment string
	reason  string
}

// Error names the segment and what is wrong with its header.
func (e *walHeaderDamageError) Error() string {
	return fmt.Sprintf("WAL segment %s: the %s", e.segment, e.refusalReason())
}

// refusalReason is the damage as a WALDamagedError's Reason, which its text
// puts after "the".
func (e *walHeaderDamageError) refusalReason() string {
	return headerDamageReason(e.reason)
}

// headerDamageReason is the Reason of a refusal for a damaged segment header.
func headerDamageReason(detail string) string {
	return "segment header is not one this log writes (" + detail + ")"
}

// walHeaderNearSignatureBits is how many bits the first six bytes of a segment
// may differ from the format 2 signature and still be read as a damaged
// header rather than a format 1 entry. A format 1 entry starts with its CRC and
// a length below 2^24, so its first six bytes are this close to the signature
// only by a CRC within a bit or two of 00484442: about one segment in 10^8,
// and even then only when that entry does not check out as whole.
const walHeaderNearSignatureBits = 4

// signatureDistance is the number of bits in which header's first six bytes
// differ from the format 2 signature.
func signatureDistance(header []byte) int {
	signature := [6]byte{0x00, 0x48, 0x44, 0x42, 0x02, sealed.PurposeWALEntry}
	distance := 0
	for i, want := range signature {
		distance += bits.OnesCount8(header[i] ^ want)
	}
	return distance
}

// wholeFormat1FirstEntry reports whether f starts with a whole format 1 plain
// entry: a plausible length that fits and a checksum that matches (or none,
// which format 1 allowed).
func wholeFormat1FirstEntry(f io.ReaderAt, size int64) (bool, error) {
	word := make([]byte, 8)
	if _, err := f.ReadAt(word, 0); err != nil {
		return false, err
	}
	bodyLen, checksum, checksummed := decodeWALHeader(binary.BigEndian.Uint64(word))
	if bodyLen < walMinEntrySize || bodyLen > walMaxEntrySize || 8+int64(bodyLen) > size {
		return false, nil
	}
	if !checksummed {
		return true, nil
	}
	body := make([]byte, bodyLen)
	if _, err := f.ReadAt(body, 8); err != nil {
		return false, err
	}
	return crc32.Checksum(body, crc32cTable) == checksum, nil
}

// overwrittenHeader reports whether a segment whose first bytes are far from
// the format 2 signature looks like a format 2 segment whose header was
// overwritten (a sector read back as zeros, ones or other bytes) rather than a
// format 1 one: an entry framed plausibly under either framing right where a
// format 2 segment's first entry starts, or a first length word no format 1
// entry can have with non-zero bytes after the header. A format 1 segment whose
// first entry is whole is told apart by the caller; one cut short inside its
// first entry keeps its plausible length word and is still read as format 1, and
// so is a segment of zeros, which no write left damaged. It goes when the format
// 2 reader goes.
func overwrittenHeader(f io.ReaderAt, size int64) (bool, error) {
	for _, sealedFraming := range []bool{false, true} {
		_, ok, err := plausibleFrameAt(f, size, walFileHeaderLen, sealedFraming)
		if err != nil || ok {
			return ok, err
		}
	}
	word := make([]byte, 8)
	if _, err := f.ReadAt(word, 0); err != nil {
		return false, err
	}
	bodyLen, _, _ := decodeWALHeader(binary.BigEndian.Uint64(word))
	if bodyLen >= walMinEntrySize && bodyLen <= walMaxEntrySize {
		return false, nil
	}
	return anyNonZeroFrom(f, walFileHeaderLen, size)
}

// anyNonZeroFrom reports whether f holds a non-zero byte in [from, size).
func anyNonZeroFrom(f io.ReaderAt, from, size int64) (bool, error) {
	chunk := make([]byte, 64<<10)
	for offset := from; offset < size; {
		n := min(int64(len(chunk)), size-offset)
		if _, err := f.ReadAt(chunk[:n], offset); err != nil {
			return false, err
		}
		for _, b := range chunk[:n] {
			if b != 0 {
				return true, nil
			}
		}
		offset += n
	}
	return false, nil
}

// readUncheckedFormat decides how a segment without a checksummed header, in f
// and of the given size, frames its entries: format 1 or 2, from its first bytes and never from the key source: no header is v1
// plain; a header that sealed.ParseFileHeader accepts is v1 sealed; flag 0x01
// is v2. A header that claims a format and does not parse as it, a v1 sealed
// header carrying a generation (which only v2 writes), and first bytes a few
// bits from the signature that are not a whole format 1 entry are a
// *walHeaderDamageError naming the segment, never a guess. So is a header that
// says format 3, whose check the caller has already seen fail.
func readUncheckedFormat(f io.ReaderAt, size int64, name string) (walSegmentFormat, error) {
	if size < walFileHeaderLen {
		return walSegmentFormat{}, nil
	}
	header := make([]byte, walFileHeaderLen)
	if _, err := f.ReadAt(header, 0); err != nil {
		return walSegmentFormat{}, fmt.Errorf("reading the header of WAL segment %s: %w", name, err)
	}
	if !isFileSealedWAL(header) {
		reason := ""
		if distance := signatureDistance(header); distance <= walHeaderNearSignatureBits {
			reason = fmt.Sprintf("its first 6 bytes %x differ from the segment format 2 signature in %d bits", header[:6], distance)
		} else {
			overwritten, err := overwrittenHeader(f, size)
			if err != nil {
				return walSegmentFormat{}, fmt.Errorf("reading the first bytes of WAL segment %s: %w", name, err)
			}
			if overwritten {
				reason = fmt.Sprintf("its first %d bytes %x are no segment header and start no whole format 1 entry, and entries follow them", walFileHeaderLen, header)
			}
		}
		if reason == "" {
			return walSegmentFormat{}, nil
		}
		whole, err := wholeFormat1FirstEntry(f, size)
		if err != nil {
			return walSegmentFormat{}, fmt.Errorf("reading the first bytes of WAL segment %s: %w", name, err)
		}
		if whole {
			return walSegmentFormat{}, nil
		}
		return walSegmentFormat{}, &walHeaderDamageError{segment: name, reason: reason}
	}
	if claimsFormat3(header) {
		return walSegmentFormat{}, &walHeaderDamageError{segment: name, reason: fmt.Sprintf(
			"flags %02x at offset 6 say segment format 3, and its checksum does not hold", header[6])}
	}
	if header[6]&walV2FlagFormat2 != 0 {
		format, err := parseWALv2Header(header)
		if err != nil {
			return walSegmentFormat{}, &walHeaderDamageError{segment: name, reason: err.Error()}
		}
		return format, nil
	}
	if gen := binary.BigEndian.Uint64(header[16:24]); gen != 0 {
		return walSegmentFormat{}, &walHeaderDamageError{segment: name, reason: fmt.Sprintf(
			"flags %02x at offset 6 say format 1, which has no generation, but offset 16 holds generation %016x", header[6], gen)}
	}
	parsed, err := sealed.ParseFileHeader(header)
	if err != nil {
		return walSegmentFormat{}, &walHeaderDamageError{segment: name, reason: err.Error()}
	}
	return walSegmentFormat{sealed: true, header: header, epochID: parsed.EpochID}, nil
}

// headerMismatch reports whether a v2 segment's first entries fail their
// checks because of its header: under the framing the header claims, the first
// two frames are framed whole with consecutive sequences and both fail their
// checksums (a changed generation fails every frame, a damaged first entry
// leaves the second one whole); or the first frame fails under the claimed
// framing while the first two are framed whole under the other one (a flipped
// sealed flag). A torn first entry has no whole successor.
//
// A format 3 header passed its own checksum, so nothing about the entries can
// say it is damaged: it never mismatches. This function and what only it calls
// (firstEntryMismatch, nearGenerationDelta) go when the format 2 reader goes.
func headerMismatch(f io.ReaderAt, size int64, format walSegmentFormat) (bool, string, error) {
	if format.checked {
		return false, "", nil
	}
	passes, err := framePassesUnder(f, size, walFileHeaderLen, format)
	if err != nil || passes {
		return false, "", err
	}
	mismatch, detail, err := firstEntryMismatch(f, size, format)
	if err != nil || mismatch {
		return mismatch, detail, err
	}
	for _, sealedFraming := range []bool{format.sealed, !format.sealed} {
		first, ok, err := plausibleFrameAt(f, size, walFileHeaderLen, sealedFraming)
		if err != nil {
			return false, "", err
		}
		if !ok {
			continue
		}
		next, ok, err := plausibleFrameAt(f, size, first.end, sealedFraming)
		if err != nil {
			return false, "", err
		}
		// Consecutive sequences, as the entries of one segment are: random bytes
		// framed plausibly twice in a row rarely also count by one.
		if !ok || first.seq == 0 || next.seq != first.seq+1 {
			continue
		}
		if sealedFraming == format.sealed {
			nextPasses, err := framePassesUnder(f, size, first.end, format)
			if err != nil {
				return false, "", err
			}
			if nextPasses {
				continue
			}
		}
		return true, fmt.Sprintf("its entries from offset %d are framed whole as %s entries (sequences %d and %d) but fail their checksums under it: its generation or flags do not match them",
			walFileHeaderLen, framingName(sealedFraming), first.seq, next.seq), nil
	}
	return false, "", nil
}

// firstEntryMismatch is headerMismatch for a segment whose first entry need
// not have a successor, as in a newest segment holding one entry: the first
// entry passes its checksum under the other framing (a flipped sealed flag), or
// under a generation within 2 bits of the header's (a damaged
// generation). A whole entry after it that passes under the header as
// it stands says the first entry, not the header, is damaged.
func firstEntryMismatch(f io.ReaderAt, size int64, format walSegmentFormat) (bool, string, error) {
	other := format
	other.sealed = !format.sealed
	passes, err := framePassesUnder(f, size, walFileHeaderLen, other)
	if err != nil {
		return false, "", err
	}
	if passes {
		return true, fmt.Sprintf("its first entry at offset %d passes its checksum only as a %s entry, which its flags %02x do not say",
			walFileHeaderLen, framingName(other.sealed), format.header[6]), nil
	}
	sums, ok, err := frameChecksumsAt(f, size, walFileHeaderLen, format)
	if err != nil || !ok {
		return false, "", err
	}
	delta, found := nearGenerationDelta(sums.stored^sums.computed, sums.coveredLen)
	if !found {
		return false, "", nil
	}
	nextPasses, err := framePassesUnder(f, size, sums.end, format)
	if err != nil || nextPasses {
		return false, "", err
	}
	return true, fmt.Sprintf("its first entry at offset %d passes its checksum under generation %016x, %d bits from the header's %016x",
		walFileHeaderLen, format.gen^delta, bits.OnesCount64(delta), format.gen), nil
}

// framingName names a framing in a refusal.
func framingName(sealedFraming bool) string {
	if sealedFraming {
		return "sealed"
	}
	return "plain"
}

// nearGenerationDelta returns the change of one or two bits to a generation
// that changes a v2 entry's checksum by diff, for an
// entry whose checksum covers coveredLen bytes after the generation. CRC32C is
// linear: the checksums of two messages of one length differ by the raw CRC of
// their difference, here the generation's change followed by coveredLen zero
// bytes, so no candidate rereads the entry. Two bits bound the false matches: a
// torn entry matches one of the 2,080 nearby generations about once in 2
// million torn first entries, and that refuses (the safe way), never cuts.
func nearGenerationDelta(diff uint32, coveredLen int64) (uint64, bool) {
	shift := crc32cZerosMatrix(coveredLen)
	var single [64]uint32
	byChange := make(map[uint32]int, len(single))
	for i := range single {
		single[i] = shift.apply(crc32cRaw(0, binary.BigEndian.AppendUint64(nil, uint64(1)<<i)))
		if single[i] == diff {
			return uint64(1) << i, true
		}
		byChange[single[i]] = i
	}
	for i := range single {
		if j, ok := byChange[diff^single[i]]; ok && j != i {
			return uint64(1)<<i | uint64(1)<<j, true
		}
	}
	return 0, false
}

// crc32cRaw feeds p to the CRC32C register r without the pre- and
// post-inversion crc32.Update applies, so it is linear in r and p.
func crc32cRaw(r uint32, p []byte) uint32 {
	for _, b := range p {
		r = crc32cTable[byte(r)^b] ^ (r >> 8)
	}
	return r
}

// crc32Matrix is a linear map on CRC registers over GF(2); column i is the
// image of bit i.
type crc32Matrix [32]uint32

// apply maps the register x.
func (m *crc32Matrix) apply(x uint32) uint32 {
	var image uint32
	for i := 0; x != 0; i, x = i+1, x>>1 {
		if x&1 != 0 {
			image ^= m[i]
		}
	}
	return image
}

// then is the map that applies m and then next.
func (m *crc32Matrix) then(next *crc32Matrix) crc32Matrix {
	var composed crc32Matrix
	for i := range m {
		composed[i] = next.apply(m[i])
	}
	return composed
}

// crc32cZerosMatrix is the map that feeds n zero bytes to a raw CRC32C
// register, built by squaring so a 128 MiB entry costs 27 squarings, not a
// pass over 128 MiB.
func crc32cZerosMatrix(n int64) crc32Matrix {
	var power, total crc32Matrix
	for i := range power {
		power[i] = crc32cRaw(uint32(1)<<i, []byte{0})
		total[i] = uint32(1) << i
	}
	for ; n > 0; n >>= 1 {
		if n&1 != 0 {
			total = total.then(&power)
		}
		power = power.then(&power)
	}
	return total
}

// walFrameChecksums are a whole frame's stored checksum, the one its bytes
// give under a format, how many bytes after the generation that checksum
// covers, and where the frame ends.
type walFrameChecksums struct {
	stored, computed uint32
	coveredLen       int64
	end              int64
}

// frameChecksumsAt reads the frame at offset under format's framing; ok is
// false when it is not framed plausibly. No key is needed: the checksum covers
// the on-disk bytes.
func frameChecksumsAt(f io.ReaderAt, size, offset int64, format walSegmentFormat) (walFrameChecksums, bool, error) {
	frame, ok, err := plausibleFrameAt(f, size, offset, format.sealed)
	if err != nil || !ok {
		return walFrameChecksums{}, false, err
	}
	start := offset + 8
	var seqField []byte
	if format.sealed {
		seqField = binary.BigEndian.AppendUint64(nil, frame.seq)
		start += walSeqFieldLen
	}
	payload := make([]byte, frame.end-start)
	if _, err := f.ReadAt(payload, start); err != nil {
		return walFrameChecksums{}, false, err
	}
	word := make([]byte, 8)
	if _, err := f.ReadAt(word, offset); err != nil {
		return walFrameChecksums{}, false, err
	}
	return walFrameChecksums{
		stored:     uint32(binary.BigEndian.Uint64(word) >> 32),
		computed:   format.checksum(seqField, payload),
		coveredLen: int64(len(seqField) + len(payload)),
		end:        frame.end,
	}, true, nil
}

// framePassesUnder reports whether the frame at offset is whole and its
// checksum matches under format.
func framePassesUnder(f io.ReaderAt, size, offset int64, format walSegmentFormat) (bool, error) {
	sums, ok, err := frameChecksumsAt(f, size, offset, format)
	return ok && sums.stored == sums.computed, err
}

// walPlausibleFrame is a frame's sequence and end, read without its checksum.
type walPlausibleFrame struct {
	seq uint64
	end int64
}

// plausibleFrameAt reads the frame at offset under the given framing and
// reports whether its length is plausible and it fits the segment, with a
// non-zero stored checksum. The sequence is the clear one of a sealed frame or
// the first body bytes of a plain one.
func plausibleFrameAt(f io.ReaderAt, size, offset int64, sealedFraming bool) (walPlausibleFrame, bool, error) {
	if offset+16 > size {
		return walPlausibleFrame{}, false, nil
	}
	framing := make([]byte, 16)
	if _, err := f.ReadAt(framing, offset); err != nil {
		return walPlausibleFrame{}, false, err
	}
	word := binary.BigEndian.Uint64(framing[:8])
	if uint32(word>>32) == 0 {
		return walPlausibleFrame{}, false, nil
	}
	length := int64(uint32(word))
	end := offset + 8 + length
	if sealedFraming {
		if length < walSealedMinOnDisk || length > int64(walSealedMaxOnDisk) {
			return walPlausibleFrame{}, false, nil
		}
		end += walSeqFieldLen
	} else if length < walMinEntrySize || length > walMaxEntrySize {
		return walPlausibleFrame{}, false, nil
	}
	if end > size {
		return walPlausibleFrame{}, false, nil
	}
	return walPlausibleFrame{seq: binary.BigEndian.Uint64(framing[8:16]), end: end}, true, nil
}

// IsSealedWALSegmentHeader reports whether header, the first bytes of a WAL
// segment file (WALSegmentHeaderLen of them or more, or the whole file when it
// is shorter), says the segment's entries are sealed: a v1 sealed header, or a
// format 2 or 3 one with the sealed flag. A plain segment has the same layout
// and is not sealed; a v1 plain segment has no header. The server's
// sealed-material check asks this rather than sealed.ParseFileHeader, which
// refuses every v2 header.
func IsSealedWALSegmentHeader(header []byte) bool {
	format, err := segmentHeaderFormat(header)
	return err == nil && format.sealed
}

// IsPlainWALSegmentHeader reports whether header, the first bytes of a WAL
// segment file (as IsSealedWALSegmentHeader takes them), is a segment format 2
// or 3 header without the sealed flag: a segment whose entries are written in
// the clear. A v1 plain segment has no header and
// a file shorter than a header says nothing, so neither is reported; the ring
// log, which never wrote v1, is judged by this.
func IsPlainWALSegmentHeader(header []byte) bool {
	format, err := segmentHeaderFormat(header)
	return err == nil && format.v2 && !format.sealed
}
