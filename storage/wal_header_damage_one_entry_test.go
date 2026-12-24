package storage

import (
	"bytes"
	"fmt"
	"os"
	"testing"
)

// walOneEntryHeaderFlips damage the header of a segment holding one entry:
// one or two bits of the generation every entry's checksum covers, and the
// flag that says whether the entries are sealed. With one entry there is no
// second whole frame to compare, so only the first entry can tell the header
// is wrong.
var walOneEntryHeaderFlips = []struct {
	name  string
	flips [][2]int // offset, mask
}{
	{"generation byte 16 bit 7", [][2]int{{16, 0x80}}},
	{"generation byte 20 bit 0", [][2]int{{20, 0x01}}},
	{"generation byte 23 bit 3", [][2]int{{23, 0x08}}},
	{"generation bytes 17 and 22", [][2]int{{17, 0x04}, {22, 0x40}}},
	{"flags byte 6 sealed bit", [][2]int{{6, 0x02}}},
}

// TestWALOpenRefusesADamagedHeaderOfAOneEntrySegment: the header of a newest
// segment that holds a single acknowledged entry is damaged in its generation
// or its sealed flag. The entry is whole and its checksum matches under a
// header one or two bits away, so this is the header's damage, not a torn
// entry: the open refuses naming the segment and offset 0, changes no byte,
// and the entry's sequence is never given again. Break by deciding header
// damage only from two consecutive whole frames: the open then cuts the
// segment to its header and the next append is given sequence 1.
func TestWALOpenRefusesADamagedHeaderOfAOneEntrySegment(t *testing.T) {
	for _, mode := range walKeyModes {
		for _, flip := range walOneEntryHeaderFlips {
			t.Run(mode.name+"/"+flip.name, func(t *testing.T) {
				keys := mode.keys(t)
				dir := t.TempDir()
				writeFormat2Log(t, dir, keys, 1)
				for _, bit := range flip.flips {
					flipSegmentHeaderBit(t, dir, 1, bit[0], byte(bit[1]))
				}
				requireHeaderDamageRefusal(t, dir, keys, 1, 1, 0)
			})
		}
	}
}

// walHeaderOverwrites replace a segment's whole format 2 header: a sector read
// back as zeros, as ones, or as unrelated bytes.
var walHeaderOverwrites = []struct {
	name string
	fill func(i int) byte
}{
	{"zeros", func(int) byte { return 0x00 }},
	{"ones", func(int) byte { return 0xff }},
	{"unrelated bytes", func(i int) byte { return byte(i*37 + 11) }},
}

// overwriteSegmentHeader replaces the 24 header bytes of segment index and
// returns the damaged image written back.
func overwriteSegmentHeader(t *testing.T, dir string, index int, fill func(int) byte) []byte {
	t.Helper()
	path := segmentFilePath(dir, index)
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading %s before overwriting its header: %v", segmentFileName(index), err)
	}
	if !hasSegmentHeader(raw) {
		t.Fatalf("%s has no format-2 header to overwrite", segmentFileName(index))
	}
	for i := 0; i < walFileHeaderLen; i++ {
		raw[i] = fill(i)
	}
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatalf("writing the overwritten header of %s: %v", segmentFileName(index), err)
	}
	return raw
}

// TestWALOpenRefusesAnOverwrittenSegmentHeader: a segment format 2 header
// read back as zeros, ones or unrelated bytes, in front of whole entries, is
// damage. Bytes far from the format 2 signature that do not start a whole
// format 1 entry, with entries after them, were never written by any build as
// a format 1 segment. The open refuses naming the segment and offset 0, in the
// newest segment (one entry or five) and in the segment below it, and changes
// no byte. Break by reading every header that is not near the signature as
// format 1: the open then cuts the segment to 0 bytes and gives sequence 1
// again.
func TestWALOpenRefusesAnOverwrittenSegmentHeader(t *testing.T) {
	for _, mode := range walKeyModes {
		for _, overwrite := range walHeaderOverwrites {
			for _, entries := range []int{1, 5} {
				t.Run(fmt.Sprintf("%s/%s/newest segment of %d", mode.name, overwrite.name, entries), func(t *testing.T) {
					keys := mode.keys(t)
					dir := t.TempDir()
					writeFormat2Log(t, dir, keys, entries)
					overwriteSegmentHeader(t, dir, 1, overwrite.fill)
					requireHeaderDamageRefusal(t, dir, keys, 1, uint64(entries), 0)
				})
			}
			t.Run(mode.name+"/"+overwrite.name+"/lower segment", func(t *testing.T) {
				keys := mode.keys(t)
				dir := t.TempDir()
				segments := writeSegmentedFormat2Log(t, dir, keys, 2)
				if len(segments) < 3 {
					t.Fatalf("the log holds %d segments, want 3", len(segments))
				}
				lastOfFirst := lastSequenceInImage(t, dir, keys, 1)
				lastSeq := lastSequenceInImage(t, dir, keys, len(segments))
				overwriteSegmentHeader(t, dir, 2, overwrite.fill)
				requireHeaderDamageRefusal(t, dir, keys, 2, lastSeq, lastOfFirst)
			})
		}
	}
}

// TestWALRepairDiscardsAOneEntryOrOverwrittenHeader: the way out the refusal
// names works for these headers too. The repair of segment:0 copies the
// segment aside, skips every sequence it could hold and cuts it to nothing;
// the next open succeeds and gives no sequence the log held. Break by leaving
// the one-entry or overwritten header undetected in the repair: it then finds
// nothing to repair at offset 0, or refuses the segment as format 1.
func TestWALRepairDiscardsAOneEntryOrOverwrittenHeader(t *testing.T) {
	cases := []struct {
		name    string
		entries int
		damage  func(t *testing.T, dir string) []byte
	}{
		{"one entry, generation bit", 1, func(t *testing.T, dir string) []byte {
			return flipSegmentHeaderBit(t, dir, 1, 20, 0x01)
		}},
		{"one entry, sealed flag", 1, func(t *testing.T, dir string) []byte {
			return flipSegmentHeaderBit(t, dir, 1, 6, 0x02)
		}},
		{"five entries, header zeroed", 5, func(t *testing.T, dir string) []byte {
			return overwriteSegmentHeader(t, dir, 1, walHeaderOverwrites[0].fill)
		}},
	}
	for _, mode := range walKeyModes {
		for _, tc := range cases {
			t.Run(mode.name+"/"+tc.name, func(t *testing.T) {
				keys := mode.keys(t)
				ringDir, dir := newRepairRingDir(t)
				writeFormat2Log(t, dir, keys, tc.entries)
				damaged := tc.damage(t, dir)

				var listing bytes.Buffer
				repaired, err := RepairWAL(dir, keys, RepairRequest{Segment: segmentFileName(1), Offset: 0, Output: &listing})
				if err != nil {
					t.Fatalf("RepairWAL(%s:0): %v", segmentFileName(1), err)
				}
				if repaired.SkipThrough < uint64(tc.entries) {
					t.Errorf("SkipThrough = %d, want at least %d, the log's last sequence", repaired.SkipThrough, tc.entries)
				}
				asides := repairAsideDirs(t, ringDir)
				if len(asides) != 1 {
					t.Fatalf("the repair left %d aside directories, want 1", len(asides))
				}
				requireRepairAsideCopy(t, asides[0], segmentFileName(1), damaged, 0o600)

				w, err := OpenWAL(dir, keys)
				if err != nil {
					t.Fatalf("OpenWAL after the repair: %v", err)
				}
				defer func() { _ = w.Close() }()
				seq, err := w.Append("bucket", OpInsert, []byte("after"), []byte("v"))
				if err != nil {
					t.Fatalf("Append after the repair: %v", err)
				}
				if seq <= uint64(tc.entries) {
					t.Fatalf("Append after the repair was given sequence %d, which the log held before (1 to %d)", seq, tc.entries)
				}
			})
		}
	}
}

// TestWALOpenStillCutsAWholeFramedTornOnlyEntry is a guard: a newest segment
// whose only entry has its full length on disk but its last bytes never
// written (read back as zeros) is a torn write under a whole header, and the
// open still cuts it to the header, as before. It passes before the one-entry
// header check by design and must keep passing after it: the check refuses
// only when the entry's checksum matches under a header one or two bits away,
// which a torn entry's does not.
func TestWALOpenStillCutsAWholeFramedTornOnlyEntry(t *testing.T) {
	for _, mode := range walKeyModes {
		t.Run(mode.name, func(t *testing.T) {
			keys := mode.keys(t)
			dir := t.TempDir()
			raw := writeFormat2Log(t, dir, keys, 1)
			for i := len(raw) - 6; i < len(raw); i++ {
				raw[i] = 0
			}
			if err := os.WriteFile(segmentFilePath(dir, 1), raw, 0o600); err != nil {
				t.Fatalf("zeroing the end of the only entry: %v", err)
			}
			w, entries := reopenAndRead(t, dir, keys)
			if len(entries) != 0 {
				t.Fatalf("read %d entries after the torn only entry, want 0", len(entries))
			}
			recovery := w.Recovery()
			if recovery == nil || recovery.RecoveredTo != int64(walFileHeaderLen) {
				t.Fatalf("Recovery() = %+v, want segment 1 cut at offset %d", recovery, walFileHeaderLen)
			}
		})
	}
}

// TestWALOpenStillReadsFormat1Segments is a guard: a format 1 plain segment
// (no header) still opens with every entry, and one whose last or only entry
// is incomplete is still cut where its entries end. It passes before the
// overwritten-header check by design and must keep passing after it.
func TestWALOpenStillReadsFormat1Segments(t *testing.T) {
	whole := fixtureRefPlaintextWALSegment
	firstEnd := 8 + 0x2b
	secondEnd := firstEnd + 8 + 0x32
	cases := []struct {
		name        string
		image       []byte
		wantEntries int
		wantCutAt   int64
	}{
		{"whole", append([]byte(nil), whole...), 3, -1},
		{"incomplete last entry", append([]byte(nil), whole[:len(whole)-4]...), 2, int64(secondEnd)},
		{"incomplete only entry", append([]byte(nil), whole[:firstEnd-10]...), 0, 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			if err := os.WriteFile(segmentFilePath(dir, 1), tc.image, 0o600); err != nil {
				t.Fatalf("placing the format 1 segment: %v", err)
			}
			w, entries := reopenAndRead(t, dir, nil)
			if len(entries) != tc.wantEntries {
				t.Fatalf("read %d entries, want %d", len(entries), tc.wantEntries)
			}
			recovery := w.Recovery()
			if tc.wantCutAt < 0 {
				if recovery != nil {
					t.Fatalf("Recovery() = %+v, want nothing cut", *recovery)
				}
				return
			}
			if recovery == nil || recovery.RecoveredTo != tc.wantCutAt {
				t.Fatalf("Recovery() = %+v, want segment 1 cut at offset %d", recovery, tc.wantCutAt)
			}
		})
	}
}
