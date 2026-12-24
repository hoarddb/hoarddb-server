package storage

import (
	"bytes"
	"errors"
	"fmt"
	"math/bits"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// segmentEntryStartOf is where the entries of the segment image raw start: 32
// in format 3 (flag 0x04), 24 in format 2.
func segmentEntryStartOf(raw []byte) int {
	if raw[6]&0x04 != 0 {
		return 32
	}
	return 24
}

// headerLogModes runs a test on a log in both key modes, growing and
// preallocated.
func headerLogModes(t *testing.T, run func(t *testing.T, keys WALKeySource, preallocate bool)) {
	t.Helper()
	for _, mode := range walKeyModes {
		for _, preallocate := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/preallocate=%v", mode.name, preallocate), func(t *testing.T) {
				run(t, mode.keys(t), preallocate)
			})
		}
	}
}

// writeHeaderTestLog writes n entries to a new log in dir and returns segment
// 1's image, zero tail included when the log preallocates.
func writeHeaderTestLog(t *testing.T, dir string, keys WALKeySource, preallocate bool, n int) []byte {
	t.Helper()
	w, err := OpenWALWithOptions(dir, keys, WALOptions{Preallocate: preallocate, SegmentBytes: spareTestSegment})
	if err != nil {
		t.Fatalf("OpenWALWithOptions: %v", err)
	}
	for i := range n {
		if _, err := w.Append("bucket", OpInsert, fmt.Appendf(nil, "key%03d", i), bytes.Repeat([]byte{'p'}, 40)); err != nil {
			t.Fatalf("Append %d: %v", i, err)
		}
	}
	closeWAL(t, w)
	return contentOrFail(t, segmentFilePath(dir, 1))
}

// logDirImage is every file of a log directory by name.
func logDirImage(t *testing.T, dir string) map[string][]byte {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	image := make(map[string][]byte, len(entries))
	for _, entry := range entries {
		image[entry.Name()] = contentOrFail(t, filepath.Join(dir, entry.Name()))
	}
	return image
}

// restoreLogDir makes dir hold exactly image.
func restoreLogDir(t *testing.T, dir string, image map[string][]byte) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if err := os.Remove(filepath.Join(dir, entry.Name())); err != nil {
			t.Fatal(err)
		}
	}
	for name, content := range image {
		if err := os.WriteFile(filepath.Join(dir, name), content, 0o600); err != nil {
			t.Fatal(err)
		}
	}
}

// headerRefusalProblem opens dir and returns what is wrong with the outcome,
// or "" for the refusal of a damaged header: segment index at offset 0, with
// every segment byte as it was.
func headerRefusalProblem(t *testing.T, dir string, keys WALKeySource, index int) string {
	t.Helper()
	before := snapshotWALSegments(t, dir)
	w, err := OpenWAL(dir, keys)
	if err == nil {
		recovery := w.Recovery()
		seq, appendErr := w.Append("bucket", OpInsert, []byte("after"), []byte("v"))
		closeWAL(t, w)
		return fmt.Sprintf("the open accepted it (recovery %+v) and the next append was given sequence %d (%v)", recovery, seq, appendErr)
	}
	var damaged *WALDamagedError
	if !errors.As(err, &damaged) {
		return fmt.Sprintf("the open failed with %v (%T), want *WALDamagedError", err, err)
	}
	if damaged.Segment != segmentFileName(index) || damaged.Offset != 0 || !damaged.HeaderDamaged {
		return fmt.Sprintf("the open refused %s:%d (header %v), want the header of %s:0", damaged.Segment, damaged.Offset, damaged.HeaderDamaged, segmentFileName(index))
	}
	after := snapshotWALSegments(t, dir)
	if len(after) != len(before) {
		return fmt.Sprintf("the refused open left %d segments of %d", len(after), len(before))
	}
	for i := range before {
		if !bytes.Equal(before[i], after[i]) {
			return fmt.Sprintf("the refused open changed %s", segmentFileName(i))
		}
	}
	return ""
}

// TestWALOpenRefusesEveryFlippedHeaderBit: a change to any single bit of the
// segment header is damage, whether the segment holds one entry or five. Break
// by leaving a header field out of the checksum: format 2 read a plain
// segment's changed epoch without a word.
func TestWALOpenRefusesEveryFlippedHeaderBit(t *testing.T) {
	headerLogModes(t, func(t *testing.T, keys WALKeySource, preallocate bool) {
		for _, entries := range []int{1, 5} {
			dir := t.TempDir()
			raw := writeHeaderTestLog(t, dir, keys, preallocate, entries)
			image := logDirImage(t, dir)
			for bit := range segmentEntryStartOf(raw) * 8 {
				damaged := bytes.Clone(raw)
				damaged[bit/8] ^= 1 << (bit % 8)
				image[segmentFileName(1)] = damaged
				restoreLogDir(t, dir, image)
				if problem := headerRefusalProblem(t, dir, keys, 1); problem != "" {
					t.Errorf("%d entries, byte %d bit %d: %s", entries, bit/8, bit%8, problem)
				}
			}
		}
	})
}

// TestWALOpenRefusesAThreeBitGenerationChange closes the limit BUG-1264 left:
// with one entry, a generation changed in 3 bits looked like a torn entry, was
// cut, and its sequence was given again. Break by judging the header from its
// entries instead of its checksum.
func TestWALOpenRefusesAThreeBitGenerationChange(t *testing.T) {
	changes := map[string]map[int]byte{
		"bytes 16, 20 and 23":   {16: 0x80, 20: 0x01, 23: 0x08},
		"bytes 17, 18 and 22":   {17: 0x04, 18: 0x10, 22: 0x40},
		"three bits of byte 19": {19: 0x07},
	}
	headerLogModes(t, func(t *testing.T, keys WALKeySource, preallocate bool) {
		dir := t.TempDir()
		raw := writeHeaderTestLog(t, dir, keys, preallocate, 1)
		image := logDirImage(t, dir)
		for name, masks := range changes {
			damaged, changed := bytes.Clone(raw), 0
			for offset, mask := range masks {
				damaged[offset] ^= mask
				changed += bits.OnesCount8(mask)
			}
			if changed != 3 {
				t.Fatalf("%s changes %d bits, want 3", name, changed)
			}
			image[segmentFileName(1)] = damaged
			restoreLogDir(t, dir, image)
			if problem := headerRefusalProblem(t, dir, keys, 1); problem != "" {
				t.Errorf("%s: %s", name, problem)
			}
		}
	})
}

// format2HeaderFor is a whole format 2 header in the key mode of keys.
func format2HeaderFor(keys WALKeySource) []byte {
	if keys == nil {
		return newWALv2Format(false, 0).header
	}
	return newWALv2Format(true, keys.CurrentEpoch()).header
}

// TestWALOpenAndRepairOfALostHeader: a segment born with a checksummed header
// that reads back as an older format's segment, as another segment's, as zeros
// or as next to nothing is damage. No byte is changed by the open, and the
// repair of offset 0 gives none of its sequences again, however little of the
// segment is left to count them from. Break by leaving checked_from, the
// segment number or the emptied list out of the rules, or by sizing the
// repair's skip from the bytes that are left.
func TestWALOpenAndRepairOfALostHeader(t *testing.T) {
	const entries = 5
	headerLogModes(t, func(t *testing.T, keys WALKeySource, preallocate bool) {
		lost := map[string]func(raw []byte) []byte{
			"a whole format 2 header": func(raw []byte) []byte {
				return append(format2HeaderFor(keys), raw[24:]...)
			},
			"another segment's whole header": func(raw []byte) []byte {
				other := t.TempDir()
				writeHeaderTestLog(t, other, keys, false, 1)
				w, _ := reopenAndRead(t, other, keys)
				second := contentOrFail(t, segmentFilePath(other, w.activeIndex))
				start := segmentEntryStartOf(second)
				return append(bytes.Clone(second[:start]), raw[start:]...)
			},
			"all zeros": func(raw []byte) []byte { return make([]byte, len(raw)) },
			"0 bytes":   func([]byte) []byte { return nil },
			"1 byte":    func(raw []byte) []byte { return bytes.Clone(raw[:1]) },
			"24 bytes":  func(raw []byte) []byte { return bytes.Clone(raw[:24]) },
			"31 bytes":  func(raw []byte) []byte { return bytes.Clone(raw[:31]) },
		}
		for name, damage := range lost {
			t.Run(name, func(t *testing.T) {
				_, dir := newRepairRingDir(t)
				raw := writeHeaderTestLog(t, dir, keys, preallocate, entries)
				if err := os.WriteFile(segmentFilePath(dir, 1), damage(raw), 0o600); err != nil {
					t.Fatal(err)
				}
				if problem := headerRefusalProblem(t, dir, keys, 1); problem != "" {
					t.Fatal(problem)
				}
				if _, err := RepairWAL(dir, keys, RepairRequest{Segment: segmentFileName(1), Offset: 0}); err != nil {
					t.Fatalf("RepairWAL: %v", err)
				}
				for start := range 2 {
					w, err := OpenWAL(dir, keys)
					if err != nil {
						t.Fatalf("open %d after the repair: %v", start+1, err)
					}
					seq, err := w.Append("bucket", OpInsert, []byte("after"), []byte("v"))
					closeWAL(t, w)
					if err != nil || seq <= entries {
						t.Fatalf("Append after the repair = %d, %v; the log held 1 to %d", seq, err, entries)
					}
				}
			})
		}
	})
}

// TestWALHalfWrittenSpareHeaderIsNotUsed: a crash inside the re-head of a
// ready spare leaves a mix of the old header and the new one. The next open
// deletes that spare and fills another. Break by validating a spare without
// its header's checksum.
func TestWALHalfWrittenSpareHeaderIsNotUsed(t *testing.T) {
	for _, mode := range walKeyModes {
		t.Run(mode.name, func(t *testing.T) {
			keys := mode.keys(t)
			dir := t.TempDir()
			w := openPreallocatedWAL(t, dir, keys, spareTestSegment)
			waitForReadySpare(t, w)
			closeWAL(t, w)
			readyPath := filepath.Join(dir, walSpareReadyName)
			mixed := contentOrFail(t, readyPath)
			for i := 20; i < 24; i++ {
				mixed[i] ^= 0xa5
			}
			if err := os.WriteFile(readyPath, mixed, 0o600); err != nil {
				t.Fatal(err)
			}
			w = openPreallocatedWAL(t, dir, keys, spareTestSegment)
			defer closeWAL(t, w)
			if bytes.Equal(mixed, contentOrFail(t, segmentFilePath(dir, w.activeIndex))) {
				t.Fatal("the open used a spare whose header was half written")
			}
			appendBirthPayloads(t, w, 3)
			requireSeqs(t, "ReadFrom(1)", mustReadFrom(t, w, 1), 3)
		})
	}
}

// TestWALOpenCutsTornFirstEntriesUnderAWholeHeader: a crash can leave the
// first entries of a fresh segment framed whole with their last bytes never
// written. Under a whole header they are a torn tail, one entry or two: the
// open cuts them and starts. Break by judging the header from its entries,
// which refused two and left a node that did not start.
func TestWALOpenCutsTornFirstEntriesUnderAWholeHeader(t *testing.T) {
	headerLogModes(t, func(t *testing.T, keys WALKeySource, preallocate bool) {
		for _, torn := range []int{1, 2} {
			t.Run(fmt.Sprintf("%d torn", torn), func(t *testing.T) {
				dir := t.TempDir()
				raw := writeHeaderTestLog(t, dir, keys, preallocate, torn)
				start := segmentEntryStartOf(raw)
				entryLen := len(bytes.TrimRight(raw[start:], "\x00")) / torn
				for i := range torn {
					end := start + (i+1)*entryLen
					clear(raw[end-6 : end])
				}
				if err := os.WriteFile(segmentFilePath(dir, 1), raw, 0o600); err != nil {
					t.Fatal(err)
				}
				w, err := OpenWAL(dir, keys)
				if err != nil {
					t.Fatalf("OpenWAL refused a torn tail: %v", err)
				}
				defer closeWAL(t, w)
				recovery := w.Recovery()
				if recovery == nil || recovery.RecoveredTo != int64(start) || !strings.Contains(recovery.Reason, "failed its checksum") {
					t.Fatalf("Recovery() = %+v, want segment 1 cut at offset %d for a failed checksum", recovery, start)
				}
				if seq, err := w.Append("bucket", OpInsert, []byte("next"), []byte("v")); err != nil || seq != 1 {
					t.Fatalf("Append after the torn tail = %d, %v; want 1", seq, err)
				}
			})
		}
	})
}
