package storage

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

// storedHeaderRules is what the chain file in dir says about segment headers.
func storedHeaderRules(t *testing.T, dir string) walHeaderRules {
	t.Helper()
	record, _, err := loadIncarnationChain(dir)
	if err != nil {
		t.Fatalf("loadIncarnationChain: %v", err)
	}
	return record.rules
}

// requireCheckedFrom requires the chain file in dir to say that format 3
// starts at segment want.
func requireCheckedFrom(t *testing.T, dir, when string, want int) {
	t.Helper()
	if got := storedHeaderRules(t, dir).checkedFrom; got != want {
		t.Fatalf("%s: checked_from = %d, want %d", when, got, want)
	}
}

// requireHeaderRefusal requires err to be the refusal of the damaged header of
// segment index. A reader's names the command that repairs it; the node adds
// it to the open's.
func requireHeaderRefusal(t *testing.T, what string, err error, index int) {
	t.Helper()
	var damaged *WALDamagedError
	if !errors.As(err, &damaged) {
		t.Fatalf("%s = %v (%T), want *WALDamagedError", what, err, err)
	}
	if damaged.Segment != segmentFileName(index) || damaged.Offset != 0 || !damaged.HeaderDamaged {
		t.Fatalf("%s refused %s:%d (header %v), want the header of %s:0", what, damaged.Segment, damaged.Offset, damaged.HeaderDamaged, segmentFileName(index))
	}
	if want := fmt.Sprintf("-repair-log %s:0", segmentFileName(index)); damaged.FoundByReader && !strings.Contains(err.Error(), want) {
		t.Fatalf("%s = %q, which lacks %q", what, err, want)
	}
}

// TestWALCheckedFromIsDurableBeforeTheFirstName: when a format 3 segment gets
// its name, the chain file already says that format 3 starts at or below it,
// at the open and at every rotation. Break by recording it after the rename: a
// crash between the two leaves a segment whose damaged header is judged by the
// older rules.
func TestWALCheckedFromIsDurableBeforeTheFirstName(t *testing.T) {
	headerLogModes(t, func(t *testing.T, keys WALKeySource, preallocate bool) {
		dir := t.TempDir()
		var mu sync.Mutex
		var problems []string
		named := 0
		withOpenSyscalls(t, func(sys *walSyscalls) {
			rename := sys.rename
			sys.rename = func(oldPath, newPath string) error {
				if isWALSegmentFile(filepath.Base(newPath)) {
					index, err := parseWALSegmentIndex(filepath.Base(newPath))
					record, _, loadErr := loadIncarnationChain(dir)
					from := record.rules.checkedFrom
					mu.Lock()
					named++
					if err != nil || loadErr != nil || from == 0 || from > index {
						problems = append(problems, fmt.Sprintf("%s was named while checked_from was %d (%v, %v)", filepath.Base(newPath), from, err, loadErr))
					}
					mu.Unlock()
				}
				return rename(oldPath, newPath)
			}
		})
		w, err := OpenWALWithOptions(dir, keys, WALOptions{Preallocate: preallocate, SegmentBytes: 4 << 10})
		if err != nil {
			t.Fatalf("OpenWALWithOptions: %v", err)
		}
		appendBirthPayloads(t, w, 20)
		closeWAL(t, w)
		mu.Lock()
		defer mu.Unlock()
		if named < 2 {
			t.Fatalf("the hook saw %d segments named, want the open's and a rotation's", named)
		}
		for _, problem := range problems {
			t.Error(problem)
		}
	})
}

// TestWALCheckedFromSurvivesEveryChainWrite: an open, a FastForward and a
// repair each rewrite the chain file and keep checked_from. Break by leaving
// the rules out of any of the three writes.
func TestWALCheckedFromSurvivesEveryChainWrite(t *testing.T) {
	for _, mode := range walKeyModes {
		t.Run(mode.name, func(t *testing.T) {
			keys := mode.keys(t)
			_, dir := newRepairRingDir(t)
			writeFormat2Log(t, dir, keys, 3)
			requireCheckedFrom(t, dir, "after a held open", 0)

			w := openWALOrFail(t, dir, keys)
			first := w.activeIndex
			requireCheckedFrom(t, dir, "after the first open without the hold", first)
			requireNextAppend(t, w, 4)
			if _, err := w.FastForward(10); err != nil {
				t.Fatalf("FastForward: %v", err)
			}
			requireCheckedFrom(t, dir, "after FastForward", first)
			if seq, err := w.Append("bucket", OpInsert, []byte("after"), []byte("v")); err != nil || seq != 11 {
				t.Fatalf("Append after FastForward = %d, %v; want 11", seq, err)
			}
			closeWAL(t, w)

			closeWAL(t, openWALOrFail(t, dir, keys))
			requireCheckedFrom(t, dir, "after a second open", first)

			flipSegmentHeaderBit(t, dir, first, 20, 0x01)
			if _, err := RepairWAL(dir, keys, RepairRequest{Segment: segmentFileName(first), Offset: 0}); err != nil {
				t.Fatalf("RepairWAL: %v", err)
			}
			requireCheckedFrom(t, dir, "after the repair", first)
			if emptied := storedHeaderRules(t, dir).emptied; len(emptied) != 1 || emptied[0] != first {
				t.Fatalf("after the repair: emptied = %v, want [%d]", emptied, first)
			}
			closeWAL(t, openWALOrFail(t, dir, keys))
			requireCheckedFrom(t, dir, "after the open that follows the repair", first)
		})
	}
}

// TestWALCheckedFromIsFoundWithoutTheChainFile: the chain file is one copy and
// a log without it opens, so checked_from is then taken from the headers: the
// lowest segment that has a whole format 3 one. Break by trusting the field
// alone: the damaged header is then judged by the older rules.
func TestWALCheckedFromIsFoundWithoutTheChainFile(t *testing.T) {
	for _, mode := range walKeyModes {
		t.Run(mode.name, func(t *testing.T) {
			keys := mode.keys(t)
			dir := t.TempDir()
			writeFormat2Log(t, dir, keys, 3)
			w := openWALOrFail(t, dir, keys)
			first := w.activeIndex
			requireNextAppend(t, w, 4)
			closeWAL(t, w)
			w = openWALOrFail(t, dir, keys)
			newest := w.activeIndex
			requireNextAppend(t, w, 5)
			closeWAL(t, w)

			if err := os.Remove(filepath.Join(dir, walIncarnationFile)); err != nil {
				t.Fatal(err)
			}
			// A whole format 2 header on the newest segment: nothing but the
			// recovered checked_from says it does not belong there.
			raw := contentOrFail(t, segmentFilePath(dir, newest))
			if err := os.WriteFile(segmentFilePath(dir, newest), append(format2HeaderFor(keys), raw[24:]...), 0o600); err != nil {
				t.Fatal(err)
			}
			if problem := headerRefusalProblem(t, dir, keys, newest); problem != "" {
				t.Fatal(problem)
			}
			if err := os.WriteFile(segmentFilePath(dir, newest), raw, 0o600); err != nil {
				t.Fatal(err)
			}
			w = openWALOrFail(t, dir, keys)
			defer closeWAL(t, w)
			requireCheckedFrom(t, dir, "after an open without the chain file", first)
			requireSeqs(t, "ReadFrom(1)", mustReadFrom(t, w, 1), 5)
		})
	}
}

// TestWALHeldLogNeverRecordsCheckedFrom: a log held in format 2 stays one that
// release 1.3 opens: every header is format 2 and the chain file never gains
// checked_from, through rotations and restarts. Once the hold is released a
// restart that asks for it again is ignored. Break by recording checked_from
// for a format 2 birth, or by honouring the hold above a format 3 segment.
func TestWALHeldLogNeverRecordsCheckedFrom(t *testing.T) {
	headerLogModes(t, func(t *testing.T, keys WALKeySource, preallocate bool) {
		dir := t.TempDir()
		opts := WALOptions{Preallocate: preallocate, SegmentBytes: 4 << 10, HoldFormat2: true}
		for range 2 {
			w, err := OpenWALWithOptions(dir, keys, opts)
			if err != nil {
				t.Fatalf("OpenWALWithOptions: %v", err)
			}
			appendBirthPayloads(t, w, 20)
			closeWAL(t, w)
		}
		requireCheckedFrom(t, dir, "after two held runs", 0)
		for index, raw := range snapshotWALSegments(t, dir) {
			if _, err := parseWALv2Header(raw[:walFileHeaderLen]); err != nil {
				t.Errorf("segment %d of a held log is not format 2: %v", index, err)
			}
		}

		opts.HoldFormat2 = false
		w, err := OpenWALWithOptions(dir, keys, opts)
		if err != nil {
			t.Fatalf("the open without the hold: %v", err)
		}
		first := w.activeIndex
		appendBirthPayloads(t, w, 1)
		closeWAL(t, w)
		opts.HoldFormat2 = true
		if w, err = OpenWALWithOptions(dir, keys, opts); err != nil {
			t.Fatalf("the open that asks for the hold again: %v", err)
		}
		defer closeWAL(t, w)
		requireCheckedFrom(t, dir, "after the hold was asked for again", first)
		if raw := contentOrFail(t, segmentFilePath(dir, w.activeIndex)); segmentEntryStartOf(raw) != WALSegmentHeaderLen {
			t.Fatalf("segment %d, born above checked_from %d, has a format 2 header", w.activeIndex, first)
		}
		requireSeqs(t, "ReadFrom(1)", mustReadFrom(t, w, 1), 41)
	})
}

// TestWALOpenAfterACrashAtEachStepOfABirth: whatever a crash leaves of the
// next segment's header, the log opens with every acknowledged entry, reports
// no damage and goes on. Break by reading a header before it is whole under a
// segment name.
func TestWALOpenAfterACrashAtEachStepOfABirth(t *testing.T) {
	const written = 5
	headerLogModes(t, func(t *testing.T, keys WALKeySource, preallocate bool) {
		zeros := make([]byte, spareTestSegment)
		withZeros := func(header []byte, size int) []byte {
			return append(bytes.Clone(header), zeros[:size-len(header)]...)
		}
		images := []struct {
			name  string
			image func(next int) (name string, content []byte)
		}{
			{"a fill created and empty", func(int) (string, []byte) { return walSpareTmpName, nil }},
			{"a fill with a torn header", func(next int) (string, []byte) {
				return walSpareTmpName, headerOnlySegment(keys, next)[:20]
			}},
			{"a fill allocated without a header", func(int) (string, []byte) { return walSpareTmpName, zeros }},
			{"a fill part of the way", func(next int) (string, []byte) {
				return walSpareTmpName, withZeros(headerOnlySegment(keys, next), spareTestSegment/2)
			}},
			{"a ready spare", func(next int) (string, []byte) {
				return walSpareReadyName, withZeros(headerOnlySegment(keys, next), spareTestSegment)
			}},
			{"a ready spare filled for another number", func(next int) (string, []byte) {
				return walSpareReadyName, withZeros(headerOnlySegment(keys, next+3), spareTestSegment)
			}},
			{"a format 2 spare", func(int) (string, []byte) {
				return walSpareReadyName, withZeros(format2HeaderFor(keys), spareTestSegment)
			}},
			{"a format 2 spare half re-headed to format 3", func(next int) (string, []byte) {
				mixed := append(bytes.Clone(headerOnlySegment(keys, next)[:16]), format2HeaderFor(keys)[16:]...)
				return walSpareReadyName, withZeros(mixed, spareTestSegment)
			}},
			{"the next segment named", func(next int) (string, []byte) {
				return segmentFileName(next), headerOnlySegment(keys, next)
			}},
		}
		for _, crash := range images {
			t.Run(crash.name, func(t *testing.T) {
				dir := t.TempDir()
				writeHeaderTestLog(t, dir, keys, preallocate, written)
				segments := (&WAL{dir: dir}).listSegments()
				name, content := crash.image(segments[len(segments)-1].index + 1)
				if err := os.WriteFile(filepath.Join(dir, name), content, 0o600); err != nil {
					t.Fatal(err)
				}
				if isWALSegmentFile(name) {
					// A rotation cuts the segment it retires before the rename.
					retired := segmentFilePath(dir, segments[len(segments)-1].index)
					_, end := entryOffsetsOf(t, contentOrFail(t, retired))
					if err := os.Truncate(retired, int64(end)); err != nil {
						t.Fatal(err)
					}
				}
				requireBirthCrashOpens(t, dir, keys, preallocate, written)
			})
		}
		t.Run("checked_from recorded and the segment not named", func(t *testing.T) {
			dir := t.TempDir()
			writeFormat2Log(t, dir, keys, written)
			record, _, err := loadIncarnationChain(dir)
			if err != nil {
				t.Fatal(err)
			}
			record.rules.checkedFrom = 2
			if err := writeIncarnationChain(dir, record); err != nil {
				t.Fatal(err)
			}
			requireBirthCrashOpens(t, dir, keys, preallocate, written)
		})
	})
}

// requireBirthCrashOpens opens the crash image in dir and requires entries 1
// to written, no recovery report, and the next sequence for the next append.
func requireBirthCrashOpens(t *testing.T, dir string, keys WALKeySource, preallocate bool, written int) {
	t.Helper()
	w, err := OpenWALWithOptions(dir, keys, WALOptions{Preallocate: preallocate, SegmentBytes: spareTestSegment})
	if err != nil {
		t.Fatalf("opening the crash image: %v", err)
	}
	defer closeWAL(t, w)
	if recovery := w.Recovery(); recovery != nil {
		t.Fatalf("the crash image opened with a recovery report %+v", *recovery)
	}
	requireNextAppend(t, w, uint64(written+1))
	requireSeqs(t, "ReadFrom(1)", mustReadFrom(t, w, 1), written+1)
	if _, err := os.Stat(filepath.Join(dir, walSpareTmpName)); !preallocate && !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("%s is still there after the open (%v)", walSpareTmpName, err)
	}
}

// TestWALReadersRefuseADamagedCheckedHeader: a cursor, ReadFrom and
// FirstSequence each refuse a segment whose checksummed header changed under a
// running log, and name the command that repairs it. Break by leaving any of
// them on the format 2 reading of the header.
func TestWALReadersRefuseADamagedCheckedHeader(t *testing.T) {
	headerLogModes(t, func(t *testing.T, keys WALKeySource, preallocate bool) {
		dir := t.TempDir()
		w, err := OpenWALWithOptions(dir, keys, WALOptions{Preallocate: preallocate, SegmentBytes: 4 << 10})
		if err != nil {
			t.Fatalf("OpenWALWithOptions: %v", err)
		}
		defer closeWAL(t, w)
		appendBirthPayloads(t, w, 20)
		// The plain epoch, which nothing checked in format 2.
		flipSegmentHeaderBit(t, dir, 1, 15, 0x01)
		_, err = w.ReadFrom(1)
		requireHeaderRefusal(t, "ReadFrom(1)", err, 1)
		_, err = w.FirstSequence()
		requireHeaderRefusal(t, "FirstSequence", err, 1)
		cursor, err := w.OpenCursor(1)
		if err == nil {
			_, _, err = w.ReadBatch(cursor, ^uint64(0), 1<<30)
		}
		requireHeaderRefusal(t, "a cursor from 1", err, 1)
	})
}

// TestWALOpenNamesADamagedHeaderBelowADamagedFirstEntry: the open meets the
// damaged first entry of segment 2 and goes on to segment 1, whose header is
// damaged. The lowest damage is what the repair must take, so the refusal is
// segment 1's, typed, for the node to print with its command. Break by letting
// firstCheckedSequenceOf return the header's bare error, or by refusing the
// highest damage found.
func TestWALOpenNamesADamagedHeaderBelowADamagedFirstEntry(t *testing.T) {
	for _, mode := range walKeyModes {
		t.Run(mode.name, func(t *testing.T) {
			keys := mode.keys(t)
			dir := t.TempDir()
			writeSegmentedLog(t, dir, keys, 3)
			for _, segment := range (&WAL{dir: dir}).listSegments() {
				if segment.index > 3 {
					if err := os.Remove(segmentFilePath(dir, segment.index)); err != nil {
						t.Fatal(err)
					}
				}
			}
			second := contentOrFail(t, segmentFilePath(dir, 2))
			second[WALSegmentHeaderLen+30] ^= 0x01
			if err := os.WriteFile(segmentFilePath(dir, 2), second, 0o600); err != nil {
				t.Fatal(err)
			}
			_, err := OpenWAL(dir, keys)
			var damaged *WALDamagedError
			if !errors.As(err, &damaged) || damaged.Segment != segmentFileName(2) {
				t.Fatalf("OpenWAL with only segment 2 damaged = %v, want the refusal of segment 2", err)
			}
			flipSegmentHeaderBit(t, dir, 1, 20, 0x01)
			_, err = OpenWAL(dir, keys)
			requireHeaderRefusal(t, "OpenWAL", err, 1)
		})
	}
}
