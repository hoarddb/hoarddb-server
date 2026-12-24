package storage

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// u2Append appends n entries with fixed key and payload lengths and returns
// the sequences Append gave back.
func u2Append(t *testing.T, w *WAL, n int) []uint64 {
	t.Helper()
	seqs := make([]uint64, 0, n)
	for i := 0; i < n; i++ {
		seq, err := w.Append("bucket", OpInsert, []byte(fmt.Sprintf("key%03d", i)), bytes.Repeat([]byte{'p'}, 40))
		if err != nil {
			t.Fatalf("Append %d: %v", i, err)
		}
		seqs = append(seqs, seq)
	}
	return seqs
}

// TestWALProbeWindowSaturates pins the window's comparison at the top of the
// sequence space: a sum that overflows admits MaxUint64 and still rejects the
// last good sequence itself.
func TestWALProbeWindowSaturates(t *testing.T) {
	const maxSeq = ^uint64(0)
	floor := maxSeq - 1
	if !sequenceInProbeWindow(maxSeq, 5, floor, 100) {
		t.Error("a floor near MaxUint64 with N=100 did not admit MaxUint64")
	}
	if sequenceInProbeWindow(5, 5, floor, 100) {
		t.Error("the window admitted lastGood itself")
	}
	if !sequenceInProbeWindow(maxSeq, 5, maxSeq, 1) {
		t.Error("a floor of MaxUint64 did not admit MaxUint64 above lastGood")
	}
	if sequenceInProbeWindow(4, 5, maxSeq, 100) {
		t.Error("the window admitted a sequence below lastGood")
	}
}

// TestWALChainFloorIsTheHighestBaseOrSkip pins the floor as the last link's
// base or the last skip's end, whichever is higher, and 0 for an empty chain.
func TestWALChainFloorIsTheHighestBaseOrSkip(t *testing.T) {
	cases := []struct {
		name  string
		chain []WALIncarnation
		skips []WALSkip
		want  uint64
	}{
		{"empty", nil, nil, 0},
		{"chain bases", []WALIncarnation{{Base: 4}, {Base: 9}}, nil, 9},
		{"skip ends", nil, []WALSkip{{After: 1, Through: 3}, {After: 5, Through: 7}}, 7},
		{"chain above skips", []WALIncarnation{{Base: 4}, {Base: 9}}, []WALSkip{{After: 1, Through: 7}}, 9},
		{"skip above chain", []WALIncarnation{{Base: 4}, {Base: 6}}, []WALSkip{{After: 7, Through: 11}}, 11},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := chainFloor(tc.chain, tc.skips); got != tc.want {
				t.Errorf("chainFloor = %d, want %d", got, tc.want)
			}
		})
	}
}

// u2SnapshotAll reads every file in dir into a map of name to bytes.
func u2SnapshotAll(t *testing.T, dir string) map[string][]byte {
	t.Helper()
	listed, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("listing %s: %v", dir, err)
	}
	snapshot := make(map[string][]byte, len(listed))
	for _, dirent := range listed {
		if dirent.IsDir() {
			continue
		}
		raw, err := os.ReadFile(filepath.Join(dir, dirent.Name()))
		if err != nil {
			t.Fatalf("reading %s: %v", dirent.Name(), err)
		}
		snapshot[dirent.Name()] = raw
	}
	return snapshot
}

// u2RequireSnapshotUnchanged requires dir to hold exactly the files and bytes
// in before.
func u2RequireSnapshotUnchanged(t *testing.T, dir string, before map[string][]byte) {
	t.Helper()
	listed, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("listing %s after the refusal: %v", dir, err)
	}
	seen := 0
	for _, dirent := range listed {
		if dirent.IsDir() {
			continue
		}
		seen++
		want, ok := before[dirent.Name()]
		if !ok {
			t.Errorf("the refused open created %s", dirent.Name())
			continue
		}
		got, err := os.ReadFile(filepath.Join(dir, dirent.Name()))
		if err != nil {
			t.Fatalf("reading %s after the refusal: %v", dirent.Name(), err)
		}
		if !bytes.Equal(got, want) {
			t.Errorf("the refused open changed %s (%d bytes before, %d after)", dirent.Name(), len(want), len(got))
		}
	}
	for name := range before {
		if _, err := os.Stat(filepath.Join(dir, name)); errors.Is(err, os.ErrNotExist) {
			t.Errorf("the refused open removed %s", name)
		}
	}
	if seen != len(before) {
		t.Errorf("the refused open left %d files, want %d", seen, len(before))
	}
}

// u2RequireNoMutatingOpenCalls requires none of ftruncate, fsync, rename or
// remove to have been called during an open that refused.
func u2RequireNoMutatingOpenCalls(t *testing.T, events []string) {
	t.Helper()
	for _, event := range events {
		call, _, _ := strings.Cut(event, " ")
		switch call {
		case "ftruncate", "fsync", "rename", "remove":
			t.Errorf("the refused open called %s", event)
		}
	}
}

// u2WriteLogWithEmptyNewest writes n entries through writeLog and leaves a
// header-only newest segment above them.
func u2WriteLogWithEmptyNewest(t *testing.T, dir string, keys WALKeySource, n int) ([]byte, []int) {
	t.Helper()
	raw := writeLog(t, dir, keys, n)
	w, err := OpenWAL(dir, keys)
	if err != nil {
		t.Fatalf("OpenWAL to add the empty newest segment: %v", err)
	}
	closeWAL(t, w)
	offsets, _ := entryOffsetsOf(t, raw)
	if len(offsets) != n {
		t.Fatalf("entryOffsetsOf found %d entries, want %d", len(offsets), n)
	}
	return raw, offsets
}

// TestWALOpenRefusesAnUnreadableChainBeforeItChangesASegment: the chain is
// read before the walk, so a torn newest segment beside an unreadable
// incarnation.bson leaves the segment byte for byte unchanged.
func TestWALOpenRefusesAnUnreadableChainBeforeItChangesASegment(t *testing.T) {
	dir := t.TempDir()
	raw := writeLog(t, dir, nil, 5)
	torn := append(append([]byte(nil), raw...), bytes.Repeat([]byte{0xab}, 64)...)
	if err := os.WriteFile(segmentFilePath(dir, 1), torn, 0o600); err != nil {
		t.Fatalf("writing the torn segment: %v", err)
	}
	chainPath := filepath.Join(dir, walIncarnationFile)
	if err := os.WriteFile(chainPath, []byte{0x01, 0x02, 0x03}, 0o600); err != nil {
		t.Fatalf("damaging %s: %v", walIncarnationFile, err)
	}
	before := u2SnapshotAll(t, dir)

	w, err := OpenWAL(dir, nil)
	if err == nil {
		closeWAL(t, w)
		t.Fatal("OpenWAL accepted an unreadable incarnation chain")
	}
	if !strings.Contains(err.Error(), walIncarnationFile) {
		t.Errorf("OpenWAL error = %v, want it to name %s", err, walIncarnationFile)
	}
	u2RequireSnapshotUnchanged(t, dir, before)
}

// TestWALOpenRefusesADamagedFirstFrameAfterASkip: a skip of any width
// recorded before the next segment does not anchor the probe's window at the
// last good entry alone, so a damaged first frame with whole frames after it
// is refused and nothing changes.
func TestWALOpenRefusesADamagedFirstFrameAfterASkip(t *testing.T) {
	for _, gap := range []uint64{0, 10, 1000, 1_000_000, 1 << 32} {
		t.Run(fmt.Sprintf("gap=%d", gap), func(t *testing.T) {
			dir := t.TempDir()
			writeLog(t, dir, nil, 5)
			w, err := OpenWAL(dir, nil)
			if err != nil {
				t.Fatalf("OpenWAL: %v", err)
			}
			if gap > 0 {
				moved, err := w.FastForward(5 + gap)
				if err != nil || !moved {
					t.Fatalf("FastForward(%d) moved=%v err=%v", 5+gap, moved, err)
				}
			}
			seqs := u2Append(t, w, 5)
			closeWAL(t, w)

			path := segmentFilePath(dir, 2)
			raw, err := os.ReadFile(path)
			if err != nil {
				t.Fatalf("reading segment 2: %v", err)
			}
			offsets, _ := entryOffsetsOf(t, raw)
			if len(offsets) != 5 {
				t.Fatalf("segment 2 holds %d entries, want 5", len(offsets))
			}
			raw[offsets[0]+20] ^= 0xff
			if err := os.WriteFile(path, raw, 0o600); err != nil {
				t.Fatalf("writing the damaged segment 2: %v", err)
			}
			before := u2SnapshotAll(t, dir)

			opened, err := OpenWAL(dir, nil)
			if err == nil {
				seq, appendErr := opened.Append("bucket", OpInsert, []byte("new"), []byte("different write"))
				closeWAL(t, opened)
				t.Fatalf("SILENT CUT: open succeeded; next Append got sequence %d (err %v); acknowledged sequences were %v", seq, appendErr, seqs)
			}
			var damaged *WALDamagedError
			if !errors.As(err, &damaged) {
				t.Fatalf("OpenWAL error = %v (%T), want *WALDamagedError", err, err)
			}
			if damaged.Segment != segmentFileName(2) || damaged.Offset != int64(offsets[0]) {
				t.Errorf("refusal = %s:%d, want %s:%d", damaged.Segment, damaged.Offset, segmentFileName(2), offsets[0])
			}
			if damaged.Whole != 4 || damaged.FirstWholeSeq != seqs[1] || damaged.LastWholeSeq != seqs[4] {
				t.Errorf("whole frames = %d (%d to %d), want 4 (%d to %d)",
					damaged.Whole, damaged.FirstWholeSeq, damaged.LastWholeSeq, seqs[1], seqs[4])
			}
			if damaged.LastGoodSeq != 5 || damaged.LastGoodOffset != -1 {
				t.Errorf("last good = sequence %d at offset %d, want sequence 5 at offset -1", damaged.LastGoodSeq, damaged.LastGoodOffset)
			}
			if damaged.BelowNewest || damaged.LaterSegments != 0 || damaged.ChainFloor != 5+gap {
				t.Errorf("belowNewest=%v later=%d floor=%d, want false, 0, %d", damaged.BelowNewest, damaged.LaterSegments, damaged.ChainFloor, 5+gap)
			}
			u2RequireSnapshotUnchanged(t, dir, before)
		})
	}
}

// TestWALOpenRefusesADamagedFirstFrameAfterARepair: after a real RepairWAL
// writes its skip, a damaged first frame of the next lifetime's segment is
// refused instead of silently cut and its sequence given again.
func TestWALOpenRefusesADamagedFirstFrameAfterARepair(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "wal")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatalf("creating the WAL directory: %v", err)
	}
	w, err := OpenWAL(dir, nil)
	if err != nil {
		t.Fatalf("OpenWAL: %v", err)
	}
	u2Append(t, w, 200)
	closeWAL(t, w)

	path := segmentFilePath(dir, 1)
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading segment 1: %v", err)
	}
	offsets, _ := entryOffsetsOf(t, raw)
	raw[offsets[1]+20] ^= 0xff
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatalf("writing damaged segment 1: %v", err)
	}
	if opened, openErr := OpenWAL(dir, nil); openErr == nil {
		closeWAL(t, opened)
		t.Fatal("damaged middle opened before the repair")
	}
	if _, err := RepairWAL(dir, nil, RepairRequest{Segment: segmentFileName(1), Offset: int64(offsets[1])}); err != nil {
		t.Fatalf("RepairWAL: %v", err)
	}
	w, err = OpenWAL(dir, nil)
	if err != nil {
		t.Fatalf("OpenWAL after the repair: %v", err)
	}
	seqs := u2Append(t, w, 4)
	closeWAL(t, w)

	listed := (&WAL{dir: dir}).listSegments()
	last := listed[len(listed)-1]
	lastPath := segmentFilePath(dir, last.index)
	raw2, err := os.ReadFile(lastPath)
	if err != nil {
		t.Fatalf("reading %s: %v", last.name, err)
	}
	offsets2, _ := entryOffsetsOf(t, raw2)
	if len(offsets2) != 4 {
		t.Fatalf("%s holds %d entries, want 4", last.name, len(offsets2))
	}
	raw2[offsets2[0]+20] ^= 0xff
	if err := os.WriteFile(lastPath, raw2, 0o600); err != nil {
		t.Fatalf("writing damaged %s: %v", last.name, err)
	}
	before := u2SnapshotAll(t, dir)

	opened, err := OpenWAL(dir, nil)
	if err == nil {
		next, appendErr := opened.Append("bucket", OpInsert, []byte("new"), []byte("different write"))
		closeWAL(t, opened)
		t.Fatalf("SILENT CUT after a repair: open succeeded; next Append got sequence %d (err %v); acknowledged sequences in that segment were %v", next, appendErr, seqs)
	}
	var damaged *WALDamagedError
	if !errors.As(err, &damaged) {
		t.Fatalf("OpenWAL error = %v (%T), want *WALDamagedError", err, err)
	}
	if damaged.Segment != last.name || damaged.Offset != int64(offsets2[0]) {
		t.Errorf("refusal = %s:%d, want %s:%d", damaged.Segment, damaged.Offset, last.name, offsets2[0])
	}
	if damaged.Whole != 3 || damaged.FirstWholeSeq != seqs[1] || damaged.LastWholeSeq != seqs[3] {
		t.Errorf("whole frames = %d (%d to %d), want 3 (%d to %d)",
			damaged.Whole, damaged.FirstWholeSeq, damaged.LastWholeSeq, seqs[1], seqs[3])
	}
	if damaged.BelowNewest || damaged.LaterSegments != 0 || damaged.ChainFloor != 200 {
		t.Errorf("belowNewest=%v later=%d floor=%d, want false, 0, 200", damaged.BelowNewest, damaged.LaterSegments, damaged.ChainFloor)
	}
	u2RequireSnapshotUnchanged(t, dir, before)
}

// TestWALOpenRefusalChangesNoByteWithTwoDamagedSegments: two or three damaged
// segments are classified before any cut, the refusal names the lowest damaged
// segment, every byte and the directory listing stay unchanged, the spare
// names stay present, and no ftruncate, fsync, rename or remove is made.
func TestWALOpenRefusalChangesNoByteWithTwoDamagedSegments(t *testing.T) {
	damageAt := func(t *testing.T, path string, entry int) int64 {
		t.Helper()
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("reading %s: %v", filepath.Base(path), err)
		}
		offsets, _ := entryOffsetsOf(t, raw)
		if entry >= len(offsets) {
			t.Fatalf("%s holds %d entries, cannot damage entry %d", filepath.Base(path), len(offsets), entry)
		}
		raw[offsets[entry]+20] ^= 0xff
		if err := os.WriteFile(path, raw, 0o600); err != nil {
			t.Fatalf("writing damaged %s: %v", filepath.Base(path), err)
		}
		return int64(offsets[entry])
	}
	oneLifetime := func(t *testing.T, dir string, count int, opts WALOptions) {
		t.Helper()
		w, err := OpenWALWithOptions(dir, nil, opts)
		if err != nil {
			t.Fatalf("OpenWALWithOptions: %v", err)
		}
		u2Append(t, w, count)
		closeWAL(t, w)
	}
	shapes := []struct {
		name       string
		build      func(t *testing.T, dir string) (wantSegment string, wantOffset int64)
		openOpts   WALOptions
		laterSegs  int
		chainFloor uint64
	}{
		{
			name: "two segments",
			build: func(t *testing.T, dir string) (string, int64) {
				w, err := OpenWAL(dir, nil)
				if err != nil {
					t.Fatalf("OpenWAL: %v", err)
				}
				u2Append(t, w, 400)
				closeWAL(t, w)
				w, err = OpenWAL(dir, nil)
				if err != nil {
					t.Fatalf("OpenWAL for segment 2: %v", err)
				}
				u2Append(t, w, 5)
				closeWAL(t, w)
				offset := damageAt(t, segmentFilePath(dir, 1), 1)
				damageAt(t, segmentFilePath(dir, 2), 0)
				return segmentFileName(1), offset
			},
			laterSegs:  1,
			chainFloor: 400,
		},
		{
			name: "one lifetime rotation",
			build: func(t *testing.T, dir string) (string, int64) {
				oneLifetime(t, dir, 57, WALOptions{SegmentBytes: 4096})
				if listed := (&WAL{dir: dir}).listSegments(); len(listed) < 2 {
					t.Fatalf("the rotated log holds %d segments, want at least 2", len(listed))
				}
				offset := damageAt(t, segmentFilePath(dir, 1), 1)
				damageAt(t, segmentFilePath(dir, 2), 0)
				return segmentFileName(1), offset
			},
			openOpts:  WALOptions{SegmentBytes: 4096},
			laterSegs: 1,
		},
		{
			name: "three damaged segments",
			build: func(t *testing.T, dir string) (string, int64) {
				oneLifetime(t, dir, 114, WALOptions{SegmentBytes: 4096})
				if listed := (&WAL{dir: dir}).listSegments(); len(listed) != 3 {
					t.Fatalf("the rotated log holds %d segments, want 3", len(listed))
				}
				offset := damageAt(t, segmentFilePath(dir, 1), 1)
				damageAt(t, segmentFilePath(dir, 2), 0)
				damageAt(t, segmentFilePath(dir, 3), 0)
				return segmentFileName(1), offset
			},
			openOpts:  WALOptions{SegmentBytes: 4096},
			laterSegs: 2,
		},
	}
	for _, shape := range shapes {
		t.Run(shape.name, func(t *testing.T) {
			dir := t.TempDir()
			wantSegment, wantOffset := shape.build(t, dir)
			if shape.name == "three damaged segments" && wantOffset != 109 {
				t.Errorf("segment 1 damage offset = %d, want 109", wantOffset)
			}
			for _, name := range []string{walSpareTmpName, walSpareReadyName} {
				if err := os.WriteFile(filepath.Join(dir, name), bytes.Repeat([]byte{0x5a}, 4096), 0o600); err != nil {
					t.Fatalf("writing %s: %v", name, err)
				}
			}
			before := u2SnapshotAll(t, dir)

			var recorder walSyscallRecorder
			recorder.recordFromOpen(t)
			opened, err := OpenWALWithOptions(dir, nil, shape.openOpts)
			events := recorder.seen()
			if err == nil {
				closeWAL(t, opened)
				t.Fatal("OpenWAL accepted a log with damaged segments")
			}
			var damaged *WALDamagedError
			if !errors.As(err, &damaged) {
				t.Fatalf("OpenWAL error = %v (%T), want *WALDamagedError", err, err)
			}
			if damaged.Segment != wantSegment || damaged.Offset != wantOffset {
				t.Errorf("refusal = %s:%d, want %s:%d", damaged.Segment, damaged.Offset, wantSegment, wantOffset)
			}
			if !damaged.BelowNewest || damaged.LaterSegments != shape.laterSegs || damaged.ChainFloor != shape.chainFloor {
				t.Errorf("belowNewest=%v later=%d floor=%d, want true, %d, %d", damaged.BelowNewest, damaged.LaterSegments, damaged.ChainFloor, shape.laterSegs, shape.chainFloor)
			}
			u2RequireSnapshotUnchanged(t, dir, before)
			u2RequireNoMutatingOpenCalls(t, events)
			for _, name := range []string{walSpareTmpName, walSpareReadyName} {
				if _, err := os.Stat(filepath.Join(dir, name)); err != nil {
					t.Errorf("the refusal removed or changed the spare %s: %v", name, err)
				}
			}
		})
	}
}

// TestWALOpenRefusesDamageBelowTheNewestSegment: a damaged last frame of a
// segment below an empty newest segment is refused instead of cut and
// reported as a recovery.
func TestWALOpenRefusesDamageBelowTheNewestSegment(t *testing.T) {
	dir := t.TempDir()
	raw, offsets := u2WriteLogWithEmptyNewest(t, dir, nil, 5)
	raw[offsets[4]+20] ^= 0xff
	if err := os.WriteFile(segmentFilePath(dir, 1), raw, 0o600); err != nil {
		t.Fatalf("writing damaged segment 1: %v", err)
	}
	before := u2SnapshotAll(t, dir)

	opened, err := OpenWAL(dir, nil)
	if err == nil {
		closeWAL(t, opened)
		t.Fatal("OpenWAL accepted a damaged last frame below the newest segment")
	}
	var damaged *WALDamagedError
	if !errors.As(err, &damaged) {
		t.Fatalf("OpenWAL error = %v (%T), want *WALDamagedError", err, err)
	}
	if damaged.Segment != segmentFileName(1) || damaged.Offset != int64(offsets[4]) {
		t.Errorf("refusal = %s:%d, want %s:%d", damaged.Segment, damaged.Offset, segmentFileName(1), offsets[4])
	}
	if damaged.LastGoodSeq != 4 || damaged.LastGoodOffset != int64(offsets[3]) {
		t.Errorf("last good = sequence %d at offset %d, want sequence 4 at offset %d", damaged.LastGoodSeq, damaged.LastGoodOffset, offsets[3])
	}
	if damaged.Whole != 0 || damaged.Undecided {
		t.Errorf("whole=%d undecided=%v, want 0 and false", damaged.Whole, damaged.Undecided)
	}
	if !damaged.BelowNewest || damaged.LaterSegments != 1 || damaged.ChainFloor != 5 {
		t.Errorf("belowNewest=%v later=%d floor=%d, want true, 1, 5", damaged.BelowNewest, damaged.LaterSegments, damaged.ChainFloor)
	}
	u2RequireSnapshotUnchanged(t, dir, before)
}

// TestWALOpenRedoesTheNewestSegmentsCutAfterACrash: a fault at the ftruncate
// and one at the fsync after it leave the reopen cutting the newest segment
// at the same offset with the same WALRecovery report; a clean open that cuts
// calls ftruncate on the newest segment only.
func TestWALOpenRedoesTheNewestSegmentsCutAfterACrash(t *testing.T) {
	stop := errors.New("simulated power cut")
	buildTornNewest := func(t *testing.T, dir string) (int64, int64) {
		t.Helper()
		writeLog(t, dir, nil, 5)
		w, err := OpenWAL(dir, nil)
		if err != nil {
			t.Fatalf("OpenWAL: %v", err)
		}
		u2Append(t, w, 5)
		closeWAL(t, w)
		path := segmentFilePath(dir, 2)
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("reading segment 2: %v", err)
		}
		offsets, _ := entryOffsetsOf(t, raw)
		cutTo := int64(offsets[4])
		torn := append([]byte(nil), raw[:cutTo+16]...)
		if err := os.WriteFile(path, torn, 0o600); err != nil {
			t.Fatalf("writing the torn segment 2: %v", err)
		}
		return cutTo, nonZeroExtent(torn[cutTo:])
	}
	restoreOpenSyscalls := func(t *testing.T, mutate func(sys *walSyscalls)) func() {
		t.Helper()
		previous := walSyscallsAtOpen
		walSyscallsAtOpen = func() walSyscalls {
			sys := previous()
			mutate(&sys)
			return sys
		}
		restored := false
		restore := func() {
			if !restored {
				walSyscallsAtOpen = previous
				restored = true
			}
		}
		t.Cleanup(restore)
		return restore
	}

	t.Run("ftruncate fault", func(t *testing.T) {
		dir := t.TempDir()
		cutTo, dropped := buildTornNewest(t, dir)
		torn, err := os.ReadFile(segmentFilePath(dir, 2))
		if err != nil {
			t.Fatalf("reading torn segment 2: %v", err)
		}
		restore := restoreOpenSyscalls(t, func(sys *walSyscalls) {
			sys.ftruncate = func(*os.File, int64) error { return stop }
		})
		if opened, openErr := OpenWAL(dir, nil); !errors.Is(openErr, stop) {
			if opened != nil {
				closeWAL(t, opened)
			}
			t.Fatalf("OpenWAL with a failing ftruncate = %v, want %v", openErr, stop)
		}
		afterFault, err := os.ReadFile(segmentFilePath(dir, 2))
		if err != nil {
			t.Fatalf("reading segment 2 after the fault: %v", err)
		}
		if !bytes.Equal(afterFault, torn) {
			t.Fatal("the faulted open changed segment 2 before ftruncate succeeded")
		}
		restore()
		opened, err := OpenWAL(dir, nil)
		if err != nil {
			t.Fatalf("OpenWAL after the crash: %v", err)
		}
		recovery := opened.Recovery()
		closeWAL(t, opened)
		if recovery == nil || recovery.Segment != 2 || recovery.RecoveredTo != cutTo || recovery.DroppedBytes != dropped {
			t.Errorf("Recovery() = %+v, want segment 2 recovered to %d dropping %d bytes", recovery, cutTo, dropped)
		}
		after, err := os.ReadFile(segmentFilePath(dir, 2))
		if err != nil {
			t.Fatalf("reading cut segment 2: %v", err)
		}
		if int64(len(after)) != cutTo {
			t.Errorf("segment 2 is %d bytes after the reopen, want %d", len(after), cutTo)
		}
	})

	t.Run("fsync fault after the cut", func(t *testing.T) {
		dir := t.TempDir()
		cutTo, dropped := buildTornNewest(t, dir)
		torn, err := os.ReadFile(segmentFilePath(dir, 2))
		if err != nil {
			t.Fatalf("reading torn segment 2: %v", err)
		}
		cut := false
		restore := restoreOpenSyscalls(t, func(sys *walSyscalls) {
			realTruncate := sys.ftruncate
			sys.ftruncate = func(file *os.File, size int64) error {
				if err := realTruncate(file, size); err != nil {
					return err
				}
				cut = true
				return nil
			}
			realSync := sys.fsync
			sys.fsync = func(file *os.File) error {
				if cut && filepath.Base(file.Name()) == segmentFileName(2) {
					return stop
				}
				return realSync(file)
			}
		})
		if opened, openErr := OpenWAL(dir, nil); !errors.Is(openErr, stop) {
			if opened != nil {
				closeWAL(t, opened)
			}
			t.Fatalf("OpenWAL with a failing fsync after the cut = %v, want %v", openErr, stop)
		}
		if !cut {
			t.Fatal("the fault was never reached after a ftruncate")
		}
		// A power cut before the cut was durable leaves the torn image behind.
		if err := os.WriteFile(segmentFilePath(dir, 2), torn, 0o600); err != nil {
			t.Fatalf("restoring the torn image for the reopen: %v", err)
		}
		restore()
		opened, err := OpenWAL(dir, nil)
		if err != nil {
			t.Fatalf("OpenWAL after the crash: %v", err)
		}
		recovery := opened.Recovery()
		closeWAL(t, opened)
		if recovery == nil || recovery.Segment != 2 || recovery.RecoveredTo != cutTo || recovery.DroppedBytes != dropped {
			t.Errorf("Recovery() = %+v, want segment 2 recovered to %d dropping %d bytes", recovery, cutTo, dropped)
		}
		after, err := os.ReadFile(segmentFilePath(dir, 2))
		if err != nil {
			t.Fatalf("reading cut segment 2: %v", err)
		}
		if int64(len(after)) != cutTo {
			t.Errorf("segment 2 is %d bytes after the reopen, want %d", len(after), cutTo)
		}
	})

	t.Run("ftruncate newest only", func(t *testing.T) {
		dir := t.TempDir()
		buildTornNewest(t, dir)
		var recorder walSyscallRecorder
		recorder.recordFromOpen(t)
		opened, err := OpenWAL(dir, nil)
		events := recorder.seen()
		if err != nil {
			t.Fatalf("OpenWAL on a torn newest segment: %v", err)
		}
		closeWAL(t, opened)
		var cuts []string
		for _, event := range events {
			if strings.HasPrefix(event, "ftruncate ") {
				cuts = append(cuts, event)
			}
		}
		want := "ftruncate " + segmentFileName(2)
		if len(cuts) != 1 || cuts[0] != want {
			t.Errorf("ftruncate calls = %v, want [%q]", cuts, want)
		}
	})
}

// craftSuccessorThrashSegment writes a skip to 1<<32 and a newest segment of
// crafted 16-byte slots whose length word has checksum 1 and body length 13:
// every 8-byte word is both a plausible length word and the sequence
// 1<<32+13 inside the skipped window, and the successor never rises.
func craftSuccessorThrashSegment(t *testing.T, dir string, regionBytes int) (int64, int64) {
	t.Helper()
	writeLog(t, dir, nil, 1)
	w, err := OpenWAL(dir, nil)
	if err != nil {
		t.Fatalf("OpenWAL: %v", err)
	}
	moved, err := w.FastForward(1 << 32)
	if err != nil || !moved {
		closeWAL(t, w)
		t.Fatalf("FastForward(1<<32) moved=%v err=%v", moved, err)
	}
	closeWAL(t, w)
	header, err := os.ReadFile(segmentFilePath(dir, 2))
	if err != nil {
		t.Fatalf("reading segment 2 header: %v", err)
	}
	if len(header) != WALSegmentHeaderLen {
		t.Fatalf("segment 2 header is %d bytes, want %d", len(header), WALSegmentHeaderLen)
	}
	word := binary.BigEndian.AppendUint64(nil, uint64(1)<<32|uint64(walMinEntrySize))
	slot := append(append([]byte(nil), word...), word...)
	image := append(append([]byte(nil), header...), bytes.Repeat(slot, regionBytes/16)...)
	if err := os.WriteFile(segmentFilePath(dir, 2), image, 0o600); err != nil {
		t.Fatalf("writing the crafted segment: %v", err)
	}
	return int64(WALSegmentHeaderLen), int64(len(image))
}

// TestWALProbeReadsTheSuccessorDirectly: crafted 16-byte slots whose
// successor never rises end in Undecided at the read cap instead of thrashing
// the window; the refills stay within the bound and every work count stays
// inside its cap.
func TestWALProbeReadsTheSuccessorDirectly(t *testing.T) {
	for _, regionMiB := range []int{1, 2, 4} {
		t.Run(fmt.Sprintf("region=%dMiB", regionMiB), func(t *testing.T) {
			dir := t.TempDir()
			stop, size := craftSuccessorThrashSegment(t, dir, regionMiB<<20)
			before := u2SnapshotAll(t, dir)
			counted := captureProbeWork(t, segmentFileName(2))
			opened, err := OpenWAL(dir, nil)
			if err == nil {
				closeWAL(t, opened)
				t.Fatal("the probe accepted crafted 16-byte slots, want an Undecided refusal")
			}
			var damaged *WALDamagedError
			if !errors.As(err, &damaged) {
				t.Fatalf("OpenWAL error = %v (%T), want *WALDamagedError", err, err)
			}
			if !damaged.Undecided {
				t.Errorf("Undecided = false on a probe that should hit its successor-read cap: %+v", *damaged)
			}
			if counted.successorReads < 0 {
				t.Fatal("the work observer was not called")
			}
			remaining := size - stop
			minFrame := int64(walMinEntrySize + 8)
			successorCap := 2 * ((remaining + minFrame - 1) / minFrame)
			if counted.successorReads > successorCap {
				t.Errorf("successor reads = %d, want at most %d", counted.successorReads, successorCap)
			}
			if counted.checksumBytes > 2*remaining {
				t.Errorf("checksum bytes = %d, want at most %d", counted.checksumBytes, 2*remaining)
			}
			refillCap := (remaining+(1<<20)-1)/(1<<20) + int64(damaged.Whole) + 1
			if counted.windowRefills > refillCap {
				t.Errorf("window refills = %d, want at most %d", counted.windowRefills, refillCap)
			}
			u2RequireSnapshotUnchanged(t, dir, before)
		})
	}
}

// TestWALOpenRefusesAZeroedLastEntryBelowTheNewestSegment: a zeroed last
// frame below the newest segment, and a zero first word in a lower segment
// longer than its header, are damage rather than a zero tail.
func TestWALOpenRefusesAZeroedLastEntryBelowTheNewestSegment(t *testing.T) {
	for _, mode := range walKeyModes {
		t.Run(mode.name+"/zeroed last entry", func(t *testing.T) {
			keys := mode.keys(t)
			dir := t.TempDir()
			raw, offsets := u2WriteLogWithEmptyNewest(t, dir, keys, 5)
			for i := offsets[4]; i < len(raw); i++ {
				raw[i] = 0
			}
			if err := os.WriteFile(segmentFilePath(dir, 1), raw, 0o600); err != nil {
				t.Fatalf("writing zeroed segment 1: %v", err)
			}
			before := u2SnapshotAll(t, dir)

			opened, err := OpenWAL(dir, keys)
			if err == nil {
				closeWAL(t, opened)
				t.Fatal("OpenWAL accepted a zeroed last entry below the newest segment")
			}
			var damaged *WALDamagedError
			if !errors.As(err, &damaged) {
				t.Fatalf("OpenWAL error = %v (%T), want *WALDamagedError", err, err)
			}
			if damaged.Segment != segmentFileName(1) || damaged.Offset != int64(offsets[4]) {
				t.Errorf("refusal = %s:%d, want %s:%d", damaged.Segment, damaged.Offset, segmentFileName(1), offsets[4])
			}
			if damaged.LastGoodSeq != 4 || damaged.LastGoodOffset != int64(offsets[3]) {
				t.Errorf("last good = sequence %d at offset %d, want sequence 4 at offset %d", damaged.LastGoodSeq, damaged.LastGoodOffset, offsets[3])
			}
			if !strings.Contains(damaged.Reason, "zeros from offset") {
				t.Errorf("Reason = %q, want it to say zeros from the offset", damaged.Reason)
			}
			if !damaged.BelowNewest || damaged.LaterSegments != 1 || damaged.ChainFloor != 5 {
				t.Errorf("belowNewest=%v later=%d floor=%d, want true, 1, 5", damaged.BelowNewest, damaged.LaterSegments, damaged.ChainFloor)
			}
			u2RequireSnapshotUnchanged(t, dir, before)
		})

		t.Run(mode.name+"/zero first word", func(t *testing.T) {
			keys := mode.keys(t)
			dir := t.TempDir()
			writeLog(t, dir, keys, 5)
			seed, err := OpenWAL(dir, keys)
			if err != nil {
				t.Fatalf("OpenWAL to create segment 2: %v", err)
			}
			closeWAL(t, seed)
			zeroSegment := append(headerOnlySegment(keys, 2), make([]byte, 128)...)
			if err := os.WriteFile(segmentFilePath(dir, 2), zeroSegment, 0o600); err != nil {
				t.Fatalf("writing the zero-first-word segment: %v", err)
			}
			if err := os.WriteFile(segmentFilePath(dir, 3), headerOnlySegment(keys, 3), 0o600); err != nil {
				t.Fatalf("writing the empty newest segment: %v", err)
			}
			before := u2SnapshotAll(t, dir)

			opened, err := OpenWAL(dir, keys)
			if err == nil {
				closeWAL(t, opened)
				t.Fatal("OpenWAL accepted a lower segment with a zero first word longer than its header")
			}
			var damaged *WALDamagedError
			if !errors.As(err, &damaged) {
				t.Fatalf("OpenWAL error = %v (%T), want *WALDamagedError", err, err)
			}
			if damaged.Segment != segmentFileName(2) || damaged.Offset != int64(WALSegmentHeaderLen) {
				t.Errorf("refusal = %s:%d, want %s:%d", damaged.Segment, damaged.Offset, segmentFileName(2), WALSegmentHeaderLen)
			}
			if damaged.LastGoodSeq != 5 || damaged.LastGoodOffset != -1 {
				t.Errorf("last good = sequence %d at offset %d, want sequence 5 at offset -1", damaged.LastGoodSeq, damaged.LastGoodOffset)
			}
			if !strings.Contains(damaged.Reason, "zeros from offset") {
				t.Errorf("Reason = %q, want it to say zeros from the offset", damaged.Reason)
			}
			if !damaged.BelowNewest || damaged.LaterSegments != 1 || damaged.ChainFloor != 5 {
				t.Errorf("belowNewest=%v later=%d floor=%d, want true, 1, 5", damaged.BelowNewest, damaged.LaterSegments, damaged.ChainFloor)
			}
			u2RequireSnapshotUnchanged(t, dir, before)
		})
	}
}

// TestWALOpenNeverGivesAZeroedSequenceAgain, the open's half: one lifetime
// writes 1..57 across two segments; the last three frames of segment 1 are
// zeroed and segment 2 is cut to its header. The open refuses at 3805 and
// changes no byte.
func TestWALOpenNeverGivesAZeroedSequenceAgain(t *testing.T) {
	dir := t.TempDir()
	opts := WALOptions{SegmentBytes: 4096}
	w, err := OpenWALWithOptions(dir, nil, opts)
	if err != nil {
		t.Fatalf("OpenWALWithOptions: %v", err)
	}
	u2Append(t, w, 57)
	closeWAL(t, w)

	raw, err := os.ReadFile(segmentFilePath(dir, 1))
	if err != nil {
		t.Fatalf("reading segment 1: %v", err)
	}
	offsets, _ := entryOffsetsOf(t, raw)
	if len(offsets) != 52 {
		t.Fatalf("segment 1 holds %d entries, want 52", len(offsets))
	}
	if err := os.Truncate(segmentFilePath(dir, 2), WALSegmentHeaderLen); err != nil {
		t.Fatalf("truncating segment 2 to its header: %v", err)
	}
	for i := offsets[49]; i < len(raw); i++ {
		raw[i] = 0
	}
	if err := os.WriteFile(segmentFilePath(dir, 1), raw, 0o600); err != nil {
		t.Fatalf("writing zeroed segment 1: %v", err)
	}
	before := u2SnapshotAll(t, dir)

	opened, err := OpenWALWithOptions(dir, nil, opts)
	if err == nil {
		seq, appendErr := opened.Append("bucket", OpInsert, []byte("k"), []byte("v"))
		closeWAL(t, opened)
		t.Fatalf("SILENT CUT: open succeeded; next Append got sequence %d (err %v); sequences up to 52 were written and synced", seq, appendErr)
	}
	var damaged *WALDamagedError
	if !errors.As(err, &damaged) {
		t.Fatalf("OpenWAL error = %v (%T), want *WALDamagedError", err, err)
	}
	if damaged.Segment != segmentFileName(1) || damaged.Offset != int64(offsets[49]) {
		t.Errorf("refusal = %s:%d, want %s:%d", damaged.Segment, damaged.Offset, segmentFileName(1), offsets[49])
	}
	if damaged.LastGoodSeq != 49 || damaged.LastGoodOffset != int64(offsets[48]) {
		t.Errorf("last good = sequence %d at offset %d, want sequence 49 at offset %d", damaged.LastGoodSeq, damaged.LastGoodOffset, offsets[48])
	}
	if !damaged.BelowNewest || damaged.LaterSegments != 1 || damaged.ChainFloor != 0 {
		t.Errorf("belowNewest=%v later=%d floor=%d, want true, 1, 0", damaged.BelowNewest, damaged.LaterSegments, damaged.ChainFloor)
	}
	u2RequireSnapshotUnchanged(t, dir, before)

	// The repair's half: the printed command repairs the log and the next append
	// is above the zeroed sequences, never one of them again.
	if _, err := RepairWAL(dir, nil, RepairRequest{
		Segment: damaged.Segment,
		Offset:  damaged.Offset,
	}); err != nil {
		t.Fatalf("RepairWAL with the printed argument %s:%d: %v", damaged.Segment, damaged.Offset, err)
	}
	repaired, err := OpenWALWithOptions(dir, nil, opts)
	if err != nil {
		t.Fatalf("OpenWALWithOptions after the repair: %v", err)
	}
	seq, err := repaired.Append("bucket", OpInsert, []byte("k"), []byte("v"))
	closeWAL(t, repaired)
	if err != nil {
		t.Fatalf("Append after the repair: %v", err)
	}
	if seq <= 52 {
		t.Errorf("the first append after the repair is sequence %d, want above the zeroed sequences up to 52", seq)
	}
}

// u2CopyLogDir copies every regular file in src into a new temporary
// directory. A spare that a running filler renamed between the listing and
// the read is skipped.
func u2CopyLogDir(t *testing.T, src string) string {
	t.Helper()
	dst := t.TempDir()
	listed, err := os.ReadDir(src)
	if err != nil {
		t.Fatalf("listing %s to copy it: %v", src, err)
	}
	for _, dirent := range listed {
		if dirent.IsDir() {
			continue
		}
		raw, err := os.ReadFile(filepath.Join(src, dirent.Name()))
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			t.Fatalf("reading %s to copy it: %v", dirent.Name(), err)
		}
		if err := os.WriteFile(filepath.Join(dst, dirent.Name()), raw, 0o600); err != nil {
			t.Fatalf("copying %s: %v", dirent.Name(), err)
		}
	}
	return dst
}

// u2LowerSegmentTails reports every segment below the newest that has a byte
// after its last whole entry.
func u2LowerSegmentTails(t *testing.T, dir string) []string {
	t.Helper()
	listed := (&WAL{dir: dir}).listSegments()
	var bad []string
	for i := 0; i+1 < len(listed); i++ {
		raw, err := os.ReadFile(segmentFilePath(dir, listed[i].index))
		if err != nil {
			t.Fatalf("reading %s: %v", listed[i].name, err)
		}
		_, end := entryOffsetsOf(t, raw)
		if end != len(raw) {
			bad = append(bad, fmt.Sprintf("%s: entries end at %d, file is %d bytes", listed[i].name, end, len(raw)))
		}
	}
	return bad
}

// TestWALLowerSegmentsEndAtTheirEntriesAfterProcessCrashes: after any mix of
// rotations, clean stops and process kills (a copy of the directory taken
// while the log is open), with and without preallocation, every open succeeds
// and no segment below the newest has a byte after its last entry. It passes
// first; break by skipping rotation step R2's cut in WAL.rotate.
func TestWALLowerSegmentsEndAtTheirEntriesAfterProcessCrashes(t *testing.T) {
	for _, preallocate := range []bool{false, true} {
		t.Run(fmt.Sprintf("preallocate=%v", preallocate), func(t *testing.T) {
			opts := WALOptions{Preallocate: preallocate, SegmentBytes: 8192}
			dir := t.TempDir()
			for life := 0; life < 6; life++ {
				w, err := OpenWALWithOptions(dir, nil, opts)
				if err != nil {
					t.Fatalf("life %d: OpenWALWithOptions: %v", life, err)
				}
				if bad := u2LowerSegmentTails(t, dir); len(bad) > 0 {
					t.Errorf("life %d after open: %v", life, bad)
				}
				u2Append(t, w, 30+life*37)
				if bad := u2LowerSegmentTails(t, dir); len(bad) > 0 {
					t.Errorf("life %d after appends: %v", life, bad)
				}
				switch life % 3 {
				case 0:
					crashed := u2CopyLogDir(t, dir)
					closeWAL(t, w)
					dir = crashed
				case 1:
					closeWAL(t, w)
				case 2:
					crashed := u2CopyLogDir(t, dir)
					closeWAL(t, w)
					started, err := OpenWALWithOptions(crashed, nil, opts)
					if err != nil {
						t.Fatalf("life %d: OpenWALWithOptions on the killed copy: %v", life, err)
					}
					killedAgain := u2CopyLogDir(t, crashed)
					closeWAL(t, started)
					dir = killedAgain
				}
			}
			w, err := OpenWALWithOptions(dir, nil, opts)
			if err != nil {
				t.Fatalf("last OpenWALWithOptions: %v", err)
			}
			if bad := u2LowerSegmentTails(t, dir); len(bad) > 0 {
				t.Errorf("at the end: %v", bad)
			}
			closeWAL(t, w)
		})
	}
}
