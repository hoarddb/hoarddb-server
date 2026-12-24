package storage

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
)

// walHeaderFlips are single-bit changes to a segment format 2 header: the
// magic and purpose bytes (the segment then no longer starts with the format 2
// signature), the flags byte in three places (one turns it into what a format 1
// sealed header would hold, one swaps plain and sealed, one sets an unknown
// flag), the reserved byte, and the generation every entry's checksum covers.
var walHeaderFlips = []struct {
	name   string
	offset int
	mask   byte
}{
	{"magic byte 0", 0, 0x01},
	{"purpose byte 5", 5, 0x01},
	{"flags byte 6 bit 0", 6, 0x01},
	{"flags byte 6 bit 1", 6, 0x02},
	{"flags byte 6 bit 7", 6, 0x80},
	{"reserved byte 7", 7, 0x01},
	{"generation byte 20", 20, 0x01},
}

// flipSegmentHeaderBit flips mask in byte offset of segment index's header and
// returns the damaged image written back.
func flipSegmentHeaderBit(t *testing.T, dir string, index, offset int, mask byte) []byte {
	t.Helper()
	path := segmentFilePath(dir, index)
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading %s before damaging its header: %v", segmentFileName(index), err)
	}
	if !hasSegmentHeader(raw) {
		t.Fatalf("%s has no format-2 header to damage", segmentFileName(index))
	}
	raw[offset] ^= mask
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatalf("writing the damaged header of %s: %v", segmentFileName(index), err)
	}
	return raw
}

// requireHeaderDamageRefusal opens dir and requires the damaged-log refusal
// for the header of segment wantIndex: offset 0, no good entry in that
// segment, the last good sequence below it, every segment byte for byte as it
// was and no new segment. When the open wrongly succeeds it reports what the
// open cut and whether the next append reuses one of the log's sequences.
func requireHeaderDamageRefusal(t *testing.T, dir string, keys WALKeySource, wantIndex int, lastSeq, wantLastGood uint64) {
	t.Helper()
	before := snapshotWALSegments(t, dir)
	w, err := OpenWAL(dir, keys)
	if err == nil {
		if recovery := w.Recovery(); recovery != nil {
			t.Errorf("OpenWAL cut the log: %+v; want a refusal that cuts nothing", *recovery)
		}
		if seq, appendErr := w.Append("bucket", OpInsert, []byte("after"), []byte("v")); appendErr == nil && seq <= lastSeq {
			t.Errorf("Append after the open was given sequence %d, which the log already held (1 to %d)", seq, lastSeq)
		}
		_ = w.Close()
		t.Fatalf("OpenWAL accepted a damaged header of %s, want a refusal", segmentFileName(wantIndex))
	}
	var damaged *WALDamagedError
	if !errors.As(err, &damaged) {
		t.Fatalf("OpenWAL error = %v (%T), want *WALDamagedError", err, err)
	}
	path := segmentFilePath(dir, wantIndex)
	if damaged.Segment != segmentFileName(wantIndex) || damaged.Path != path {
		t.Errorf("Segment/Path = %q/%q, want %q/%q", damaged.Segment, damaged.Path, segmentFileName(wantIndex), path)
	}
	if damaged.Offset != 0 {
		t.Errorf("Offset = %d, want 0: the header is the damage", damaged.Offset)
	}
	if damaged.LastGoodOffset != -1 || damaged.LastGoodSeq != wantLastGood {
		t.Errorf("last good = sequence %d at offset %d, want sequence %d in an earlier segment (offset -1)",
			damaged.LastGoodSeq, damaged.LastGoodOffset, wantLastGood)
	}
	for _, want := range []string{segmentFileName(wantIndex), "segment header", "nothing was changed"} {
		if !strings.Contains(damaged.Error(), want) {
			t.Errorf("error %q lacks %q", damaged.Error(), want)
		}
	}
	requireSegmentsUnchanged(t, dir, before)
}

// TestWALOpenRefusesADamagedHeaderOfTheActiveSegment: one flipped bit in the
// format 2 header of the only segment of a five-entry log is damage, never a
// torn tail. The open refuses naming the segment and offset 0, changes no byte
// and starts no segment, so no sequence the log held is given again. Break by
// reading a header that is not the format 2 signature as format 1, or by
// cutting a segment whose first frame fails under its own header as a torn
// tail: the open then cuts the segment to 0 or 24 bytes and the next append is
// given sequence 1.
func TestWALOpenRefusesADamagedHeaderOfTheActiveSegment(t *testing.T) {
	for _, mode := range walKeyModes {
		for _, flip := range walHeaderFlips {
			t.Run(mode.name+"/"+flip.name, func(t *testing.T) {
				keys := mode.keys(t)
				dir := t.TempDir()
				writeFormat2Log(t, dir, keys, 5)
				flipSegmentHeaderBit(t, dir, 1, flip.offset, flip.mask)
				requireHeaderDamageRefusal(t, dir, keys, 1, 5, 0)
			})
		}
	}
}

// TestWALOpenRefusesADamagedHeaderOfALowerSegment: the open checks the first
// entry of the segment below the tail before it trusts its sequence; a damaged
// header there is the same refusal, naming that segment, not a bare parse error
// with no way out. Break as above.
func TestWALOpenRefusesADamagedHeaderOfALowerSegment(t *testing.T) {
	for _, mode := range walKeyModes {
		for _, flip := range walHeaderFlips {
			t.Run(mode.name+"/"+flip.name, func(t *testing.T) {
				keys := mode.keys(t)
				dir := t.TempDir()
				segments := writeSegmentedFormat2Log(t, dir, keys, 2)
				if len(segments) < 3 {
					t.Fatalf("the log holds %d segments, want 3", len(segments))
				}
				lastOfFirst := lastSequenceInImage(t, dir, keys, 1)
				lastSeq := lastSequenceInImage(t, dir, keys, len(segments))
				flipSegmentHeaderBit(t, dir, 2, flip.offset, flip.mask)
				requireHeaderDamageRefusal(t, dir, keys, 2, lastSeq, lastOfFirst)
			})
		}
	}
}

// lastSequenceInImage scans segment index of dir and returns its last
// sequence.
func lastSequenceInImage(t *testing.T, dir string, keys WALKeySource, index int) uint64 {
	t.Helper()
	scanned := scanSegmentForTest(t, dir, keys, index)
	if scanned.entryCount == 0 {
		t.Fatalf("%s holds no entry", segmentFileName(index))
	}
	return scanned.lastSeq
}

// TestWALOpenStillCutsATornEntryAfterAWholeHeader is the guard for the header
// check: a log whose header is whole and whose last entry is incomplete opens
// and is cut where its entries end, exactly as before, and a fresh segment
// whose only entry is incomplete is cut to its header. It passes before the
// header check by design and must keep passing after it.
func TestWALOpenStillCutsATornEntryAfterAWholeHeader(t *testing.T) {
	for _, mode := range walKeyModes {
		t.Run(mode.name+"/incomplete last entry", func(t *testing.T) {
			keys := mode.keys(t)
			dir := t.TempDir()
			raw := writeFormat2Log(t, dir, keys, 5)
			offsets, _ := entryOffsetsOf(t, raw)
			if len(offsets) != 5 {
				t.Fatalf("entryOffsetsOf found %d entries, want 5", len(offsets))
			}
			if err := os.WriteFile(segmentFilePath(dir, 1), raw[:offsets[4]+10], 0o600); err != nil {
				t.Fatalf("cutting the last entry short: %v", err)
			}
			w, entries := reopenAndRead(t, dir, keys)
			if len(entries) != 4 {
				t.Fatalf("read %d entries after the torn tail, want 4", len(entries))
			}
			recovery := w.Recovery()
			if recovery == nil || recovery.Segment != 1 || recovery.RecoveredTo != int64(offsets[4]) {
				t.Fatalf("Recovery() = %+v, want segment 1 cut at offset %d", recovery, offsets[4])
			}
			seq, err := w.Append("bucket", OpInsert, []byte("next"), []byte("v"))
			if err != nil || seq != 5 {
				t.Fatalf("Append after the torn tail = %d, %v; want 5", seq, err)
			}
		})
		t.Run(mode.name+"/incomplete only entry", func(t *testing.T) {
			keys := mode.keys(t)
			dir := t.TempDir()
			raw := writeFormat2Log(t, dir, keys, 1)
			if err := os.WriteFile(segmentFilePath(dir, 1), raw[:len(raw)-5], 0o600); err != nil {
				t.Fatalf("cutting the only entry short: %v", err)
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

// TestWALReaderRefusesADamagedHeaderBelowTheOpensReach: the open reads only
// the first entry of the segment below its tail, so a damaged header two
// segments down is found by the reader, which refuses with the damaged-log
// refusal at offset 0 of that segment and the repair command. Break by reading
// a header that is not the format 2 signature as format 1.
func TestWALReaderRefusesADamagedHeaderBelowTheOpensReach(t *testing.T) {
	for _, mode := range walKeyModes {
		t.Run(mode.name, func(t *testing.T) {
			keys := mode.keys(t)
			dir := t.TempDir()
			segments := writeSegmentedFormat2Log(t, dir, keys, 3)
			if len(segments) < 4 {
				t.Fatalf("the log holds %d segments, want 4", len(segments))
			}
			flipSegmentHeaderBit(t, dir, 1, 0, 0x01)
			w, err := OpenWAL(dir, keys)
			if err != nil {
				t.Fatalf("OpenWAL refused damage it does not read: %v", err)
			}
			t.Cleanup(func() { _ = w.Close() })
			_, err = w.ReadFrom(1)
			var damaged *WALDamagedError
			if !errors.As(err, &damaged) {
				t.Fatalf("ReadFrom(1) error = %v (%T), want *WALDamagedError", err, err)
			}
			if damaged.Segment != segmentFileName(1) || damaged.Offset != 0 || !damaged.FoundByReader {
				t.Errorf("refusal = %s:%d (by reader %v), want %s:0 by the reader", damaged.Segment, damaged.Offset, damaged.FoundByReader, segmentFileName(1))
			}
			for _, want := range []string{fmt.Sprintf("-repair-log %s:0", segmentFileName(1)), "segment header"} {
				if !strings.Contains(damaged.Error(), want) {
					t.Errorf("error %q lacks %q", damaged.Error(), want)
				}
			}
		})
	}
}

// TestWALRepairDiscardsASegmentWithADamagedHeader: the repair takes the
// refusal's segment and offset 0, copies the segment aside, lists its bytes as
// unreadable (the damaged header and every entry after it), records a skip over
// every sequence the segment could hold and cuts it to nothing. The next open
// succeeds and gives no sequence the log held. Break by leaving the skip out:
// the next append is then 1.
func TestWALRepairDiscardsASegmentWithADamagedHeader(t *testing.T) {
	for _, mode := range walKeyModes {
		for _, flip := range []struct {
			name   string
			offset int
			mask   byte
		}{{"magic byte 0", 0, 0x01}, {"flags byte 6 bit 1", 6, 0x02}, {"generation byte 20", 20, 0x01}} {
			t.Run(mode.name+"/"+flip.name, func(t *testing.T) {
				keys := mode.keys(t)
				ringDir, dir := newRepairRingDir(t)
				writeFormat2Log(t, dir, keys, 5)
				damaged := flipSegmentHeaderBit(t, dir, 1, flip.offset, flip.mask)

				var listing bytes.Buffer
				repaired, err := RepairWAL(dir, keys, RepairRequest{Segment: segmentFileName(1), Offset: 0, Output: &listing})
				if err != nil {
					t.Fatalf("RepairWAL(%s:0): %v", segmentFileName(1), err)
				}
				if repaired.Segment != segmentFileName(1) || repaired.Offset != 0 || repaired.LastGoodSeq != 0 {
					t.Errorf("repaired %s:%d after sequence %d, want %s:0 after 0", repaired.Segment, repaired.Offset, repaired.LastGoodSeq, segmentFileName(1))
				}
				if repaired.SkipThrough < 5 {
					t.Errorf("SkipThrough = %d, want at least 5, the log's last sequence", repaired.SkipThrough)
				}
				wantLine := fmt.Sprintf("discard unreadable bytes: %s offsets 0 to %d (%d bytes; the damaged segment header and every entry after it)",
					segmentFileName(1), len(damaged)-1, len(damaged))
				if !strings.Contains(listing.String(), wantLine) {
					t.Errorf("listing %q lacks %q", listing.String(), wantLine)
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
				if seq <= 5 {
					t.Fatalf("Append after the repair was given sequence %d, which the log held before (1 to 5)", seq)
				}
			})
		}
	}
}

// TestWALRepairOfTheLowestRetainedSegmentKeepsThePrunedHorizon: when
// retention has removed the segments below the damaged one, the repair knows
// no last good sequence (it reads 0), but the sequences below the damaged
// segment were pruned, not discarded. A reader asking for one of them after
// the repair must still be told it is below the horizon, so a lagging copy is
// sent to a fresh copy, never told that those sequences were passed over
// (BUG-1266).
func TestWALRepairOfTheLowestRetainedSegmentKeepsThePrunedHorizon(t *testing.T) {
	for _, mode := range walKeyModes {
		t.Run(mode.name+"/first entry damaged", func(t *testing.T) {
			keys := mode.keys(t)
			dir, prunedThrough, lastSeq := newPrunedRepairLog(t, keys)
			damageFirstFrame(t, dir, 2, flipStoredChecksumInFirstFrame)
			repaired := repairForHorizonTest(t, dir, keys, 2, walFileHeaderLen)
			// The damaged entry held prunedThrough+1; the one after it is whole.
			if repaired.FirstDiscardedSeq != prunedThrough+2 {
				t.Fatalf("the lowest whole discarded sequence is %d, want %d", repaired.FirstDiscardedSeq, prunedThrough+2)
			}
			requirePrunedHorizon(t, dir, keys, []uint64{1, prunedThrough}, []uint64{prunedThrough + 2, lastSeq}, lastSeq)
		})
		t.Run(mode.name+"/header damaged", func(t *testing.T) {
			keys := mode.keys(t)
			dir, prunedThrough, lastSeq := newPrunedRepairLog(t, keys)
			lastInDamaged := lastSequenceInImage(t, dir, keys, 2)
			flipSegmentHeaderBit(t, dir, 2, 20, 0x01)
			repairForHorizonTest(t, dir, keys, 2, 0)
			requirePrunedHorizon(t, dir, keys, []uint64{1, prunedThrough}, []uint64{lastInDamaged + 1, lastSeq}, lastSeq)
		})
		t.Run(mode.name+"/no whole entry discarded", func(t *testing.T) {
			keys := mode.keys(t)
			dir, prunedThrough, _ := newPrunedRepairLog(t, keys)
			for _, segment := range (&WAL{dir: dir}).listSegments() {
				if segment.index > 2 {
					if err := os.Remove(segmentFilePath(dir, segment.index)); err != nil {
						t.Fatalf("removing %s: %v", segment.name, err)
					}
				}
			}
			lastSeq := lastSequenceInImage(t, dir, keys, 2)
			flipSegmentHeaderBit(t, dir, 2, 20, 0x01)
			if repaired := repairForHorizonTest(t, dir, keys, 2, 0); repaired.DiscardedFrames != 0 {
				t.Fatalf("the repair listed %d whole entries, want 0", repaired.DiscardedFrames)
			}
			requirePrunedHorizon(t, dir, keys, []uint64{1, prunedThrough}, nil, lastSeq)
		})
		t.Run(mode.name+"/above a segment an earlier repair emptied", func(t *testing.T) {
			keys := mode.keys(t)
			dir, prunedThrough, _ := newPrunedRepairLog(t, keys)
			damageFirstFrame(t, dir, 2, flipStoredChecksumInFirstFrame)
			repairForHorizonTest(t, dir, keys, 2, walFileHeaderLen)
			w, err := OpenWAL(dir, keys)
			if err != nil {
				t.Fatalf("OpenWAL after the first repair: %v", err)
			}
			var lastSeq uint64
			for i := 0; i < 3; i++ {
				if lastSeq, err = w.Append("bucket", OpInsert, []byte("between"), []byte("v")); err != nil {
					t.Fatalf("Append between the repairs: %v", err)
				}
			}
			closeWAL(t, w)
			damageFirstFrame(t, dir, 3, flipStoredChecksumInFirstFrame)
			repairForHorizonTest(t, dir, keys, 3, WALSegmentHeaderLen)
			requirePrunedHorizon(t, dir, keys, []uint64{1, prunedThrough}, []uint64{lastSeq}, lastSeq)
		})
	}
}

// TestWALRepairOfAnUnprunedFirstSegmentPassesOverItsFirstEntry is the guard
// for BUG-1266's fix: with segment 1 present nothing was pruned, so the
// repair's skip still starts at 0 and a read from sequence 1 passes over the
// discarded entries. It passes before the fix by design.
func TestWALRepairOfAnUnprunedFirstSegmentPassesOverItsFirstEntry(t *testing.T) {
	for _, mode := range walKeyModes {
		t.Run(mode.name, func(t *testing.T) {
			keys := mode.keys(t)
			_, dir := newRepairRingDir(t)
			segments := writeSegmentedFormat2Log(t, dir, keys, 3)
			lastSeq := lastSequenceInImage(t, dir, keys, len(segments))
			damageFirstFrame(t, dir, 1, flipStoredChecksumInFirstFrame)
			repairForHorizonTest(t, dir, keys, 1, walFileHeaderLen)
			requirePrunedHorizon(t, dir, keys, nil, []uint64{1, lastSeq}, lastSeq)
		})
	}
}

// TestWALRepairAfterOneSessionWroteAndPrunedGivesNoSequenceAgain: one open
// session writes several segments and retention removes all but the newest, so
// the chain file's floor is still the 0 of that open. A repair that finds no
// whole entry then knows no sequence near the ones the log gave, and its skip
// must still end at or above the last of them (BUG-1276). Break by ending the
// skip at the floor plus what the damaged segment could hold: the next append
// is given a sequence the log already gave to another write.
func TestWALRepairAfterOneSessionWroteAndPrunedGivesNoSequenceAgain(t *testing.T) {
	damages := []struct {
		name     string
		segments int
		// more is how many entries follow the first one of the newest segment.
		more   int
		offset int64
		damage func(t *testing.T, dir string, index int)
	}{
		{"header damaged", 5, 0, 0, func(t *testing.T, dir string, index int) {
			flipSegmentHeaderBit(t, dir, index, 20, 0x01)
		}},
		{"only entry damaged", 5, 0, WALSegmentHeaderLen, func(t *testing.T, dir string, index int) {
			damageFirstFrame(t, dir, index, flipStoredChecksumInFirstFrame)
		}},
		// The entries after the damaged one are whole, but numbered above what
		// the segment's bytes could hold counted from the floor, so the probe
		// does not take them for entries of this log.
		{"first entry damaged, whole entries above the probe window", 12, 2, WALSegmentHeaderLen, func(t *testing.T, dir string, index int) {
			damageFirstFrame(t, dir, index, flipStoredChecksumInFirstFrame)
		}},
	}
	for _, mode := range walKeyModes {
		for _, damaged := range damages {
			t.Run(mode.name+"/"+damaged.name, func(t *testing.T) {
				keys := mode.keys(t)
				_, dir := newRepairRingDir(t)
				lastSeq := writeAndPruneInOneSession(t, dir, keys, damaged.segments, damaged.more)
				damaged.damage(t, dir, damaged.segments)
				repaired := repairForHorizonTest(t, dir, keys, damaged.segments, damaged.offset)
				if repaired.DiscardedFrames != 0 {
					t.Fatalf("the repair listed %d whole entries, want 0", repaired.DiscardedFrames)
				}
				if repaired.SkipThrough < lastSeq {
					t.Errorf("SkipThrough = %d, want at least %d, the log's last sequence", repaired.SkipThrough, lastSeq)
				}
				requirePrunedHorizon(t, dir, keys, []uint64{1, lastSeq - 1, lastSeq}, nil, lastSeq)
			})
		}
	}
}

// TestGoneSegmentsEntryBoundCoversAFullSegment ties the bound a lost log's end
// is estimated with to what one segment can hold: the segments of the test
// above are tiny, so it passes with any bound of a few entries. The smallest
// entry is measured on a real append, so a smaller frame or a larger default
// segment fails here (BUG-1276).
func TestGoneSegmentsEntryBoundCoversAFullSegment(t *testing.T) {
	for _, mode := range walKeyModes {
		t.Run(mode.name, func(t *testing.T) {
			w, err := OpenWAL(t.TempDir(), mode.keys(t))
			if err != nil {
				t.Fatalf("OpenWAL: %v", err)
			}
			defer closeWAL(t, w)
			// The first append may rotate to a segment with a checksummed header.
			var sizes [2]int64
			for i := range sizes {
				if _, err := w.Append("", OpInsert, nil, nil); err != nil {
					t.Fatalf("appending the smallest entry: %v", err)
				}
				sizes[i] = w.writeOff
			}
			smallest := sizes[1] - sizes[0]
			if smallest <= 0 {
				t.Fatalf("the second entry moved the write offset from %d to %d", sizes[0], sizes[1])
			}
			full := uint64(w.maxFileSize / smallest)
			for _, gone := range []int{1, 4, 1000} {
				if got := goneSegmentsEntryBound(gone+1, 0); got < uint64(gone)*full {
					t.Errorf("the bound for %d gone segments is %d, want at least %d: %d entries of %d bytes fit in each",
						gone, got, uint64(gone)*full, full, smallest)
				}
			}
			if got := goneSegmentsEntryBound(5, 4); got != 0 {
				t.Errorf("the bound with no segment gone is %d, want 0", got)
			}
		})
	}
}

// writeAndPruneInOneSession opens a new log once, appends until segment
// newest holds its first entry and more after it, has retention remove every
// segment below it and closes the log. It returns the log's last sequence.
func writeAndPruneInOneSession(t *testing.T, dir string, keys WALKeySource, newest, more int) uint64 {
	t.Helper()
	w, err := OpenWALWithOptions(dir, keys, WALOptions{SegmentBytes: 600})
	if err != nil {
		t.Fatalf("OpenWALWithOptions: %v", err)
	}
	defer closeWAL(t, w)
	var lastSeq uint64
	for left := more; w.activeIndex < newest || left > 0; {
		if w.activeIndex == newest {
			left--
		}
		if lastSeq, err = w.Append("bucket", OpInsert, []byte("key"), bytes.Repeat([]byte{'s'}, 100)); err != nil {
			t.Fatalf("Append after sequence %d: %v", lastSeq, err)
		}
	}
	if err := w.Truncate(lastSeq); err != nil {
		t.Fatalf("Truncate(%d): %v", lastSeq, err)
	}
	if left := w.listSegments(); len(left) != 1 || left[0].index != newest {
		t.Fatalf("retention left segments %v, want only %s", left, segmentFileName(newest))
	}
	return lastSeq
}

// newPrunedRepairLog writes a segmented log in a ring directory and has
// retention remove segment 1, so segment 2 is the lowest retained one. It
// returns the last pruned sequence and the last sequence of the log.
func newPrunedRepairLog(t *testing.T, keys WALKeySource) (dir string, prunedThrough, lastSeq uint64) {
	t.Helper()
	_, dir = newRepairRingDir(t)
	segments := writeSegmentedFormat2Log(t, dir, keys, 3)
	if len(segments) < 4 {
		t.Fatalf("the log holds %d segments, want 4", len(segments))
	}
	prunedThrough = lastSequenceInImage(t, dir, keys, 1)
	lastSeq = lastSequenceInImage(t, dir, keys, len(segments))
	w, err := OpenWAL(dir, keys)
	if err != nil {
		t.Fatalf("OpenWAL: %v", err)
	}
	if err := w.Truncate(prunedThrough + 1); err != nil {
		_ = w.Close()
		t.Fatalf("Truncate(%d): %v", prunedThrough+1, err)
	}
	closeWAL(t, w)
	if _, err := os.Stat(segmentFilePath(dir, 1)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("retention kept %s (%v)", segmentFileName(1), err)
	}
	return dir, prunedThrough, lastSeq
}

// repairForHorizonTest repairs dir at offset of segment index.
func repairForHorizonTest(t *testing.T, dir string, keys WALKeySource, index int, offset int64) RepairResult {
	t.Helper()
	repaired, err := RepairWAL(dir, keys, RepairRequest{Segment: segmentFileName(index), Offset: offset})
	if err != nil {
		t.Fatalf("RepairWAL(%s:%d): %v", segmentFileName(index), offset, err)
	}
	return repaired
}

// requirePrunedHorizon opens the repaired log and requires ErrBelowHorizon for
// each pruned sequence, a cursor past the skip for each discarded one, and a
// next sequence above lastSeq. It asks again after the append, when the log
// holds an entry the horizon is read from.
func requirePrunedHorizon(t *testing.T, dir string, keys WALKeySource, pruned, discarded []uint64, lastSeq uint64) {
	t.Helper()
	w, err := OpenWAL(dir, keys)
	if err != nil {
		t.Fatalf("OpenWAL after the repair: %v", err)
	}
	defer closeWAL(t, w)
	requireAnswers := func(when string) {
		t.Helper()
		for _, seq := range pruned {
			if _, err := w.OpenCursor(seq); !errors.Is(err, ErrBelowHorizon) {
				t.Errorf("%s: OpenCursor(%d), a pruned sequence, = %v; want ErrBelowHorizon", when, seq, err)
			}
		}
		for _, seq := range discarded {
			cursor, err := w.OpenCursor(seq)
			if err != nil {
				t.Errorf("%s: OpenCursor(%d), a discarded sequence, = %v; want a cursor past the skip", when, seq, err)
			} else if cursor.NextSeq() <= lastSeq {
				t.Errorf("%s: OpenCursor(%d), a discarded sequence, reads next %d; want above %d", when, seq, cursor.NextSeq(), lastSeq)
			}
		}
	}
	requireAnswers("before an append")
	seq, err := w.Append("bucket", OpInsert, []byte("after"), []byte("v"))
	if err != nil {
		t.Fatalf("Append after the repair: %v", err)
	}
	if seq <= lastSeq {
		t.Errorf("Append after the repair was given sequence %d, which the log held before (up to %d)", seq, lastSeq)
	}
	requireAnswers("after an append")
}
