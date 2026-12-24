package storage

import (
	"os"
	"path/filepath"
	"testing"
)

// lostTailDamages leave the newest segment of a log whose lower segments
// retention removed with no entry the open can read, by means the open takes
// for a torn tail and not for damage.
var lostTailDamages = []struct {
	name     string
	segments int
	// more is how many entries follow the first one of the newest segment.
	more   int
	damage func(t *testing.T, dir string, index int)
}{
	{"only entry cut short", 5, 0, func(t *testing.T, dir string, index int) {
		cutSegmentTo(t, dir, index, func(size int64) int64 { return size - 30 })
	}},
	{"every entry gone", 5, 0, func(t *testing.T, dir string, index int) {
		cutSegmentTo(t, dir, index, func(int64) int64 { return WALSegmentHeaderLen })
	}},
	// The entries after the damaged one are whole, but numbered above what the
	// segment's bytes could hold counted from the floor, so the probe does not
	// take them for entries of this log.
	{"first entry damaged, whole entries above the probe window", 12, 2, func(t *testing.T, dir string, index int) {
		damageFirstFrame(t, dir, index, flipStoredChecksumInFirstFrame)
	}},
}

func cutSegmentTo(t *testing.T, dir string, index int, newSize func(size int64) int64) {
	t.Helper()
	path := segmentFilePath(dir, index)
	stat, err := os.Stat(path)
	if err != nil {
		t.Fatalf("measuring %s before cutting it: %v", segmentFileName(index), err)
	}
	if err := os.Truncate(path, newSize(stat.Size())); err != nil {
		t.Fatalf("cutting %s: %v", segmentFileName(index), err)
	}
}

// TestWALOpenAfterRetentionAndALostTailGivesNoSequenceAgain: one session writes
// several segments and retention removes all but the newest, so the chain
// file's floor is still the 0 of that open. When the open then finds no entry
// in the newest segment either, nothing on disk names a sequence near the ones
// the log gave, and the next append must still be above the last of them
// (BUG-1281). Break by minting the open's link at the chain floor.
func TestWALOpenAfterRetentionAndALostTailGivesNoSequenceAgain(t *testing.T) {
	for _, mode := range walKeyModes {
		for _, lost := range lostTailDamages {
			t.Run(mode.name+"/"+lost.name, func(t *testing.T) {
				keys, dir := mode.keys(t), t.TempDir()
				lastSeq := writeAndPruneInOneSession(t, dir, keys, lost.segments, lost.more)
				lost.damage(t, dir, lost.segments)
				requirePrunedHorizon(t, dir, keys, []uint64{1, lastSeq - 1, lastSeq}, nil, lastSeq)
			})
		}
	}
}

// TestWALOpenAfterALostTailRaisesTheEndOncePerLoss: the end an open guesses is
// recorded, so later opens of the still empty log keep it instead of raising it
// at every restart. A second loss, after a session that wrote and pruned on top
// of the first guess, needs a new one (BUG-1281).
func TestWALOpenAfterALostTailRaisesTheEndOncePerLoss(t *testing.T) {
	dir := t.TempDir()
	openedAt := func() uint64 {
		t.Helper()
		w, err := OpenWAL(dir, nil)
		if err != nil {
			t.Fatalf("OpenWAL: %v", err)
		}
		defer closeWAL(t, w)
		return w.LastSequence()
	}
	lose := func(newest int) {
		t.Helper()
		cutSegmentTo(t, dir, newest, func(size int64) int64 { return size - 30 })
	}

	firstLast := writeAndPruneInOneSession(t, dir, nil, 5, 0)
	lose(5)
	guessed := openedAt()
	if guessed < firstLast {
		t.Fatalf("the open after the loss ends the log at %d, want at least %d", guessed, firstLast)
	}
	for restart := 1; restart <= 2; restart++ {
		if got := openedAt(); got != guessed {
			t.Fatalf("restart %d of the empty log ends it at %d, want it unchanged at %d", restart, got, guessed)
		}
	}

	secondLast := writeAndPruneInOneSession(t, dir, nil, 14, 0)
	if secondLast <= guessed {
		t.Fatalf("the second session ended at %d, not above the first guess %d", secondLast, guessed)
	}
	lose(14)
	requirePrunedHorizon(t, dir, nil, []uint64{1, firstLast, guessed + 1, secondLast}, nil, secondLast)
}

// loseEveryEntryCleanly cuts the newest segment that holds bytes after its
// header at that header, so the open finds an empty log and no torn byte that
// tells of the loss.
func loseEveryEntryCleanly(t *testing.T, dir string) {
	t.Helper()
	segments := (&WAL{dir: dir}).listSegments()
	for i := len(segments) - 1; i >= 0; i-- {
		stat, err := os.Stat(segmentFilePath(dir, segments[i].index))
		if err != nil {
			t.Fatalf("measuring %s: %v", segments[i].name, err)
		}
		if stat.Size() > WALSegmentHeaderLen {
			cutSegmentTo(t, dir, segments[i].index, func(int64) int64 { return WALSegmentHeaderLen })
			return
		}
	}
	t.Fatal("SCENARIO NOT REACHED: no segment holds an entry to lose")
}

// skippedLogs leave a log whose last chain record is a skip, by each way the log
// records one. dir is a ring's log directory, so RepairWAL can run on it.
var skippedLogs = []struct {
	name string
	skip func(t *testing.T, dir string, keys WALKeySource)
}{
	{"guessed end", func(t *testing.T, dir string, keys WALKeySource) {
		writeAndPruneInOneSession(t, dir, keys, 5, 0)
		loseEveryEntryCleanly(t, dir)
		reopenedEnd(t, dir, keys)
	}},
	{"repair", func(t *testing.T, dir string, keys WALKeySource) {
		writeAndPruneInOneSession(t, dir, keys, 5, 0)
		damageFirstFrame(t, dir, 5, flipStoredChecksumInFirstFrame)
		repairForHorizonTest(t, dir, keys, 5, WALSegmentHeaderLen)
	}},
	{"fast forward", func(t *testing.T, dir string, keys WALKeySource) {
		w, err := OpenWAL(dir, keys)
		if err != nil {
			t.Fatalf("OpenWAL: %v", err)
		}
		defer closeWAL(t, w)
		if moved, err := w.FastForward(100); err != nil || !moved {
			t.Fatalf("FastForward(100) = %v, %v, want moved", moved, err)
		}
	}},
}

// reopenedEnd opens and closes the log and returns the end that open gave it.
func reopenedEnd(t *testing.T, dir string, keys WALKeySource) uint64 {
	t.Helper()
	w, err := OpenWAL(dir, keys)
	if err != nil {
		t.Fatalf("OpenWAL: %v", err)
	}
	defer closeWAL(t, w)
	return w.LastSequence()
}

// TestWALOpenAfterACleanLossOnASkipGivesNoSequenceAgain: a session that opened
// on a skip wrote, pruned and lost every entry with no torn byte left. The chain
// file's floor is still that skip, as it is for a log nothing was written to,
// and the open must tell the two apart (BUG-1281). Break by keeping the end
// whenever the last skip is the floor.
func TestWALOpenAfterACleanLossOnASkipGivesNoSequenceAgain(t *testing.T) {
	for _, mode := range walKeyModes {
		for _, skipped := range skippedLogs {
			t.Run(mode.name+"/"+skipped.name, func(t *testing.T) {
				keys := mode.keys(t)
				_, dir := newRepairRingDir(t)
				skipped.skip(t, dir, keys)
				lastSeq := writeAndPruneInOneSession(t, dir, keys, 14, 0)
				loseEveryEntryCleanly(t, dir)
				requirePrunedHorizon(t, dir, keys, []uint64{1, lastSeq - 1, lastSeq}, nil, lastSeq)
			})
		}
	}
}

// TestWALOpenAfterACleanLossOfAnUnprunedSessionGivesNoSequenceAgain: the same
// loss after a session too short for retention to remove a segment, so the
// segments on disk are those of a log nothing was written to (BUG-1281).
func TestWALOpenAfterACleanLossOfAnUnprunedSessionGivesNoSequenceAgain(t *testing.T) {
	for _, skipped := range skippedLogs[:2] {
		t.Run(skipped.name, func(t *testing.T) {
			_, dir := newRepairRingDir(t)
			skipped.skip(t, dir, nil)
			w, err := OpenWAL(dir, nil)
			if err != nil {
				t.Fatalf("OpenWAL: %v", err)
			}
			var lastSeq uint64
			for range 3 {
				if lastSeq, err = w.Append("bucket", OpInsert, []byte("key"), []byte("v")); err != nil {
					t.Fatalf("Append: %v", err)
				}
			}
			closeWAL(t, w)
			loseEveryEntryCleanly(t, dir)
			requirePrunedHorizon(t, dir, nil, []uint64{1, lastSeq - 1, lastSeq}, nil, lastSeq)
		})
	}
}

// TestWALOpenOfAnEmptyLogKeepsItsRecordedEnd: with nothing written since the
// guess or the repair, a restart must not raise the end. It is the guard against
// a fix that guesses again at every open of an empty log.
func TestWALOpenOfAnEmptyLogKeepsItsRecordedEnd(t *testing.T) {
	for _, skipped := range skippedLogs {
		t.Run(skipped.name, func(t *testing.T) {
			_, dir := newRepairRingDir(t)
			skipped.skip(t, dir, nil)
			record, _, err := loadIncarnationChain(dir)
			if err != nil {
				t.Fatalf("loadIncarnationChain: %v", err)
			}
			for restart := 1; restart <= 3; restart++ {
				if got := reopenedEnd(t, dir, nil); got != record.floor() {
					t.Fatalf("restart %d of the empty log ends it at %d, want it unchanged at %d", restart, got, record.floor())
				}
			}
		})
	}
}

// TestWALFirstAppendOnAGuessedEndWaitsForItsRecord: the chain file stops saying
// that nothing was written since the guess before the first entry is, or a crash
// between the two would leave an entry the next open does not know of. An append
// that cannot record it is refused and uses no sequence. Break by writing the
// entry first, or by logging the failure and going on.
func TestWALFirstAppendOnAGuessedEndWaitsForItsRecord(t *testing.T) {
	_, dir := newRepairRingDir(t)
	skippedLogs[0].skip(t, dir, nil)
	w, err := OpenWAL(dir, nil)
	if err != nil {
		t.Fatalf("OpenWAL: %v", err)
	}
	defer closeWAL(t, w)
	guessed := w.LastSequence()
	// A directory under the temporary name makes the chain file's write fail.
	blocker := filepath.Join(dir, walIncarnationFile+".tmp")
	if err := os.Mkdir(blocker, 0o700); err != nil {
		t.Fatal(err)
	}
	if seq, err := w.Append("bucket", OpInsert, []byte("key"), []byte("v")); err == nil {
		t.Fatalf("Append gave sequence %d although the chain file could not be written", seq)
	}
	if err := os.Remove(blocker); err != nil {
		t.Fatal(err)
	}
	seq, err := w.Append("bucket", OpInsert, []byte("key"), []byte("v"))
	if err != nil {
		t.Fatalf("Append once the chain file can be written again: %v", err)
	}
	if seq != guessed+1 {
		t.Fatalf("Append was given sequence %d, want %d: the refused one must not use a number", seq, guessed+1)
	}
}
