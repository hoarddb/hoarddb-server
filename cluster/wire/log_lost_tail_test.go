package wire

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/hoarddb/hoarddb-server/storage"
)

// lostTailImage is the data directory of a single node that was killed after its log had run past
// the store's last sync, and whose log then lost every entry: retention had removed the segments
// below the newest one, and the newest one's first entry is cut short.
type lostTailImage struct {
	dir     string
	synced  []string // documents written before the store's last sync
	lastSeq uint64   // the last sequence the log gave
	newest  string   // the newest segment's file name
}

func newLostTailImage(t *testing.T) lostTailImage {
	t.Helper()
	node, dir, _ := openQuietNode(t)
	image := lostTailImage{dir: t.TempDir(), synced: clampFillers(t, node, "m", 80)}
	if err := node.TruncateLogBelow(node.wal.LastSequence()); err != nil {
		t.Fatal(err)
	}
	atSync := takeStore(t, dir)
	// No rotation from here on, so the writes after the sync stay in the one segment that is left.
	node.SetLogSegmentBytes(1 << 20)
	clampFillers(t, node, "late", 10)
	image.lastSeq = node.wal.LastSequence()
	if err := node.Close(); err != nil {
		t.Fatal(err)
	}
	writeStoreImage(t, image.dir, atSync)
	copyNodeExceptStore(t, dir, image.dir)

	segments, err := filepath.Glob(filepath.Join(image.dir, "wal", "wal_*.log"))
	if err != nil || len(segments) != 1 {
		t.Fatalf("SCENARIO NOT REACHED: the log holds segments %v (%v), want one", segments, err)
	}
	image.newest = filepath.Base(segments[0])
	if _, floor := markerOf(t, filepath.Join(image.dir, "badger")); floor == 0 || floor > image.lastSeq {
		t.Fatalf("SCENARIO NOT REACHED: the marker's floor is %d, want one at or below the log's last sequence %d", floor, image.lastSeq)
	}
	if err := os.Truncate(segments[0], storage.WALSegmentHeaderLen+30); err != nil {
		t.Fatal(err)
	}
	return image
}

// requireNoSequenceAgain opens the node twice, so the second start meets a log that is still
// empty, and requires the next write to take a log sequence above every one the log gave.
func (image lostTailImage) requireNoSequenceAgain(t *testing.T) {
	t.Helper()
	first := openQuiet(t, image.dir)
	requireReadable(t, first, image.synced, "first")
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	second := openQuiet(t, image.dir)
	before := second.wal.LastSequence()
	clampFillers(t, second, "new", 1)
	if before < image.lastSeq {
		t.Errorf("the next write was given log sequence %d, which the log gave before (up to %d)", before+1, image.lastSeq)
	}
	if err := second.Close(); err != nil {
		t.Fatal(err)
	}
	requireReadable(t, openQuiet(t, image.dir), image.synced, "first")
}

// TestANodeWhoseLogLostEveryEntryStartsAndGivesNoSequenceAgain: the store's last sync covers only a
// part of what the log gave, so the witness check alone lets the rest be given again (BUG-1281).
// The node must also still start: the sequences passed over are not records retention removed.
func TestANodeWhoseLogLostEveryEntryStartsAndGivesNoSequenceAgain(t *testing.T) {
	newLostTailImage(t).requireNoSequenceAgain(t)
}

// TestANodeStartsAfterARepairThatFoundNoEntry: the repair of the same log ends its skip far above
// the log's last sequence (BUG-1276), and the node must start on it.
func TestANodeStartsAfterARepairThatFoundNoEntry(t *testing.T) {
	image := newLostTailImage(t)
	if _, err := storage.RepairWAL(filepath.Join(image.dir, "wal"), nil, storage.RepairRequest{
		Segment: image.newest, Offset: storage.WALSegmentHeaderLen, Output: io.Discard,
	}); err != nil {
		t.Fatalf("RepairWAL: %v", err)
	}
	image.requireNoSequenceAgain(t)
}

// TestALostLogTheStoreStillNeedsRefusesTheOpen: the store's marker says it is owed records from
// sequence 2, and its pair records show the log gave sequences above that. Passing over the lost
// end must not turn that refusal into a start, on the first open or on the next, which finds the
// passed-over end already recorded. [BREAK: ignore the pair cursors in lacksOwedRecords]
func TestALostLogTheStoreStillNeedsRefusesTheOpen(t *testing.T) {
	log := markerFloorBelowTheHorizon(t)
	segments, err := filepath.Glob(filepath.Join(log.dir, "wal", "wal_*.log"))
	if err != nil || len(segments) != 1 {
		t.Fatalf("SCENARIO NOT REACHED: the log holds segments %v (%v), want one", segments, err)
	}
	if err := os.Truncate(segments[0], storage.WALSegmentHeaderLen+30); err != nil {
		t.Fatal(err)
	}
	for attempt := 1; attempt <= 2; attempt++ {
		node, err := OpenNode(context.Background(), vouchedTestConfig(t, NodeConfig{Dir: log.dir}))
		if err == nil {
			_ = node.Close()
			t.Fatalf("start %d: the node opened although its store is owed records the log lost", attempt)
		}
		if !errors.Is(err, storage.ErrBelowHorizon) {
			t.Fatalf("start %d: the open was refused with %v, want the horizon refusal", attempt, err)
		}
	}
}
