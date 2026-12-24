package wire

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"
)

// TestACutWhoseSyncWroteNoMarkerSurvivesAKill: the store's Sync returns nil without writing a marker
// when another sync has already written one at a higher version, and that marker's floor is the one the
// other sync sampled. Here the other sync sampled its floor before the cut read the log's synced
// sequence and read its version after the cut's sync did, so the cut's first sync leaves a marker whose
// floor is below the cut point. The cut must not remove log on that: a node killed right after it would
// refuse to open. [BREAK: take the sync's nil as proof of the marker]
func TestACutWhoseSyncWroteNoMarkerSurvivesAKill(t *testing.T) {
	var parkX, parkCut atomic.Bool
	xParked, xGo := make(chan struct{}), make(chan struct{})
	cutParked, cutGo := make(chan struct{}), make(chan struct{})
	betweenFloorReads = func() {
		if parkX.CompareAndSwap(true, false) {
			close(xParked)
			<-xGo
		}
	}
	t.Cleanup(func() { betweenFloorReads = nil })

	dir := t.TempDir()
	ctx := context.Background()
	node, err := OpenNode(ctx, vouchedTestConfig(t, NodeConfig{Dir: dir, MemTableMB: 8}))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = node.CloseAbruptly() })
	node.SetLogSegmentBytes(4 << 10)
	if _, err := node.CreateDatabase(ctx, "app"); err != nil {
		t.Fatal(err)
	}
	if _, err := node.CreateBucket(ctx, "app", "User", Field{Name: "Name", Type: "string"}, Field{Name: "Age", Type: "int"}, Field{Name: "City", Type: "string"}); err != nil {
		t.Fatal(err)
	}
	write := func(id string) {
		t.Helper()
		if _, err := node.Upsert(ctx, "app", "User", u30iUser(id, "v", 1)); err != nil {
			t.Fatal(err)
		}
	}
	for i := range 30 {
		write(fmt.Sprintf("a%d", i))
	}

	// The other sync: it has read the log's synced sequence for its floor and has not synced yet.
	parkX.Store(true)
	xDone := make(chan error, 1)
	go func() { xDone <- node.kv.Sync() }()
	<-xParked
	syncedAtX := node.wal.SyncedSequence()

	for i := range 90 {
		write(fmt.Sprintf("b%d", i))
	}

	// The cut's own store sync parks after Badger's sync returned its version, before the marker.
	node.kv.SetLogBarrier(func() error {
		if parkCut.CompareAndSwap(true, false) {
			close(cutParked)
			<-cutGo
		}
		return nil
	})
	parkCut.Store(true)
	outcome := make(chan LogCutOutcome, 1)
	go func() { outcome <- node.AttemptLogCut(ctx) }()
	select {
	case <-cutParked:
	case out := <-outcome:
		t.Fatalf("SCENARIO NOT REACHED: the attempt ended before its store sync: %+v", out)
	case <-time.After(30 * time.Second):
		t.Fatal("SCENARIO NOT REACHED: the cut's sync never reached the barrier")
	}
	write("a0") // one commit above the version the cut's sync read
	close(xGo)
	if err := <-xDone; err != nil {
		t.Fatalf("the other sync: %v", err)
	}
	close(cutGo)
	out := <-outcome
	first, err := node.wal.FirstSequenceChecked()
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("the other sync sampled its floor at synced sequence %d; the cut = %+v; the log now begins at %d", syncedAtX, out, first)
	if out.Removed == 0 || first <= syncedAtX+1 {
		t.Fatalf("SCENARIO NOT REACHED: removed %d segments, first %d, the other sync's floor %d", out.Removed, first, syncedAtX+1)
	}

	// The image of a kill right after the cut.
	imageDir := t.TempDir()
	writeStoreImage(t, imageDir, takeStore(t, dir))
	copyNodeExceptStore(t, dir, imageDir)
	reopened, err := OpenNode(ctx, vouchedTestConfig(t, NodeConfig{Dir: imageDir, MemTableMB: 8}))
	if err != nil {
		t.Fatalf("after a kill right after a cut that removed %d segments, the open refused: %v", out.Removed, err)
	}
	_ = reopened.Close()
}
