package wire

import (
	"sync"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// DrainObserved is called once for each time a write's first section waited for the pending list to
// drain, with how long it waited. Writes of distinct documents never drain. Two concurrent upserts of one
// document do not either: the second is decided on the pending first and joins its group commit. Two
// concurrent inserts of one document do, once: the second is not admitted on the pending first, so it waits
// for it and is refused on the committed store. No document or bucket is named in the call.
func TestDrainObservedCountsTheWritesThatStillWait(t *testing.T) {
	fx := newFixture(t)
	fx.wal.SetFsyncHook(func() { time.Sleep(50 * time.Millisecond) })
	var mu sync.Mutex
	var waits []time.Duration
	fx.w.cfg.DrainObserved = func(waited time.Duration) {
		mu.Lock()
		defer mu.Unlock()
		waits = append(waits, waited)
	}
	observed := func() int {
		mu.Lock()
		defer mu.Unlock()
		return len(waits)
	}

	fx.writeConcurrently(testSlot, pairLockIDs(4))()
	if got := observed(); got != 0 {
		t.Fatalf("four writes of four documents observed %d drains, want none", got)
	}

	upsert := insertOp("hot")
	upsert.Class = cluster.OpUpsert
	release := fx.pairLockHold(t)
	first := fx.startOp(upsert, pipelineRequestID(9, 1))
	fx.waitForLog(t, 4, 1)
	second := fx.startOp(upsert, pipelineRequestID(9, 2))
	fx.waitForLog(t, 4, 2)
	release()
	for _, done := range []<-chan pairLockResult{first, second} {
		if got := fx.mustAnswer(t, done); got.err != nil {
			t.Fatalf("upsert: %v", got.err)
		}
	}
	if got := observed(); got != 0 {
		t.Fatalf("two upserts of one document observed %d drains, want none: the second joins the first's group commit", got)
	}

	fx.wal.SetFsyncHook(func() { time.Sleep(50 * time.Millisecond) })
	fx.writeConcurrently(testSlot, []string{"same", "same"})()
	mu.Lock()
	defer mu.Unlock()
	if len(waits) != 1 {
		t.Fatalf("two inserts of one document observed %d drains, want 1", len(waits))
	}
	if waits[0] <= 0 {
		t.Fatalf("the drain wait was %v, want a positive duration", waits[0])
	}
}
