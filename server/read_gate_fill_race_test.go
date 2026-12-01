package server

import (
	"testing"

	"github.com/hoarddb/hoarddb-server/store"
)

// TestAnApplyThatMovesThePositionClearsTheCachedZeroPosition: the cache keeps
// "the position is zero" for a term-0 copy, and an apply that carries the
// origin's sequence moves the position in the state document, so the cache
// must stop saying zero or a term-0 copy that has applied entries would be
// judged opened by the owner-with-no-lineage rule (BUG-0566).
func TestAnApplyThatMovesThePositionClearsTheCachedZeroPosition(t *testing.T) {
	var rec bucketRec
	rec.setLineageStateLocked(store.BucketState{})
	rec.noteAppliedLocked(0, false)
	if rec.lineageFlags.Load()&lineagePositionZero == 0 {
		t.Fatalf("an apply with no origin sequence cleared the zero position")
	}
	rec.noteAppliedLocked(9, false)
	if rec.lineageFlags.Load()&lineagePositionZero != 0 {
		t.Errorf("an apply at origin sequence 9 left the cache saying the position is zero")
	}
	rec.noteAppliedLocked(9, true)
	if rec.lineageFlags.Load()&lineageOpened == 0 {
		t.Errorf("an apply this node originated did not mark the cache opened")
	}
	var unknown bucketRec
	unknown.noteAppliedLocked(9, true)
	if unknown.lineageFlags.Load() != 0 {
		t.Errorf("an apply filled a cache that was unknown")
	}
}
