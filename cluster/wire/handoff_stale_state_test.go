package wire

import (
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// u1Lowered is epoch 1 with step_down_ms lowered from u0813Raised to 1500 at state_seq 6, as the
// state at seq says it.
func u1Lowered(seq int64) cluster.ClusterState {
	state := u0813WithStepDown(u33State(1, 3, u33Active("A", "B", "C")), seq, 1500)
	state.PriorStopBoundMs, state.PriorStopBoundSeq = u0813RaisedBound.Milliseconds(), 6
	return state
}

// TestASameBoundStateAfterALoweringOpensNoWindow (BUG-1165; A0a review F3 asserted the opposite):
// the window belongs to the lowering at seq 6, and the anchor already known (seq 9) settles it.
// Neither seq 10 nor a stale seq 9 fed after it lowers anything, so neither holds the window again:
// seq 10 used to re-hold it pending its own anchor, and a barrier opened then waited for a grantor
// to apply a state that changed no lease. The barrier opened after them is not pending and waits
// B_old from its own opening, which is past the window's end.
func TestASameBoundStateAfterALoweringOpensNoWindow(t *testing.T) {
	raised := u0813WithStepDown(u33State(1, 3, u33Active("A", "B", "C")), 4, u0813Raised)
	node, slot := u0813Owner(t, raised)
	t0 := time.Second
	node.clock.set(t0)
	node.h.OnEpoch(u1Lowered(6))
	anchorAt := t0 + 100*time.Millisecond
	node.h.NoteGrantorApplied(9, anchorAt)

	feed10 := t0 + time.Second
	node.clock.set(feed10)
	node.h.OnEpoch(u1Lowered(10))
	if _, decided := node.h.RestartHold(slot, u33DB, 3, 1); !decided {
		t.Fatal("RestartHold is undecided at the epoch it was fed")
	}
	node.clock.set(feed10 + 10*time.Millisecond)
	node.h.OnEpoch(u1Lowered(9)) // the stale state the supervisor read before draining the queue
	node.h.NoteGrantorApplied(10, t0+2*time.Second)

	node.h.mu.Lock()
	barrier := node.h.pairs[pairKey{slot, u33DB}].barrier
	node.h.mu.Unlock()
	if barrier.BoundPending || barrier.Bound != u0813RaisedBound {
		t.Fatalf("pending %v, bound %s; want a barrier that waits B_old (%s) and is not waiting for an anchor: seq 6's window is already settled by seq 9",
			barrier.BoundPending, barrier.Bound, u0813RaisedBound)
	}
}

// TestAStaleStateInTheEpochIsNotFed pins the `StateSeq >= fedSeq` guard of OnEpoch: the supervisor
// feeds the states it queued before the one it read, so seq 9 can follow seq 10. Fed, it would
// refresh the databases from the older state, overwrite the dead-after setting, and move fedSeq
// back so SawState(10) turned false, and a barrier would read the older state's settings.
func TestAStaleStateInTheEpochIsNotFed(t *testing.T) {
	node, _ := u0813Owner(t, u33State(1, 3, u33Active("A", "B", "C")))
	newer := u33State(1, 3, u33Active("A", "B", "C"), int64(u33DB), int64(u33DB)+1)
	newer.StateSeq, newer.Settings.DeadMs = 10, 9000
	stale := u33State(1, 3, u33Active("A", "B", "C"))
	stale.StateSeq, stale.Settings.DeadMs = 9, 3000
	node.h.OnEpoch(newer)
	node.h.OnEpoch(stale)

	node.h.mu.Lock()
	databases, deadAfter, fed := len(node.h.rf), node.h.deadAfter, node.h.fedSeq
	node.h.mu.Unlock()
	if databases != 2 || deadAfter != 9*time.Second || fed != 10 {
		t.Fatalf("after seq 10 then a stale seq 9: %d databases, dead after %s, fed seq %d; want 2, 9s, 10", databases, deadAfter, fed)
	}
	if !node.h.SawState(10) {
		t.Fatal("SawState(10) is false after a stale seq 9 was fed")
	}
}
