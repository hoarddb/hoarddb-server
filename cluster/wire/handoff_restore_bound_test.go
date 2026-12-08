package wire

import (
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// u0814Restored is what a snapshot restore hands a node: the state after a lowering of
// step_down_ms from raised to 1500, carrying the bound that was in force before it and the
// state_seq of the lowering, which the node never saw happen.
func u0814Restored(epoch, seq int64) cluster.ClusterState {
	state := u0813WithStepDown(u33State(epoch, 3, u33Active("A", "B", "C")), seq, 1500)
	state.PriorStopBoundMs, state.PriorStopBoundSeq = u0813RaisedBound.Milliseconds(), 5
	return state
}

// TestARestoredNodeKeepsTheLargerBoundForTheOldWindow: a node restored from a snapshot taken
// right after step_down_ms was lowered from 12000 to 1500 was granted nothing under 12000
// itself, but the owner it replaces may hold a lease accepted under it. The hold waits the old
// bound for one old window on this node's own clock and the lowered one after.
// [BUG-0814: the snapshot case; the restored state alone says 1500]
func TestARestoredNodeKeepsTheLargerBoundForTheOldWindow(t *testing.T) {
	restored := u0814Restored(1, 5)
	for _, tc := range []struct {
		name string
		wait time.Duration // boot clock when the hold opens
		want time.Duration
	}{
		{"at boot", 0, u0813RaisedBound},
		{"in the middle of the old window", u0813RaisedBound / 2, u0813RaisedBound},
		{"1 ms before the old window ends", u0813RaisedBound - time.Millisecond, u0813RaisedBound},
		{"when the old window has ended", u0813RaisedBound, 2100 * time.Millisecond},
	} {
		t.Run(tc.name, func(t *testing.T) {
			node, slot := u0813Owner(t, restored)
			node.clock.set(tc.wait)
			if _, decided := node.h.RestartHold(slot, u33DB, 3, 1); !decided {
				t.Fatal("RestartHold is undecided at the epoch it was fed")
			}
			if bound := u0813Bound(t, node, slot); bound != tc.want {
				t.Fatalf("bound %s, want %s", bound, tc.want)
			}
		})
	}
}

// TestALiveNodeDoesNotRestartTheWindowOnEveryStateAfterALowering: the history stays in every
// later state until a setting change clears it, so only a node that never saw the lowering
// (fed state_seq below it) takes it; one that watched it holds its own window once.
// [GUARD: a fix that re-reads the history at every state would hold the old bound for good]
func TestALiveNodeDoesNotRestartTheWindowOnEveryStateAfterALowering(t *testing.T) {
	raised := u0813WithStepDown(u33State(1, 3, u33Active("A", "B", "C")), 4, u0813Raised)
	lowered := u0814Restored(2, 5)
	later := u0814Restored(2, 6)
	node, slot := u0813Owner(t, raised)
	node.h.OnEpoch(lowered)
	node.clock.set(u0813RaisedBound + time.Second) // the window of the lowering has ended
	node.h.OnEpoch(later)
	if _, decided := node.h.RestartHold(slot, u33DB, 3, 2); !decided {
		t.Fatal("RestartHold is undecided at the epoch it was fed")
	}
	if bound := u0813Bound(t, node, slot); bound != 2100*time.Millisecond {
		t.Fatalf("bound %s after the window of a lowering this node watched, want 2.1s", bound)
	}
}

// TestANodeThatJumpedOverALoweringHoldsTheOldBound: a live node fed state_seq 4 and then 8,
// the lowering at 5 never fed (a snapshot installed by the leader), takes the history from
// the state it was given. [BUG-0814]
func TestANodeThatJumpedOverALoweringHoldsTheOldBound(t *testing.T) {
	raised := u0813WithStepDown(u33State(1, 3, u33Active("A", "B", "C")), 4, u0813Raised)
	jumped := u0814Restored(1, 8)
	node, slot := u0813Owner(t, raised, jumped)
	if _, decided := node.h.RestartHold(slot, u33DB, 3, 1); !decided {
		t.Fatal("RestartHold is undecided at the epoch it was fed")
	}
	if bound := u0813Bound(t, node, slot); bound != u0813RaisedBound {
		t.Fatalf("bound %s after jumping over a lowering, want %s", bound, u0813RaisedBound)
	}
}

// TestAStateFedInsideTheWindowOfALoweringDoesNotRestartIt: the old bound is held for one old
// window, counted from the state that showed the lowering. The states fed inside that window
// change no setting (a member committed down or active again, a bucket created), so none of them
// is another lowering, and a hold opened once the window has ended waits the lowered bound. A
// restarted member is fed such states one after another: its own activation, then whatever the
// cluster commits next, and it held every pair it owns for the old bound again at each of them
// (BUG-1024: the window was measured against a bound the window itself had raised).
func TestAStateFedInsideTheWindowOfALoweringDoesNotRestartIt(t *testing.T) {
	raised := u0813WithStepDown(u33State(1, 3, u33Active("A", "B", "C")), 4, u0813Raised)
	for _, tc := range []struct {
		name string
		// first is what the node is fed before the clock moves: the lowering as a live node
		// watches it (it arrives with epoch 2, so the epoch's own bound is the lowered one), or
		// the one state a restarted node reads its history from.
		first []cluster.ClusterState
		// inside is the state fed half an old bound later, inside the window.
		inside cluster.ClusterState
	}{
		{"a live node, a state at the same epoch", []cluster.ClusterState{raised, u0814Restored(2, 5)}, u0814Restored(2, 6)},
		{"a live node, an epoch move", []cluster.ClusterState{raised, u0814Restored(2, 5)}, u0814Restored(3, 6)},
		{"a restarted node, a state at the same epoch", []cluster.ClusterState{u0814Restored(1, 5)}, u0814Restored(1, 6)},
		{"a restarted node, an epoch move", []cluster.ClusterState{u0814Restored(1, 5)}, u0814Restored(2, 6)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			node, _ := u0813Owner(t, tc.first...)
			node.clock.set(u0813RaisedBound / 2)
			node.h.OnEpoch(tc.inside)
			// One old window after the lowering was fed, every lease accepted under the old bound
			// is over, whatever was fed meanwhile.
			node.clock.set(u0813RaisedBound)
			node.h.mu.Lock()
			bound := node.h.stopBound()
			node.h.mu.Unlock()
			if bound != 2100*time.Millisecond {
				t.Fatalf("stop bound %s one old window (%s) after the lowering was fed, with state_seq %d fed at epoch %d half-way through the window; want the lowered 2.1s: a state that lowers nothing restarted the window",
					bound, u0813RaisedBound, tc.inside.StateSeq, tc.inside.Epoch)
			}
		})
	}
}
