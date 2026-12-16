package wire

import (
	"testing"
	"time"
)

// windowStopBound reads the stop bound a barrier opened at the given boot time would wait.
func windowStopBound(node *u33Node, at time.Duration) time.Duration {
	return anchorStopBound(node, at)
}

// windowLoweredNode is node B fed epoch 1 at the raised bound, then step_down_ms lowered to 1500
// inside that epoch (state_seq 5, anchored at once), then a state every second at the lowered
// bound: commits that change no setting. It returns the node with the clock at lastFeed.
func windowLoweredNode(t *testing.T, statesFed int) (*u33Node, int64) {
	t.Helper()
	raised := u0813WithStepDown(u33State(1, 3, u33Active("A", "B", "C")), 4, u0813Raised)
	node, _ := u0813Owner(t, raised)
	seq := int64(5)
	node.h.OnEpoch(u0813WithStepDown(u33State(1, 3, u33Active("A", "B", "C")), seq, 1500))
	node.h.NoteGrantorApplied(seq, 0)
	for i := 1; i <= statesFed; i++ {
		node.clock.set(time.Duration(i) * time.Second)
		seq++
		node.h.OnEpoch(u0813WithStepDown(u33State(1, 3, u33Active("A", "B", "C")), seq, 1500))
	}
	return node, seq
}

// TestALoweredBoundWindowIsNotRestartedByLaterStatesOfTheEpoch: step_down_ms is lowered inside
// an epoch and the cluster keeps committing at the lowered value, one state a second for longer
// than one old window. Each of those states read as a lowering (it was below the epoch's first
// bound) and held the old bound for another window, so the epoch move after them still waited
// the old bound (BUG-1165). Inside the epoch the bound stays the epoch's first one (BUG-0813).
func TestALoweredBoundWindowIsNotRestartedByLaterStatesOfTheEpoch(t *testing.T) {
	statesFed := int(u0813RaisedBound/time.Second) + 1
	node, seq := windowLoweredNode(t, statesFed)
	after := time.Duration(statesFed) * time.Second // past the window that began at the lowering
	if bound := windowStopBound(node, after); bound != u0813RaisedBound {
		t.Fatalf("stop bound %s inside the epoch, want the epoch's first bound %s (BUG-0813)", bound, u0813RaisedBound)
	}
	node.h.OnEpoch(u0814Restored(2, seq+1))
	if bound := windowStopBound(node, after); bound != 2100*time.Millisecond {
		t.Fatalf("stop bound %s after the epoch moved, %s after the lowering; want the lowered 2.1s: later states of the epoch restarted the window", bound, after)
	}
}

// TestALoweredBoundWindowEndsAtItsOwnTimeNotBefore is the safety side of BUG-1165: with the
// restarts gone the window still runs one old bound from the lowering, so an epoch move inside
// it keeps the old bound until that time.
func TestALoweredBoundWindowEndsAtItsOwnTimeNotBefore(t *testing.T) {
	node, seq := windowLoweredNode(t, 3)
	node.h.OnEpoch(u0814Restored(2, seq+1))
	if bound := windowStopBound(node, u0813RaisedBound-time.Millisecond); bound != u0813RaisedBound {
		t.Fatalf("stop bound %s 1 ms before the window of the lowering ends, want %s", bound, u0813RaisedBound)
	}
	if bound := windowStopBound(node, u0813RaisedBound); bound != 2100*time.Millisecond {
		t.Fatalf("stop bound %s when the window of the lowering has ended, want 2.1s", bound)
	}
}

// TestASecondLoweringInsideTheEpochExtendsTheWindow: a genuine second lowering still reads as one
// and holds the bound in force for a window of its own, counted from its feed.
func TestASecondLoweringInsideTheEpochExtendsTheWindow(t *testing.T) {
	node, seq := windowLoweredNode(t, 3) // clock at 3 s, bound 2100 ms since 1500
	seq++
	node.h.OnEpoch(u0813WithStepDown(u33State(1, 3, u33Active("A", "B", "C")), seq, 500))
	node.h.NoteGrantorApplied(seq, 4*time.Second)
	node.h.OnEpoch(u0814Restored(2, seq+1))
	// The first window ends at 12.6 s; the second is counted from the later of its feed (3 s) and
	// its anchor (4 s) and holds the bound in force, the epoch's 12.6 s, so it ends at 16.6 s.
	secondEnd := 4*time.Second + u0813RaisedBound
	if bound := windowStopBound(node, secondEnd-time.Millisecond); bound != u0813RaisedBound {
		t.Fatalf("stop bound %s 1 ms before the second window ends, want %s", bound, u0813RaisedBound)
	}
	if bound := windowStopBound(node, secondEnd); bound != 2100*time.Millisecond {
		t.Fatalf("stop bound %s when both windows have ended, want 2.1s", bound)
	}
}

// TestARaiseInsideTheEpochIsNotALowering: a state whose bound is above the previous state's starts
// no window, even while it is below the epoch's first bound.
func TestARaiseInsideTheEpochIsNotALowering(t *testing.T) {
	node, seq := windowLoweredNode(t, 0)
	// Past the window of the lowering, then raise to 3000 (below the epoch's 12600 bound).
	seq++
	node.clock.set(u0813RaisedBound + time.Second)
	node.h.OnEpoch(u0813WithStepDown(u33State(1, 3, u33Active("A", "B", "C")), seq, 3000))
	node.h.OnEpoch(u0813WithStepDown(u33State(2, 3, u33Active("A", "B", "C")), seq+1, 3000))
	if bound := windowStopBound(node, u0813RaisedBound+time.Second); bound != 3600*time.Millisecond {
		t.Fatalf("stop bound %s after a raise and an epoch move, want 3.6s: the raise read as a lowering", bound)
	}
}
