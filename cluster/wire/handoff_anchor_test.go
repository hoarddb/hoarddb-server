package wire

import (
	"testing"
	"time"
)

// The grantor anchor. A node's lowered window for the
// lowering at state_seq s ends at max(feed, anchor) + B_old, where the anchor is the earliest moment
// the node knows every leader still granting enforces G2 for s: (a) the receipt of a grant whose
// reply envelope state_seq is at least s, or (b) as a leader, its own applied seq once its term's
// barrier applied. Until the anchor is known the window has no end, and a barrier opened meanwhile is
// pending until the handoff feeds it machine.BoundSettled.

const (
	anchorFeed         = time.Second // when the lowering at state_seq 5 is fed
	anchorLoweredBound = 2100 * time.Millisecond
)

// anchorStopBound is the handoff's stop bound at boot clock at.
func anchorStopBound(node *u33Node, at time.Duration) time.Duration {
	node.clock.set(at)
	node.h.mu.Lock()
	defer node.h.mu.Unlock()
	return node.h.stopBound()
}

// anchorLowered is node B fed the raised state at boot, then the lowering of step_down_ms to 1500
// (state_seq 5, with the raised bound as its history) at anchorFeed, as a live node watches it. The
// lowering arrives with epoch 2, so the epoch's own bound is the lowered one and only the lowered
// window keeps the old bound (a lowering inside one epoch keeps the epoch's bound, BUG-0813).
func anchorLowered(t *testing.T) (*u33Node, uint16) {
	t.Helper()
	raised := u0813WithStepDown(u33State(1, 3, u33Active("A", "B", "C")), 4, u0813Raised)
	node, slot := u0813Owner(t, raised)
	node.clock.set(anchorFeed)
	node.h.OnEpoch(u0814Restored(2, 5))
	return node, slot
}

// TestALoweredWindowWaitsForTheGrantorsApply: fed the lowering at t0 and no grant with seq >= s until
// t0 + 3 s, the stop bound stays B_old until t0 + 3 s + B_old, however long that is past t0 + B_old.
// A barrier opened at t0 + B_old + 100 ms opens pending and is settled to t0 + 3 s + B_old.
func TestALoweredWindowWaitsForTheGrantorsApply(t *testing.T) {
	node, slot := anchorLowered(t)
	anchorAt := anchorFeed + 3*time.Second
	node.h.NoteGrantorApplied(4, anchorFeed+time.Second) // a grantor that had not applied s: no anchor
	openAt := anchorFeed + u0813RaisedBound + 100*time.Millisecond
	if bound := anchorStopBound(node, openAt); bound != u0813RaisedBound {
		t.Fatalf("stop bound %v at t0 + B_old + 100 ms with no grantor known to have applied s, want B_old %v", bound, u0813RaisedBound)
	}
	if _, decided := node.h.RestartHold(slot, u33DB, 3, 2); !decided {
		t.Fatal("RestartHold is undecided at the epoch it was fed")
	}
	node.h.mu.Lock()
	pending := node.h.pairs[pairKey{slot, u33DB}].barrier.BoundPending
	node.h.mu.Unlock()
	if !pending {
		t.Fatal("a barrier opened while the window had no end is not pending")
	}

	node.h.NoteGrantorApplied(5, anchorAt)
	end := anchorAt + u0813RaisedBound
	node.h.mu.Lock()
	barrier := node.h.pairs[pairKey{slot, u33DB}].barrier
	node.h.mu.Unlock()
	if barrier.BoundPending || barrier.SettledAt != end {
		t.Fatalf("after the anchor at t0 + 3 s: pending %v, settled at %v; want settled at t0 + 3 s + B_old = %v", barrier.BoundPending, barrier.SettledAt, end)
	}
	if bound := anchorStopBound(node, end-time.Millisecond); bound != u0813RaisedBound {
		t.Fatalf("stop bound %v 1 ms before the window's end, want B_old %v", bound, u0813RaisedBound)
	}
	if bound := anchorStopBound(node, end); bound != anchorLoweredBound {
		t.Fatalf("stop bound %v at the window's end, want the lowered %v", bound, anchorLoweredBound)
	}
}

// TestALateLeadersGrantDoesNotEndALoweredWindow: a leader whose state is below the lowering keeps
// granting after the feed (its grants' reply state_seq stays below s). None of those grants is an
// anchor: the window stays open, at B_old, however long they keep arriving, and ends B_old after the
// first grant at or above s. This guard is a second one behind the grant gate (a leader that has not
// applied what the cluster committed grants nothing), kept for a grantor behind for a reason the gate
// does not see.
// [BREAK: set loweredPending to false in holdLowered]
func TestALateLeadersGrantDoesNotEndALoweredWindow(t *testing.T) {
	node, _ := anchorLowered(t)
	for at := anchorFeed + 100*time.Millisecond; at < anchorFeed+4*u0813RaisedBound; at += 100 * time.Millisecond {
		node.h.NoteGrantorApplied(4, at)
	}
	late := anchorFeed + 4*u0813RaisedBound
	if bound := anchorStopBound(node, late); bound != u0813RaisedBound {
		t.Fatalf("stop bound %v after grants below the lowering kept arriving for 4 x B_old, want B_old %v", bound, u0813RaisedBound)
	}
	node.h.NoteGrantorApplied(5, late)
	if bound := anchorStopBound(node, late+u0813RaisedBound-time.Millisecond); bound != u0813RaisedBound {
		t.Fatalf("stop bound %v 1 ms before B_old after the first grant at the lowering, want B_old %v", bound, u0813RaisedBound)
	}
	if bound := anchorStopBound(node, late+u0813RaisedBound); bound != anchorLoweredBound {
		t.Fatalf("stop bound %v B_old after the first grant at the lowering, want the lowered %v", bound, anchorLoweredBound)
	}
}

// anchorSeat is a Raft seat for the leader anchor: leading, with its barrier applied or not.
type anchorSeat struct {
	leader, applied bool
	seq             int64
}

func (s anchorSeat) IsLeader() bool           { return s.leader }
func (s anchorSeat) LeaderStateApplied() bool { return s.applied }
func (s anchorSeat) StateSeq() int64          { return s.seq }

// anchorClock is a boot clock stopped at one reading.
type anchorClock time.Duration

func (c anchorClock) BootNow() time.Duration { return time.Duration(c) }

// applyingSeat is a leader with its barrier applied that applies the lowering at seq while
// noteLeaderAnchor reads it: the clock moves to appliedAt when StateSeq is read.
type applyingSeat struct {
	clock     *u33Clock
	seq       int64
	appliedAt time.Duration
}

func (s applyingSeat) IsLeader() bool           { return true }
func (s applyingSeat) LeaderStateApplied() bool { return true }
func (s applyingSeat) StateSeq() int64 {
	s.clock.set(s.appliedAt)
	return s.seq
}

// TestALeaderAnchorIsDatedAfterItsSeqRead: anchor (b) must be dated no earlier than the apply it
// vouches for. A leader that applies the lowering between the anchor's clock read and its StateSeq
// read would otherwise date the anchor before the apply, and the window would end early by that
// gap. Here the clock reads t0 + 1 s until StateSeq is read, then t0 + 2 s: the window must end at
// t0 + 2 s + B_old. [BREAK: read the clock before StateSeq in noteLeaderAnchor]
func TestALeaderAnchorIsDatedAfterItsSeqRead(t *testing.T) {
	node, _ := anchorLowered(t)
	before, appliedAt := anchorFeed+time.Second, anchorFeed+2*time.Second
	node.clock.set(before)
	noteLeaderAnchor(applyingSeat{clock: node.clock, seq: 5, appliedAt: appliedAt}, node.h, node.clock)
	node.h.mu.Lock()
	anchoredAt := node.h.anchorAt
	node.h.mu.Unlock()
	if anchoredAt != appliedAt {
		t.Fatalf("anchor dated %v, want %v: the clock was read before the applied seq", anchoredAt, appliedAt)
	}
	if bound := anchorStopBound(node, appliedAt+u0813RaisedBound-time.Millisecond); bound != u0813RaisedBound {
		t.Fatalf("stop bound %v 1 ms before B_old after the apply, want B_old %v", bound, u0813RaisedBound)
	}
}

// TestALeaderAnchorWaitsForItsOwnTermBarrier: a node fed s as a follower, whose every grant carried
// state_seq below s, is elected later with its barrier not applied. Its window stays open until the
// barrier applies, then ends B_old after that, not B_old after its own earlier apply of s. The
// supervisor's anchor is noteLeaderAnchor.
func TestALeaderAnchorWaitsForItsOwnTermBarrier(t *testing.T) {
	node, _ := anchorLowered(t)
	node.h.NoteGrantorApplied(4, anchorFeed+100*time.Millisecond)
	noteLeaderAnchor(anchorSeat{leader: false, applied: true, seq: 5}, node.h, anchorClock(anchorFeed+200*time.Millisecond))
	noteLeaderAnchor(anchorSeat{leader: true, applied: false, seq: 5}, node.h, anchorClock(anchorFeed+time.Second))
	if bound := anchorStopBound(node, anchorFeed+10*u0813RaisedBound); bound != u0813RaisedBound {
		t.Fatalf("stop bound %v long after the lowering, with this leader's barrier not applied, want B_old %v", bound, u0813RaisedBound)
	}
	barrierAt := anchorFeed + 2*time.Second
	noteLeaderAnchor(anchorSeat{leader: true, applied: true, seq: 6}, node.h, anchorClock(barrierAt))
	if bound := anchorStopBound(node, barrierAt+u0813RaisedBound-time.Millisecond); bound != u0813RaisedBound {
		t.Fatalf("stop bound %v 1 ms before B_old after the barrier applied, want B_old %v", bound, u0813RaisedBound)
	}
	if bound := anchorStopBound(node, barrierAt+u0813RaisedBound); bound != anchorLoweredBound {
		t.Fatalf("stop bound %v B_old after the barrier applied, want the lowered %v", bound, anchorLoweredBound)
	}
}

// TestNoLoweringNoHoldMargin is BUG-1022's named guard: with no lowering in the state, a barrier
// opens with the bound in force and no pending state, and a grant's anchor changes nothing.
// [GUARD: an anchor that held every barrier until a grant arrived would turn this red]
func TestNoLoweringNoHoldMargin(t *testing.T) {
	node, slot := u0813Owner(t, u33State(1, 3, u33Active("A", "B", "C")))
	node.clock.set(anchorFeed)
	if _, decided := node.h.RestartHold(slot, u33DB, 3, 1); !decided {
		t.Fatal("RestartHold is undecided at the epoch it was fed")
	}
	node.h.NoteGrantorApplied(1, anchorFeed+time.Second)
	node.h.mu.Lock()
	barrier := node.h.pairs[pairKey{slot, u33DB}].barrier
	node.h.mu.Unlock()
	if barrier.Bound != anchorLoweredBound || barrier.BoundPending || barrier.SettledAt != 0 {
		t.Fatalf("barrier with no lowering: bound %v, pending %v, settled at %v; want %v, false, 0", barrier.Bound, barrier.BoundPending, barrier.SettledAt, anchorLoweredBound)
	}
}
