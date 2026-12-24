package machine

import "testing"

// The pending bound (the anchor): a barrier opened
// while this node does not yet know when the leases of the old length end is opened with a
// pending bound, which elapse alone never proves. BoundSettled gives it a deadline, which a
// later BoundSettled may lengthen and never shortens. A STOPPED from the peer still proves it.

// pendingPair is node b opened as the new owner at t0 while a lowering's window had no anchor,
// current through its target, so only the stop proof is missing.
func pendingPair(t *testing.T) BarrierPair {
	t.Helper()
	b := idlePair(5)
	b.Apply(EpochCommitted{At: t0, Epoch: 6, SelfID: nodeB, OldRank1ID: nodeA, Rank1ID: nodeB, Moved: true, Bound: stopBound, BoundPending: true})
	if b.Hold != HoldAwaiting || !b.BoundPending {
		t.Fatalf("pair after a pending-bound epoch: %+v, want an awaiting hold with a pending bound", b)
	}
	b.Apply(CatchUpDone{At: t0, AppliedPos: barrierPos(5, 9), Target: barrierPos(5, 9), Current: true})
	return b
}

func TestBoundSettledLengthensAPendingHoldAndNeverShortens(t *testing.T) {
	t.Run("elapse alone proves nothing while pending", func(t *testing.T) {
		b := pendingPair(t)
		if act := b.Apply(RetryTick{At: t0 + 10*stopBound}); act.SendReady || b.StopProved {
			t.Fatalf("ten bounds after Rank1At with the bound pending: %+v proved=%v, want no proof", act, b.StopProved)
		}
	})
	t.Run("settled, the later deadline wins and an earlier one does not shorten it", func(t *testing.T) {
		b := pendingPair(t)
		settled := t0 + 3*stopBound
		b.Apply(BoundSettled{At: settled})
		if b.BoundPending {
			t.Fatalf("after BoundSettled the bound is still pending: %+v", b)
		}
		b.Apply(BoundSettled{At: t0 + stopBound}) // earlier: must not shorten
		if act := b.Apply(RetryTick{At: settled - retryEvery}); act.SendReady || b.StopProved {
			t.Fatalf("a tick before the settled deadline: %+v proved=%v, want no proof", act, b.StopProved)
		}
		if act := b.Apply(RetryTick{At: settled}); !act.SendReady || !b.StopProved {
			t.Fatalf("a tick at the settled deadline: %+v proved=%v, want the proof and READY", act, b.StopProved)
		}
	})
	t.Run("a deadline before Rank1At plus Bound keeps the bound", func(t *testing.T) {
		b := pendingPair(t)
		b.Apply(BoundSettled{At: t0 + stopBound/2})
		if act := b.Apply(RetryTick{At: t0 + stopBound - retryEvery}); act.SendReady || b.StopProved {
			t.Fatalf("a tick before Rank1At+Bound: %+v proved=%v, want no proof", act, b.StopProved)
		}
		if act := b.Apply(RetryTick{At: t0 + stopBound}); !act.SendReady {
			t.Fatalf("a tick at Rank1At+Bound, settled earlier: %+v, want READY", act)
		}
	})
	t.Run("a STOPPED from the peer still proves a pending hold", func(t *testing.T) {
		b := pendingPair(t)
		act := b.Apply(HandoffStoppedArrived{From: nodeA, To: nodeB, ToEpoch: 6, Slots: []uint16{1}, Valid: true})
		if !act.SendReady || !b.StopProved {
			t.Fatalf("STOPPED from the old owner on a pending hold: %+v proved=%v, want the proof and READY", act, b.StopProved)
		}
	})
	t.Run("a restart hold opened pending waits for its settlement", func(t *testing.T) {
		b := BarrierPair{}
		b.Apply(RestartHold{At: t0, Bound: stopBound, Epoch: 6, BoundPending: true})
		b.Apply(CatchUpDone{At: t0, AppliedPos: barrierPos(6, 1), Target: barrierPos(6, 1), Current: true})
		if act := b.Apply(RetryTick{At: t0 + 5*stopBound}); act.SendReady {
			t.Fatalf("a pending restart hold proved by elapse: %+v", act)
		}
		b.Apply(BoundSettled{At: t0 + 6*stopBound})
		if act := b.Apply(RetryTick{At: t0 + 6*stopBound}); !act.SendReady {
			t.Fatalf("a settled restart hold at its deadline: %+v, want READY", act)
		}
	})
}
