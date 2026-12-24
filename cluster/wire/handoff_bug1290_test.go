package wire

import (
	"context"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// TestAStoredWaitIsNotJudgedOnAStateBehindTheCluster: a restarted node has loaded its own log, which
// ends before what the cluster committed while it was stopped. In that state P is still down by the
// commit the stored wait is for; in the cluster P came back, ordered writes alone and went down again.
// The stored wait must neither run out on the old state nor go on into the later outage (BUG-1290).
// [BREAK: Handoff.judgeWaitsLocked does not wait for waitsGrantorSeq]
func TestAStoredWaitIsNotJudgedOnAStateBehindTheCluster(t *testing.T) {
	const deadMs = 600_000
	const dead = deadMs * time.Millisecond
	state := func(epoch int64, own, other cluster.MemberState, ownLive, since int64) cluster.ClusterState {
		committed := coveredState(epoch, coveredMember("V", own, 1, ownLive, 0), coveredMember("P", other, 1, 1, since))
		committed.Settings.DeadMs = deadMs
		return committed
	}
	old := state(5, cluster.MemberActive, cluster.MemberDown, 1, 5)
	behind := []cluster.ClusterState{
		state(6, cluster.MemberDown, cluster.MemberDown, 1, 5),
		state(7, cluster.MemberDown, cluster.MemberActive, 1, 0),
		state(8, cluster.MemberActive, cluster.MemberActive, 8, 0),
		state(9, cluster.MemberActive, cluster.MemberDown, 8, 9),
	}
	same := state(6, cluster.MemberActive, cluster.MemberDown, 1, 5)
	running := HoldWait{Member: "P", Incarnation: 1, DownSinceEpoch: 5, WaitedMs: 240_000}
	ranOut := HoldWait{Member: "P", Incarnation: 1, DownSinceEpoch: 5, WaitedMs: deadMs, Exhausted: true}
	tick := func(t *testing.T, h *Handoff) {
		t.Helper()
		// The pairs' own steps may fail here, their peers answer nothing; only the wait is judged.
		if err := h.Tick(context.Background()); err != nil {
			t.Logf("Tick: %v", err)
		}
	}
	wait := func(h *Handoff) (gaveUp bool, left time.Duration) {
		h.mu.Lock()
		defer h.mu.Unlock()
		clock := h.waitClocks["P"]
		return clock != nil && clock.exhausted, h.waitLeftLocked("P", h.cfg.Clock.BootNow())
	}

	for _, tc := range []struct {
		name string
		wait HoldWait
		// after are the states applied once a leader answers.
		after  []cluster.ClusterState
		gaveUp bool
		left   time.Duration
	}{
		{"it was running, a later outage", running, behind, false, dead},
		{"it was running, a later outage in one jump", running, behind[3:], false, dead},
		{"it ran out, a later outage", ranOut, behind, false, dead},
		{"it was running, the same outage", running, []cluster.ClusterState{same}, false, 5 * time.Minute},
		{"it ran out, the same outage", ranOut, []cluster.ClusterState{same}, true, 0},
		{"it ran out, nothing was committed meanwhile", ranOut, nil, true, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := NewHandoff(HandoffConfig{
				Self: "V", Pairs: &cluster.PairSet{}, Link: newU33Link(), CatchUp: &u33Catch{}, Drain: &u33Drain{}, Restarted: true,
				Clock: &u33Clock{}, Retry: u33Retry, ClusterVersion: func() uint8 { return cluster.FeatureHoldFacts.Level },
			})
			store := &fakeHoldFactsStore{facts: HoldFacts{CoveredEpoch: 1, Waits: []HoldWait{tc.wait}}}
			if err := h.attachHoldFactsStore(store); err != nil {
				t.Fatalf("attaching the store: %v", err)
			}
			h.MarkWaitsLoaded(old.StateSeq)
			h.OnEpoch(old)
			tick(t, h)
			if gaveUp, _ := wait(h); gaveUp {
				t.Error("P was given up on this node's own old state, before any leader said what is committed")
			}

			latest := old
			if len(tc.after) > 0 {
				latest = tc.after[len(tc.after)-1]
			}
			h.NoteGrantorApplied(latest.StateSeq, 0)
			for _, next := range tc.after {
				tick(t, h)
				if gaveUp, _ := wait(h); gaveUp {
					t.Errorf("P was given up on a state before state_seq %d, which the leader had applied", latest.StateSeq)
				}
				h.OnEpoch(next)
			}
			tick(t, h)
			gaveUp, left := wait(h)
			if gaveUp != tc.gaveUp {
				t.Errorf("P given up once this node caught up: %v, want %v", gaveUp, tc.gaveUp)
			}
			if !gaveUp && left != tc.left {
				t.Errorf("the wait for P has %s left once this node caught up, want %s", left, tc.left)
			}
		})
	}
}
