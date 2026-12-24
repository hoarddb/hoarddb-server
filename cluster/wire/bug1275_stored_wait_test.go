package wire

import (
	"context"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// TestARestartedOwnerKeepsItsStoredWaitAndOpensAPairItsStandInRetired runs BUG-1275's rule and the
// stored waits in one restarted process, which is what a node does: Handoff.OnEpoch keeps the SEEDED
// rows of the state that began the epoch, and judges the waits of the former process on that same
// state. N waits for P, which is down and never held the pair, and S stood in for N and retired.
// [BREAK: drop seededAtMove or judgeWaitsLocked from Handoff.OnEpoch]
func TestARestartedOwnerKeepsItsStoredWaitAndOpensAPairItsStandInRetired(t *testing.T) {
	state := func(epoch int64, own cluster.MemberState) cluster.ClusterState {
		return owedState(epoch, 1, []cluster.Member{
			owedRow("S", cluster.MemberActive, 1, 1, 0), owedRow("X", cluster.MemberActive, 1, 1, 0),
			owedRow("N", own, 1, epoch, 0), owedRow("P", cluster.MemberDown, 1, 1, 1),
		})
	}
	joining, active, latest := state(1, cluster.MemberJoining), state(2, cluster.MemberActive), state(2, cluster.MemberActive)
	latest.StateSeq = 3
	slot := u33Moved(t, joining, active, 1, "S", "N")[0]
	joining, active = owedSeed(t, joining, slot, "N", "S"), owedSeed(t, active, slot, "N", "S")
	latest = owedSeed(t, latest, slot, "N")

	node := newU33Node("N")
	node.h = NewHandoff(HandoffConfig{
		Self: "N", Pairs: node.pairs, Link: node.link, CatchUp: node.catch, Drain: node.drain, Restarted: true,
		Clock: node.clock, Retry: u33Retry, ClusterVersion: func() uint8 { return cluster.FeatureHoldFacts.Level },
	})
	store := &fakeHoldFactsStore{facts: HoldFacts{Waits: []HoldWait{{Member: "P", Incarnation: 1, DownSinceEpoch: 1, WaitedMs: 240_000}}}}
	if err := node.h.attachHoldFactsStore(store); err != nil {
		t.Fatalf("attaching the store: %v", err)
	}
	u33SetApplied(node.pairs, slot, u33DB, bug1275Own)
	node.link.replies["S"] = PositionReply{State: PositionStateSeeding}

	node.h.NoteGrantorApplied(active.StateSeq, 0)
	node.h.MarkWaitsLoaded(active.StateSeq)
	node.h.OnEpoch(joining)
	node.h.OnEpoch(active)
	if waits := store.facts.Waits; len(waits) != 1 || waits[0].Member != "P" || waits[0].WaitedMs != 300_000 {
		t.Errorf("the record holds the waits %+v once the state is loaded, want P at 300000 ms: 4 minutes and the restart's one", waits)
	}
	if target, err := node.h.Target(context.Background(), slot, u33DB, 1); err == nil {
		t.Fatalf("the pair took target %s before S's RETIRE committed", target)
	}

	node.h.OnEpoch(latest)
	target, err := node.h.Target(context.Background(), slot, u33DB, 1)
	if err != nil || target != bug1275Own {
		t.Fatalf("target %s, error %v after S's RETIRE; want the position of N's own record, %s", target, err, bug1275Own)
	}
	node.h.mu.Lock()
	left := node.h.waitLeftLocked("P", node.clock.BootNow())
	node.h.mu.Unlock()
	if left != 5*time.Minute {
		t.Errorf("the wait for P has %s left after the pair took its target, want 5m0s", left)
	}
}
