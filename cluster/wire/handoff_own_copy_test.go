package wire

import (
	"context"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// heldMember is a restarted node A of members A, B and C at RF 3 wired as Node.peers wires a
// member: a real Handoff over a real Replicator, whose catch-up source is Node.catchUpSource over
// the node's positionCoalescer. The position queries go to positions (the u33 link unless a test
// replaces it), and a CATCHUP_REQ is served by source, B's replicator. It is past the stop bound.
type heldMember struct {
	*u33Node
	rep    *u32Node
	source *u32Node
	owned  []uint16
}

// newHeldMember builds the member; wrap, when set, replaces the link the position queries and
// batches go through.
func newHeldMember(t *testing.T, wrap func(*u33Link) heldMemberLink) *heldMember {
	t.Helper()
	return newHeldMemberReady(t, wrap, nil)
}

// newHeldMemberReady is newHeldMember with the Handoff's own-copy Ready taken from ready, which
// is given the member (its replicator's ready flag stays the catch-up's); nil keeps that flag as
// the Handoff's Ready too, as every test did before BUG-1060.
func newHeldMemberReady(t *testing.T, wrap func(*u33Link) heldMemberLink, ready func(*heldMember) func(uint16, uint64) bool) *heldMember {
	t.Helper()
	state := u33State(int64(u32Epoch), 3, u33Active("A", "B", "C"), int64(u32DB))
	table := cluster.BuildTable(state)
	member := &heldMember{u33Node: newU33Node("A"), source: newU32Node(t, "B", nil)}
	for slot := range uint16(barrierSlots) {
		if owner, ok := table.Owner(slot, 3); ok && owner.ID == "A" {
			member.owned = append(member.owned, slot)
		}
	}
	var positions heldMemberLink = member.link
	if wrap != nil {
		positions = wrap(member.link)
	}
	ctx, cancel := context.WithCancel(context.Background())
	node := &Node{cfg: NodeConfig{NodeID: "A"}, topology: NewClusterTopology("A", c5Source{state: state}), pairs: member.pairs,
		cl: &clusterParts{ctx: ctx}}
	node.cl.positions = newPositionCoalescer(ctx, linkCallTimeout, positions)
	t.Cleanup(func() {
		cancel()
		node.cl.positions.wait()
	})
	member.rep = newU32Node(t, "A", func(cfg *ReplicatorConfig) {
		cfg.Pairs = member.pairs
		cfg.Advancer = NewLocalAdvancer(member.pairs, cfg.KV)
		cfg.Owner = func(uint16, uint64) (string, bool) { return "A", true }
		heldMemberSource(cfg, node)
	})
	member.rep.pairs = member.pairs
	member.rep.link.source = member.source.rep
	handoffReady := func(uint16, uint64) bool { return member.rep.ready.Load() }
	if ready != nil {
		handoffReady = ready(member)
	}
	member.h = NewHandoff(HandoffConfig{
		Self: "A", Pairs: member.pairs, Link: positions, CatchUp: member.rep.rep, Drain: member.drain, Clock: member.clock, Retry: u33Retry,
		Ready: handoffReady,
	})
	node.handoff = member.h
	member.h.OnEpoch(state)
	member.clock.set(u33Bound)
	return member
}

// heldMemberLink is what a heldMember asks positions through: the Handoff's link and the
// coalescer's.
type heldMemberLink interface {
	HandoffLink
	positionBatcher
}

// heldMemberSource wires the replicator's catch-up source to the node's, as Node.peers does.
func heldMemberSource(cfg *ReplicatorConfig, node *Node) {
	cfg.CatchUpSource = node.catchUpSource
}

// restartHold opens the restart hold on each slot.
func (m *heldMember) restartHold(t *testing.T, slots ...uint16) {
	t.Helper()
	for _, slot := range slots {
		if held, decided := m.h.RestartHold(slot, u32DB, 3, u32Epoch); !held || !decided {
			t.Fatalf("RestartHold(slot %d) = held %v decided %v, want both", slot, held, decided)
		}
	}
}

func (m *heldMember) held(slot uint16) bool {
	return m.pairs.Snapshot(slot, u32DB).Flags&flagAwaiting != 0
}

func (m *heldMember) catchUpRequests() int {
	m.rep.link.mu.Lock()
	defer m.rep.link.mu.Unlock()
	return len(m.rep.link.requests)
}

// TestAHeldPairWhoseOwnCopyIsNotReadySaysSoAndOpensOnTheTickAfterItsSeed is what BUG-1048 has
// pinned so far. A member restarts while one pair it owns is not ready (seeding), at 0:0, and the
// other copies hold three records. The pair stays held and is not marked current while the copy
// takes no record, the hold's log line names this node's own copy instead of the catch-up, and
// once the copy is ready the pair opens on the next Tick: one handoff_retry_ms.
//
// The catch-up still fetches the records on every Tick and applies none. Leaving that fetch out
// was tried and taken back: under load it left about 280 pairs of a restarted member held for
// minutes where the fetching build released them (seed 68138101), so what the fetch's answer does
// for a pair that is not ready is not understood yet, and the bug stays open.
func TestAHeldPairWhoseOwnCopyIsNotReadySaysSoAndOpensOnTheTickAfterItsSeed(t *testing.T) {
	member := newHeldMember(t, nil)
	slot := member.owned[0]
	tail := u32Pos(u32Epoch, 3)
	for seq := uint64(1); seq <= tail.Seq; seq++ {
		member.source.ownAppend(slot, u32Pos(u32Epoch, seq), cluster.Position{})
	}
	member.link.replies["B"] = PositionReply{State: PositionStateReady, AppliedPos: tail}
	member.link.replies["C"] = PositionReply{State: PositionStateReady, AppliedPos: tail}
	member.rep.ready.Store(false)
	member.restartHold(t, slot)

	const ticksWhileSeeding = 5
	for tick := range ticksWhileSeeding {
		if err := member.h.Tick(context.Background()); err != nil {
			t.Fatalf("Tick %d while the pair's own copy is not ready: %v, want no failure: the pair waits for its seed", tick+1, err)
		}
	}
	if !member.held(slot) {
		t.Fatal("the pair opened while this node's own copy of it was not ready")
	}
	if member.rep.rep.IsCurrent(slot, u32DB) {
		t.Fatal("a pair whose own copy takes no record was marked current")
	}
	member.h.mu.Lock()
	reason := heldReason(member.h.pairs[pairKey{slot, u32DB}])
	member.h.mu.Unlock()
	if !strings.Contains(reason, "own copy") {
		t.Fatalf("the hold's log line says the pair waits for %q, want it to name this node's own copy, which is not ready", reason)
	}

	// The seed ends: the copy is ready, and the catch-up fetches what the copies hold.
	member.rep.ready.Store(true)
	if err := member.h.Tick(context.Background()); err != nil {
		t.Fatalf("the Tick after the copy became ready: %v", err)
	}
	if member.held(slot) {
		t.Fatalf("the pair is still held one Tick after its own copy became ready (applied %s, target %s)", member.pairs.Snapshot(slot, u32DB).AppliedPos, tail)
	}
	if applied := member.pairs.Snapshot(slot, u32DB).AppliedPos; applied != tail {
		t.Fatalf("the pair opened at %s, want %s, what its copies hold", applied, tail)
	}
}

// TestAHeldPairWhoseOwnCopyIsNotReadyOpensWhenNoCopyIsAhead keeps a rule any change for BUG-1048
// must keep. A restarted member holds thousands of pairs whose records are not ready, and no copy
// is ahead of most of them: those have nothing to wait for and open on the Tick that proves it.
// [BREAK: in Replicator.runCatchUp, refuse a pair that is not ready before the source is chosen]
func TestAHeldPairWhoseOwnCopyIsNotReadyOpensWhenNoCopyIsAhead(t *testing.T) {
	member := newHeldMember(t, nil)
	slot := member.owned[0]
	member.link.replies["B"] = PositionReply{State: PositionStateReady}
	member.link.replies["C"] = PositionReply{State: PositionStateReady}
	member.rep.ready.Store(false)
	member.restartHold(t, slot)

	if err := member.h.Tick(context.Background()); err != nil {
		t.Fatalf("Tick: %v", err)
	}
	if member.held(slot) {
		t.Fatal("a pair no copy is ahead of stayed held because this node's own record of it is not ready: it has nothing to wait for")
	}
	if asked := member.catchUpRequests(); asked != 0 {
		t.Fatalf("%d CATCHUP_REQ were sent although no copy is ahead of this node", asked)
	}
}
