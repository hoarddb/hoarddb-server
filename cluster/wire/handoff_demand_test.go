package wire

import (
	"bytes"
	"context"
	"log/slog"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// TestARestartHeldPairARefusalNamedIsAdvancedBeforeThePairsNobodyAsked is BUG-0973. A list, a
// count or an aggregate acquires every slot the node owns, so one touch after a restart opens a
// restart hold on thousands of pairs, and a Tick advances only handoffAdvancePerTick of them, in
// (database, slot) order. The pair a client was just refused on sat in that queue wherever its
// number put it, so the refusal lasted for as many Ticks as there were pairs ahead of it (about
// 24 s at twelve databases, minutes at twenty-five). A refusal names the pair through
// Handoff.HoldCause; the next Tick has to advance that pair first.
func TestARestartHeldPairARefusalNamedIsAdvancedBeforeThePairsNobodyAsked(t *testing.T) {
	members := []cluster.Member{u33Member("A", cluster.MemberActive), u33Member("B", cluster.MemberActive), u33Member("C", cluster.MemberActive)}
	table := cluster.BuildTable(u33State(5, 2, members))
	var owned []uint16
	for slot := range uint16(barrierSlots) {
		if owner, ok := table.Owner(slot, 2); ok && owner.ID == "A" {
			owned = append(owned, slot)
		}
	}
	// More held pairs than two Ticks advance, over as many databases as that takes (one database
	// holds fewer pairs than a Tick's cap).
	dbs := make([]int64, 2*handoffAdvancePerTick/len(owned)+1)
	for i := range dbs {
		dbs[i] = int64(i + 1)
	}
	state := u33State(5, 2, members, dbs...)
	if held := len(owned) * len(dbs); held <= 2*handoffAdvancePerTick {
		t.Fatalf("precondition: node A holds %d pairs, want more than two Ticks' worth (%d)", held, 2*handoffAdvancePerTick)
	}
	node := newU33Node("A")
	node.h.OnEpoch(state)
	for _, db := range dbs {
		for _, slot := range owned {
			if held, decided := node.h.RestartHold(slot, uint64(db), 2, 5); !held || !decided {
				t.Fatalf("RestartHold(slot %d of database %d) = held %v decided %v, want both", slot, db, held, decided)
			}
		}
	}
	node.link.replies["B"] = PositionReply{State: PositionStateReady}
	node.link.replies["C"] = PositionReply{State: PositionStateReady}
	node.clock.set(u33Bound)

	asked, askedDB := owned[len(owned)-1], uint64(dbs[len(dbs)-1])
	if cause := node.h.HoldCause(asked, askedDB); cause == "" {
		t.Fatalf("slot %d of database %d is not held before the Tick; the precondition is wrong", asked, askedDB)
	}
	if err := node.h.Tick(context.Background()); err != nil {
		t.Fatalf("Tick: %v", err)
	}
	if flags := node.pairs.Snapshot(asked, askedDB).Flags; flags&flagAwaiting != 0 {
		t.Fatalf("slot %d of database %d, the last of %d held pairs and the one a refusal named, is still held after one Tick (flags %05b), which advances %d pairs in (database, slot) order: a client refused on it waits for every pair ahead of it",
			asked, askedDB, len(owned)*len(dbs), flags, handoffAdvancePerTick)
	}
}

// TestATickAdvancesRestartHeldPairsConcurrentlyWhilePeersAnswerSlowly is BUG-0973's other half. A
// listing (show buckets, which every CLI 'use' runs) needs every slot the node owns, so after a
// restart it waits for all of them, about 2,700 per database, and each advance asks the other
// copies for a position. Tick advanced one pair at a time inside its 250 ms budget, so at a 2 ms
// round trip it opened about 60 pairs a Tick: twelve databases took 24 s and twenty-five took
// minutes. Tick asks for the positions of several pairs at once.
func TestATickAdvancesRestartHeldPairsConcurrentlyWhilePeersAnswerSlowly(t *testing.T) {
	members := []cluster.Member{u33Member("A", cluster.MemberActive), u33Member("B", cluster.MemberActive), u33Member("C", cluster.MemberActive)}
	state := u33State(5, 2, members)
	table := cluster.BuildTable(state)
	var owned []uint16
	for slot := range uint16(barrierSlots) {
		if owner, ok := table.Owner(slot, 2); ok && owner.ID == "A" {
			owned = append(owned, slot)
		}
	}
	node := newU33Node("A")
	node.h.OnEpoch(state)
	for _, slot := range owned {
		if held, decided := node.h.RestartHold(slot, u33DB, 2, 5); !held || !decided {
			t.Fatalf("RestartHold(slot %d) = held %v decided %v, want both", slot, held, decided)
		}
	}
	node.link.replies["B"] = PositionReply{State: PositionStateReady}
	node.link.replies["C"] = PositionReply{State: PositionStateReady}
	node.link.delay = 2 * time.Millisecond
	node.clock.set(u33Bound)

	if err := node.h.Tick(context.Background()); err != nil {
		t.Fatalf("Tick: %v", err)
	}
	opened := 0
	for _, slot := range owned {
		if u33Flags(node.pairs, slot)&flagAwaiting == 0 {
			opened++
		}
	}
	const wantAtLeast = 500
	if opened < wantAtLeast {
		t.Fatalf("one Tick opened %d of %d restart-held pairs at a 2 ms position round trip, want at least %d: pairs are advanced one after another inside the Tick's %s budget",
			opened, len(owned), wantAtLeast, handoffAdvanceBudget)
	}
}

// TestARefusalOnAHeldPairLeavesALogLineNamingTheUnmetCondition: before BUG-0973 and BUG-0974 the
// refusal reached only the client, so a hold that stayed could not be told from a slow one. The
// line names the pair and what it waits for, once per heldNoteEvery however many refusals follow.
func TestARefusalOnAHeldPairLeavesALogLineNamingTheUnmetCondition(t *testing.T) {
	var logged bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logged, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })

	node, slot := bug0926Restarted(t, cluster.MemberActive)
	node.clock.set(0) // inside the stop bound: the proof is what is missing
	for range 5 {
		if cause := node.h.HoldCause(slot, u33DB); cause == "" {
			t.Fatal("the restart-held pair reports no hold cause")
		}
	}
	out := logged.String()
	if !strings.Contains(out, "refused on a held pair") || !strings.Contains(out, "previous owner is not yet proved stopped") ||
		!strings.Contains(out, "slot="+strconv.Itoa(int(slot))) {
		t.Fatalf("the refusal left no line naming the pair and the unmet condition; log:\n%s", out)
	}
	if lines := strings.Count(out, "refused on a held pair"); lines != 1 {
		t.Fatalf("five refusals wrote %d lines, want one", lines)
	}
	// A held pair after a restart or during a handoff is expected and clears by itself: it is not
	// a warning an operator has to act on.
	if !strings.Contains(out, "level=INFO") {
		t.Fatalf("the line about an expected hold is not at INFO; log:\n%s", out)
	}
}

// TestAPairNotMarkedReplayedWithNoBarrierLogsItsFlags: the BUG-0974 state, a refusal on a pair no
// barrier holds, names the pair and its flags once per heldNoteEvery.
func TestAPairNotMarkedReplayedWithNoBarrierLogsItsFlags(t *testing.T) {
	var logged bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logged, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })
	notReplayedNoted.Store(0)

	for range 4 {
		noteNotReplayed(7, 3, cluster.Pair{Flags: flagStopProved})
	}
	out := logged.String()
	if !strings.Contains(out, "slot=7") || !strings.Contains(out, "db=3") || !strings.Contains(out, "flags=16") {
		t.Fatalf("the line does not name the pair and its flags; log:\n%s", out)
	}
	if lines := strings.Count(out, "not marked replayed"); lines != 1 {
		t.Fatalf("four refusals wrote %d lines, want one", lines)
	}
}

// hangLink is a u33Link whose position queries for the hung slots never answer: the peer took the
// connection and is silent, so the query waits until its context ends. Unlike u33Link it honours
// the context, and a query asked on an ended context fails at once, as a real link's does.
type hangLink struct {
	*u33Link
	hung map[uint16]bool
	// hungPeer, when set, is a peer that takes every query and batch and answers none.
	hungPeer string
}

func (l *hangLink) QueryPosition(ctx context.Context, peer string, query PositionQuery) (PositionReply, error) {
	if err := ctx.Err(); err != nil {
		return PositionReply{}, err
	}
	if l.hung[query.Slot] || peer == l.hungPeer {
		<-ctx.Done()
		return PositionReply{}, ctx.Err()
	}
	return l.u33Link.QueryPosition(ctx, peer, query)
}

// QueryPositions answers a batch through this link's own single query.
func (l *hangLink) QueryPositions(ctx context.Context, peer string, db uint64, slots []uint16) ([]PositionBatchEntry, error) {
	return batchOneByOne(ctx, l.QueryPosition, peer, db, slots)
}

// hangNode is a restarted node A of members A, B and C at RF 2 behind a hangLink, past the stop
// bound, with B and C ready to answer. It restart-holds the first held slots it owns (all of them
// when held is negative) and returns the node, the link and those slots.
func hangNode(t *testing.T, held int) (*u33Node, *hangLink, []uint16) {
	t.Helper()
	members := []cluster.Member{u33Member("A", cluster.MemberActive), u33Member("B", cluster.MemberActive), u33Member("C", cluster.MemberActive)}
	table := cluster.BuildTable(u33State(5, 2, members))
	var owned []uint16
	for slot := range uint16(barrierSlots) {
		if owner, ok := table.Owner(slot, 2); ok && owner.ID == "A" && (held < 0 || len(owned) < held) {
			owned = append(owned, slot)
		}
	}
	node, link := hangNodeOf(t, owned)
	return node, link, owned
}

// hangNodeOf is hangNode restart-holding exactly the given slots, all owned by A.
func hangNodeOf(t *testing.T, slots []uint16) (*u33Node, *hangLink) {
	t.Helper()
	members := []cluster.Member{u33Member("A", cluster.MemberActive), u33Member("B", cluster.MemberActive), u33Member("C", cluster.MemberActive)}
	link := &hangLink{u33Link: newU33Link(), hung: map[uint16]bool{}}
	node := &u33Node{id: "A", pairs: &cluster.PairSet{}, link: link.u33Link, catch: &u33Catch{}, drain: &u33Drain{}, clock: &u33Clock{}}
	node.h = NewHandoff(HandoffConfig{
		Self: "A", Pairs: node.pairs, Link: link, CatchUp: node.catch, Drain: node.drain, Clock: node.clock, Retry: u33Retry,
	})
	node.h.OnEpoch(u33State(5, 2, members))
	for _, slot := range slots {
		if held, decided := node.h.RestartHold(slot, u33DB, 2, 5); !held || !decided {
			t.Fatalf("RestartHold(slot %d) = held %v decided %v, want both", slot, held, decided)
		}
	}
	link.replies["B"] = PositionReply{State: PositionStateReady}
	link.replies["C"] = PositionReply{State: PositionStateReady}
	node.clock.set(u33Bound)
	return node, link
}

// splitByCopy splits node A's held slots (hangNode's members at RF 2) into those whose other copy is
// B and those whose other copy is C. A hung peer hangs a whole batch, so the tests below hang B and
// ask about pairs that need only C (BUG-0973: a batch cannot hang one slot and answer the next).
func splitByCopy(owned []uint16) (viaB, viaC []uint16) {
	table := cluster.BuildTable(u33State(5, 2, []cluster.Member{u33Member("A", cluster.MemberActive), u33Member("B", cluster.MemberActive), u33Member("C", cluster.MemberActive)}))
	for _, slot := range owned {
		if table.Copies(slot, 2)[1].ID == "B" {
			viaB = append(viaB, slot)
		} else {
			viaC = append(viaC, slot)
		}
	}
	return viaB, viaC
}

// TestDemandedPairsWithAHungPeerDoNotStarveTheOtherDemandedPairs is the review finding F1 on
// BUG-0973's fix: demanded pairs went first in every Tick with no rotation of their own, so as many
// demanded pairs as there are workers, each waiting on a peer that took the query and never
// answered, held every worker for the whole budget on every Tick, and a pair demanded after them
// was handed an ended context and never opened.
func TestDemandedPairsWithAHungPeerDoNotStarveTheOtherDemandedPairs(t *testing.T) {
	node, link, owned := hangNode(t, -1)
	viaB, viaC := splitByCopy(owned)
	hang := viaB[:handoffAdvanceWorkers]
	link.hungPeer = "B"
	asked := viaC[len(viaC)-1]
	const ticks = 4
	for range ticks {
		for _, slot := range hang {
			node.h.Demand(slot, u33DB)
		}
		node.h.Demand(asked, u33DB)
		_ = node.h.Tick(context.Background()) // the hung pairs fail every Tick; only asked matters
	}
	if flags := u33Flags(node.pairs, asked); flags&flagAwaiting != 0 {
		t.Fatalf("slot %d, demanded on each of %d Ticks with peers that answer it, is still held (flags %05b): the %d demanded pairs whose peer never answers took every worker for the whole budget",
			asked, ticks, flags, len(hang))
	}
}

// TestADemandedPairInsideTheStopBoundStaysHeld: a demand orders the advance and nothing else. A
// pair demanded and Ticked before its former copies are proved stopped stays held, whatever a
// client asks for.
func TestADemandedPairInsideTheStopBoundStaysHeld(t *testing.T) {
	node, slot := bug0926Restarted(t, cluster.MemberActive)
	node.link.replies["B"] = PositionReply{State: PositionStateReady}
	node.link.replies["C"] = PositionReply{State: PositionStateReady}
	node.clock.set(u33Bound - 1) // inside the stop bound
	for range 3 {
		node.h.Demand(slot, u33DB)
		if err := node.h.Tick(context.Background()); err != nil {
			t.Fatalf("Tick: %v", err)
		}
	}
	if flags := u33Flags(node.pairs, slot); flags&flagAwaiting == 0 {
		t.Fatalf("the demanded pair opened inside the stop bound (flags %05b): a demand skipped the proof that the former copies stopped", flags)
	}
}

// TestHungDemandedPairsLeaveWorkersForThePairsNobodyAsked is the review finding A2: demanded pairs
// hold at most handoffDemandWorkers workers at once. Without that cap, as many demanded pairs as
// there are workers, each waiting on a copy that never answers and demanded again every Tick, took
// every worker on every Tick and a held pair nobody asked about never opened.
func TestHungDemandedPairsLeaveWorkersForThePairsNobodyAsked(t *testing.T) {
	_, _, all := hangNode(t, -1)
	viaB, viaC := splitByCopy(all)
	hang, quiet := viaB[:handoffAdvanceWorkers], viaC[0]
	node, link := hangNodeOf(t, append(slices.Clone(hang), quiet))
	link.hungPeer = "B"
	const ticks = 3
	for range ticks {
		for _, slot := range hang {
			node.h.Demand(slot, u33DB)
		}
		_ = node.h.Tick(context.Background()) // the hung pairs fail every Tick; only quiet matters
	}
	if flags := u33Flags(node.pairs, quiet); flags&flagAwaiting != 0 {
		t.Fatalf("slot %d, held with copies that answer and asked about by nobody, is still held after %d Ticks (flags %05b): the %d demanded pairs whose copy never answers took every worker",
			quiet, ticks, flags, len(hang))
	}
}
