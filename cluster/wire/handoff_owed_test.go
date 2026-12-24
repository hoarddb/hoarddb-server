package wire

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/store"
)

// Handoff fixtures for the returned-holder cast. They run at FeatureHoldFacts's level, so the
// cast's rules are on; the member rows carry an incarnation and the two committed epochs, and
// the copy set holds SEEDED bits.

func owedNode(self string) *u33Node {
	node := newU33Node(self)
	node.h = NewHandoff(HandoffConfig{
		Self: self, Pairs: node.pairs, Link: node.link, CatchUp: node.catch, Drain: node.drain,
		Clock: node.clock, Retry: u33Retry,
		ClusterVersion: func() uint8 { return cluster.FeatureHoldFacts.Level },
		HoldFacts:      &fakeHoldFactsStore{},
	})
	return node
}

func owedMemberAt(id string, state cluster.MemberState, epoch, incarnation int64) cluster.Member {
	member := cluster.Member{ID: id, State: state, Incarnation: incarnation, LiveSinceEpoch: 1}
	if state == cluster.MemberActive || state == cluster.MemberLeaving {
		member.LiveSinceEpoch = epoch
	}
	if state == cluster.MemberDown {
		member.DownSinceEpoch = epoch
	}
	if state == cluster.MemberJoining {
		member.JoinedEpoch = epoch
	}
	return member
}

// owedRankedSlot returns a slot whose ranking at each state starts with the matching order.
func owedRankedSlot(t *testing.T, states []cluster.ClusterState, orders [][]string) uint16 {
	t.Helper()
	tables := make([]*cluster.SlotTable, len(states))
	for i, state := range states {
		tables[i] = cluster.BuildTable(state)
	}
	for slot := range uint16(barrierSlots) {
		match := true
		for i, table := range tables {
			ranking := table.Ranking(slot)
			if len(ranking) < len(orders[i]) {
				match = false
				break
			}
			for j, id := range orders[i] {
				if ranking[j].ID != id {
					match = false
					break
				}
			}
			if !match {
				break
			}
		}
		if match {
			return slot
		}
	}
	t.Fatalf("no slot ranks the orders %v", orders)
	return 0
}

func owedState(epoch int64, rf int32, members []cluster.Member, seeded ...string) cluster.ClusterState {
	state := u33State(epoch, rf, members, int64(u33DB))
	state.Settings.DeadMs = 600000
	return state
}

func owedSeed(t *testing.T, state cluster.ClusterState, slot uint16, holders ...string) cluster.ClusterState {
	t.Helper()
	state.SeedBitmaps = bug0834Seeded(t, slot, holders...)
	return state
}

func owedFeed(node *u33Node, states ...cluster.ClusterState) {
	for _, state := range states {
		node.h.OnEpoch(state)
	}
}

func owedOrderer(node *u33Node, slot uint16) string {
	node.h.mu.Lock()
	defer node.h.mu.Unlock()
	hp := node.h.pairs[pairKey{slot, u33DB}]
	if hp == nil {
		return ""
	}
	return hp.orderer
}

func owedLists(node *u33Node, slot uint16) (copies, down []string) {
	node.h.mu.Lock()
	defer node.h.mu.Unlock()
	hp := node.h.pairs[pairKey{slot, u33DB}]
	if hp == nil {
		return nil, nil
	}
	return slices.Clone(hp.oldCopies), slices.Clone(hp.oldDown)
}

// TestAReturnedOrdererReleasesADownHolderAtTheCommitThatBringsItBack: probe 4. A, the old owner
// and the hold's orderer, goes down while the hold is open and comes back at epoch 5. It is asked
// at that commit, and its ready answer releases B, the down holder outside the copy set. A member
// that was away when the hold opened (down at epoch
// 1) answers ready and releases nothing.
func TestAReturnedOrdererReleasesADownHolderAtTheCommitThatBringsItBack(t *testing.T) {
	newMembers := func(vState, aState, bState cluster.MemberState) []cluster.Member {
		return []cluster.Member{
			owedMemberAt("V", vState, 1, 1),
			owedMemberAt("A", aState, 1, 1),
			owedMemberAt("B", bState, 1, 1),
			owedMemberAt("X", cluster.MemberActive, 1, 1),
		}
	}
	base1 := owedState(1, 2, newMembers(cluster.MemberJoining, cluster.MemberActive, cluster.MemberActive))
	base2 := owedState(2, 2, newMembers(cluster.MemberActive, cluster.MemberActive, cluster.MemberActive))
	slot := owedRankedSlot(t, []cluster.ClusterState{base1, base2}, [][]string{{"A", "B"}, {"V", "A"}})

	t.Run("the orderer returns", func(t *testing.T) {
		states := []cluster.ClusterState{
			owedState(1, 2, newMembers(cluster.MemberJoining, cluster.MemberActive, cluster.MemberActive)),
			owedState(2, 2, newMembers(cluster.MemberActive, cluster.MemberActive, cluster.MemberActive)),
			owedState(3, 2, newMembers(cluster.MemberActive, cluster.MemberActive, cluster.MemberDown)),
			owedState(4, 2, newMembers(cluster.MemberActive, cluster.MemberDown, cluster.MemberDown)),
			owedState(5, 2, newMembers(cluster.MemberActive, cluster.MemberActive, cluster.MemberDown)),
		}
		for i := range states {
			states[i] = owedSeed(t, states[i], slot, "V", "A", "B")
		}
		node := owedNode("V")
		owedFeed(node, states...)
		if got := owedOrderer(node, slot); got != "A" {
			t.Fatalf("the hold's orderer is %q, want A, the old owner", got)
		}
		node.link.replies["A"] = PositionReply{State: PositionStateReady, AppliedPos: cluster.Position{Epoch: 4, Seq: 7}}
		target, err := node.h.Target(context.Background(), slot, u33DB, 4)
		if err != nil {
			t.Fatalf("A answered ready at epoch 5 and the pair is still held for B: %v", err)
		}
		if !slices.Contains(node.link.asked, "A") {
			t.Fatal("A was not asked as the old copy at the commit that brings it back")
		}
		if want := (cluster.Position{Epoch: 4, Seq: 7}); target != want {
			t.Fatalf("target %s, want A's %s", target, want)
		}
	})

	t.Run("a member that was away answers ready and does not", func(t *testing.T) {
		states := []cluster.ClusterState{
			owedState(1, 2, newMembers(cluster.MemberJoining, cluster.MemberDown, cluster.MemberActive)),
			owedState(2, 2, newMembers(cluster.MemberActive, cluster.MemberActive, cluster.MemberActive)),
			owedState(3, 2, newMembers(cluster.MemberActive, cluster.MemberActive, cluster.MemberDown)),
		}
		for i := range states {
			states[i] = owedSeed(t, states[i], slot, "V", "A", "B")
		}
		node := owedNode("V")
		owedFeed(node, states...)
		node.link.replies["A"] = PositionReply{State: PositionStateReady, AppliedPos: cluster.Position{Epoch: 3, Seq: 9}}
		if got := owedOrderer(node, slot); got == "A" {
			t.Fatal("A was down when the hold opened and stands as its orderer")
		}
		if _, err := node.h.Target(context.Background(), slot, u33DB, 2); err == nil {
			t.Fatal("A was away when the hold opened, answered ready, and released the down holder B")
		} else if !strings.Contains(err.Error(), "B") {
			t.Fatalf("the hold does not name the down holder B: %v", err)
		}
		if !slices.Contains(node.link.asked, "A") {
			t.Fatal("A was back and was not asked as evidence")
		}
	})
}

// TestTheTickBatchAsksAMemberThatIsBack: after a Tick the batch to the member that is back names
// the slot, and the catch-up is handed its position.
func TestTheTickBatchAsksAMemberThatIsBack(t *testing.T) {
	all := func(v, m cluster.MemberState) []cluster.Member {
		return []cluster.Member{
			owedMemberAt("V", v, 1, 1),
			owedMemberAt("M", m, 1, 1),
			owedMemberAt("P", cluster.MemberActive, 1, 1),
			owedMemberAt("Q", cluster.MemberActive, 1, 1),
		}
	}
	slot := bug0834RankedSlot(t, owedState(1, 2, all(cluster.MemberActive, cluster.MemberActive)), "V", "M", "P", "Q")
	states := []cluster.ClusterState{
		owedState(1, 2, all(cluster.MemberDown, cluster.MemberActive)),
		owedState(2, 2, all(cluster.MemberActive, cluster.MemberActive)),
		owedState(3, 2, all(cluster.MemberActive, cluster.MemberDown)),
		owedState(4, 2, all(cluster.MemberActive, cluster.MemberActive)),
	}
	for i := range states {
		states[i] = owedSeed(t, states[i], slot, "V", "M")
	}
	node := owedNode("V")
	owedFeed(node, states...)
	reply := PositionReply{State: PositionStateReady, AppliedPos: cluster.Position{Epoch: 3, Seq: 5}}
	node.link.replies["M"] = reply
	node.clock.set(u33Bound)
	_ = node.h.Tick(context.Background())
	asked := false
	for _, batch := range node.link.batchCalls() {
		if batch.peer == "M" && batch.db == u33DB && slices.Contains(batch.slots, slot) {
			asked = true
		}
	}
	if !asked {
		t.Fatal("the Tick's batch to M did not name the slot at the commit that brings M back")
	}
	node.catch.mu.Lock()
	known := slices.Clone(node.catch.known)
	node.catch.mu.Unlock()
	found := false
	for _, positions := range known {
		if got, ok := positions["M"]; ok && got.AppliedPos == reply.AppliedPos {
			found = true
		}
	}
	if !found {
		t.Fatal("the catch-up was not handed M's position from the Tick's batch")
	}
}

// TestAMemberBackKeepsItsClassInEveryOrder: a member that was away when the hold opened answers as
// evidence only; one that was live then and went down while the hold waited keeps what it was
// (required, counted, the orderer if it was). Either way the pair has its target once every live
// copy has answered. Each is checked after zero, one and two unrelated epochs, silent and
// answering, at replication factors 2 and 3.
func TestAMemberBackKeepsItsClassInEveryOrder(t *testing.T) {
	type scenario struct {
		name    string
		order   []string
		states  [][4]cluster.MemberState // V, M, P, Q
		away    bool
		orderer bool
	}
	downBefore := scenario{
		name:  "down before the hold opened",
		order: []string{"V", "M", "P", "Q"},
		states: [][4]cluster.MemberState{
			{cluster.MemberDown, cluster.MemberActive, cluster.MemberActive, cluster.MemberActive},
			{cluster.MemberActive, cluster.MemberDown, cluster.MemberActive, cluster.MemberActive},
			{cluster.MemberActive, cluster.MemberActive, cluster.MemberActive, cluster.MemberActive},
		},
		away:    true,
		orderer: false,
	}
	downWhile := scenario{
		name:  "down while the hold waited",
		order: []string{"V", "M", "P", "Q"},
		states: [][4]cluster.MemberState{
			{cluster.MemberDown, cluster.MemberActive, cluster.MemberActive, cluster.MemberActive},
			{cluster.MemberActive, cluster.MemberActive, cluster.MemberActive, cluster.MemberActive},
			{cluster.MemberActive, cluster.MemberDown, cluster.MemberActive, cluster.MemberActive},
			{cluster.MemberActive, cluster.MemberActive, cluster.MemberActive, cluster.MemberActive},
		},
		away:    false,
		orderer: true,
	}
	backDownBack := scenario{
		name:  "back, down again, back again",
		order: []string{"V", "M", "P", "Q"},
		states: [][4]cluster.MemberState{
			{cluster.MemberDown, cluster.MemberActive, cluster.MemberActive, cluster.MemberActive},
			{cluster.MemberActive, cluster.MemberActive, cluster.MemberActive, cluster.MemberActive},
			{cluster.MemberActive, cluster.MemberDown, cluster.MemberActive, cluster.MemberActive},
			{cluster.MemberActive, cluster.MemberActive, cluster.MemberActive, cluster.MemberActive},
			{cluster.MemberActive, cluster.MemberDown, cluster.MemberActive, cluster.MemberActive},
			{cluster.MemberActive, cluster.MemberActive, cluster.MemberActive, cluster.MemberActive},
		},
		away:    false,
		orderer: true,
	}
	seedIDs := func(rf int32, order []string) []string {
		return slices.Clone(order[:rf])
	}
	for _, sc := range []scenario{downBefore, downWhile, backDownBack} {
		for _, rf := range []int32{2, 3} {
			for _, extra := range []int{0, 1, 2} {
				name := sc.name
				t.Run(fmt.Sprintf("%s/rf%d/extra%d", name, rf, extra), func(t *testing.T) {
					memberStates := append([][4]cluster.MemberState(nil), sc.states...)
					last := memberStates[len(memberStates)-1]
					for k := 1; k <= extra; k++ {
						next := last
						if k%2 == 1 {
							next[3] = cluster.MemberDown
						} else {
							next[3] = cluster.MemberActive
						}
						memberStates = append(memberStates, next)
					}
					allActive := []cluster.Member{
						owedMemberAt("V", cluster.MemberActive, 1, 1),
						owedMemberAt("M", cluster.MemberActive, 1, 1),
						owedMemberAt("P", cluster.MemberActive, 1, 1),
						owedMemberAt("Q", cluster.MemberActive, 1, 1),
					}
					slot := bug0834RankedSlot(t, owedState(1, rf, allActive), sc.order...)
					holders := seedIDs(rf, sc.order)
					states := make([]cluster.ClusterState, len(memberStates))
					for i, row := range memberStates {
						epoch := int64(i + 1)
						members := []cluster.Member{
							owedMemberAt("V", row[0], epoch, 1),
							owedMemberAt("M", row[1], epoch, 1),
							owedMemberAt("P", row[2], epoch, 1),
							owedMemberAt("Q", row[3], epoch, 1),
						}
						states[i] = owedSeed(t, owedState(epoch, rf, members), slot, holders...)
					}
					node := owedNode("V")
					owedFeed(node, states...)
					finalEpoch := int64(len(states))
					mPos := cluster.Position{Epoch: 4, Seq: 9}
					pPos := cluster.Position{Epoch: 1, Seq: 1}
					node.link.replies["M"] = PositionReply{State: PositionStateReady, AppliedPos: mPos}
					node.link.replies["P"] = PositionReply{State: PositionStateReady, AppliedPos: pPos}

					// Required: while M is silent the hold cannot open.
					node.link.silent["M"] = true
					if _, err := node.h.Target(context.Background(), slot, u33DB, uint64(finalEpoch-1)); err == nil {
						t.Fatal("the pair opened while M, a required copy, was silent")
					}
					node.link.silent["M"] = false
					target, err := node.h.Target(context.Background(), slot, u33DB, uint64(finalEpoch-1))
					// Whatever M's class, every live copy has now answered and nobody is down and owed, so
					// the pair has its target: M's position raises it even as evidence (BUG-1267).
					if err != nil {
						t.Fatalf("M answered ready and the pair is held: %v", err)
					}
					if target != mPos {
						t.Fatalf("target %s, want M's %s", target, mPos)
					}
					node.h.mu.Lock()
					away := slices.Clone(node.h.pairs[pairKey{slot, u33DB}].away)
					node.h.mu.Unlock()
					if slices.Contains(away, "M") != sc.away {
						t.Fatalf("the members that were away when the hold opened are %v, want M among them: %v", away, sc.away)
					}
					if !slices.Contains(node.link.asked, "M") {
						t.Fatal("M was back and was not asked")
					}
					copies, _ := owedLists(node, slot)
					if !slices.Contains(copies, "M") {
						t.Fatalf("M was back and is not an old copy of the hold: %v", copies)
					}
					if got := owedOrderer(node, slot); (got == "M") != sc.orderer {
						t.Fatalf("the hold's orderer is %q, want M as orderer: %v", got, sc.orderer)
					}
				})
			}
		}
	}
}

// TestWhoIsNotWaitedFor: a member replaced while the hold was open is active at incarnation 2
// later. It is not asked as the old copy, not the orderer, its answer does not raise the target
// and does not release a down holder outside the copy set.
func TestWhoIsNotWaitedFor(t *testing.T) {
	t.Run("active at incarnation 2 is not the old copy", func(t *testing.T) {
		first := owedState(1, 2, []cluster.Member{
			owedMemberAt("V", cluster.MemberJoining, 1, 1),
			owedMemberAt("C", cluster.MemberActive, 1, 1),
			owedMemberAt("P", cluster.MemberActive, 1, 1),
			owedMemberAt("X", cluster.MemberActive, 1, 1),
		})
		second := owedState(2, 2, []cluster.Member{
			owedMemberAt("V", cluster.MemberActive, 2, 1),
			owedMemberAt("C", cluster.MemberActive, 2, 1),
			owedMemberAt("P", cluster.MemberActive, 2, 1),
			owedMemberAt("X", cluster.MemberActive, 2, 1),
		})
		slot := owedRankedSlot(t, []cluster.ClusterState{first, second}, [][]string{{"C", "P"}, {"V", "C"}})
		member := func(v, c, p, x cluster.MemberState, epoch, cInc int64) []cluster.Member {
			return []cluster.Member{
				owedMemberAt("V", v, epoch, 1),
				owedMemberAt("C", c, epoch, cInc),
				owedMemberAt("P", p, epoch, 1),
				owedMemberAt("X", x, epoch, 1),
			}
		}
		states := []cluster.ClusterState{
			owedState(1, 2, member(cluster.MemberJoining, cluster.MemberActive, cluster.MemberActive, cluster.MemberActive, 1, 1)),
			owedState(2, 2, member(cluster.MemberActive, cluster.MemberActive, cluster.MemberActive, cluster.MemberActive, 2, 1)),
			owedState(3, 2, member(cluster.MemberActive, cluster.MemberDown, cluster.MemberActive, cluster.MemberActive, 3, 1)),
			owedState(4, 2, member(cluster.MemberActive, cluster.MemberJoining, cluster.MemberActive, cluster.MemberActive, 4, 2)),
			owedState(5, 2, member(cluster.MemberActive, cluster.MemberActive, cluster.MemberActive, cluster.MemberActive, 5, 2)),
			owedState(6, 2, member(cluster.MemberActive, cluster.MemberActive, cluster.MemberActive, cluster.MemberDown, 6, 2)),
		}
		for i := range states {
			states[i] = owedSeed(t, states[i], slot, "V", "C", "P")
		}
		node := owedNode("V")
		owedFeed(node, states...)
		high := cluster.Position{Epoch: 9, Seq: 9}
		node.link.replies["C"] = PositionReply{State: PositionStateReady, AppliedPos: high}
		node.link.replies["P"] = PositionReply{State: PositionStateReady, AppliedPos: cluster.Position{Epoch: 1, Seq: 1}}
		target, err := node.h.Target(context.Background(), slot, u33DB, 5)
		if slices.Contains(node.link.asked, "C") {
			t.Fatal("C, active at incarnation 2 after a replace, was asked as the old copy")
		}
		if got := owedOrderer(node, slot); got == "C" {
			t.Fatal("C, active at incarnation 2 after a replace, is still the hold's orderer")
		}
		if err == nil && target == high {
			t.Fatalf("C's answer at %s raised the target", high)
		}
		copies, _ := owedLists(node, slot)
		if slices.Contains(copies, "C") {
			t.Fatalf("C at incarnation 2 is an old copy of the hold: %v", copies)
		}
	})

	t.Run("active at incarnation 2 does not release a down holder", func(t *testing.T) {
		first := owedState(1, 2, []cluster.Member{
			owedMemberAt("V", cluster.MemberJoining, 1, 1),
			owedMemberAt("C", cluster.MemberActive, 1, 1),
			owedMemberAt("B", cluster.MemberActive, 1, 1),
			owedMemberAt("P", cluster.MemberActive, 1, 1),
		})
		second := owedState(2, 2, []cluster.Member{
			owedMemberAt("V", cluster.MemberActive, 2, 1),
			owedMemberAt("C", cluster.MemberActive, 2, 1),
			owedMemberAt("B", cluster.MemberActive, 2, 1),
			owedMemberAt("P", cluster.MemberActive, 2, 1),
		})
		slot := owedRankedSlot(t, []cluster.ClusterState{first, second}, [][]string{{"C", "B"}, {"V", "C"}})
		member := func(v, c, b, p cluster.MemberState, epoch, cInc int64) []cluster.Member {
			return []cluster.Member{
				owedMemberAt("V", v, epoch, 1),
				owedMemberAt("C", c, epoch, cInc),
				owedMemberAt("B", b, epoch, 1),
				owedMemberAt("P", p, epoch, 1),
			}
		}
		states := []cluster.ClusterState{
			owedState(1, 2, member(cluster.MemberJoining, cluster.MemberActive, cluster.MemberActive, cluster.MemberActive, 1, 1)),
			owedState(2, 2, member(cluster.MemberActive, cluster.MemberActive, cluster.MemberActive, cluster.MemberActive, 2, 1)),
			owedState(3, 2, member(cluster.MemberActive, cluster.MemberActive, cluster.MemberDown, cluster.MemberActive, 3, 1)),
			owedState(4, 2, member(cluster.MemberActive, cluster.MemberDown, cluster.MemberDown, cluster.MemberActive, 4, 1)),
			owedState(5, 2, member(cluster.MemberActive, cluster.MemberJoining, cluster.MemberDown, cluster.MemberActive, 5, 2)),
			owedState(6, 2, member(cluster.MemberActive, cluster.MemberActive, cluster.MemberDown, cluster.MemberActive, 6, 2)),
			owedState(7, 2, member(cluster.MemberActive, cluster.MemberActive, cluster.MemberDown, cluster.MemberDown, 7, 2)),
		}
		for i := range states {
			states[i] = owedSeed(t, states[i], slot, "V", "C", "B")
		}
		node := owedNode("V")
		owedFeed(node, states...)
		node.link.replies["C"] = PositionReply{State: PositionStateReady, AppliedPos: cluster.Position{Epoch: 9, Seq: 9}}
		copies, _ := owedLists(node, slot)
		if slices.Contains(copies, "C") {
			t.Fatalf("C at incarnation 2 is an old copy of the hold: %v", copies)
		}
		if got := owedOrderer(node, slot); got == "C" {
			t.Fatal("C, active at incarnation 2 after a replace, is still the hold's orderer")
		}
		if _, err := node.h.Target(context.Background(), slot, u33DB, 6); err == nil {
			t.Fatal("C at incarnation 2 answered ready and released the down holder B")
		} else if !strings.Contains(err.Error(), "B") {
			t.Fatalf("the hold does not name the down holder B: %v", err)
		}
		if slices.Contains(node.link.asked, "C") {
			t.Fatal("C at incarnation 2 was asked as the old copy")
		}
	})
}

// TestThisNodeIsNeverItsOwnLostCopy: this node's own record is in front of its target in both
// branches, so it is never counted as a lost copy. A returning owner whose predecessor answers
// retired opens without a mark; the only copy back from down at replication factor 1 opens on
// its own record; and two copies that were both down with this node ordered last opens degraded
// counting only the other copy, "1 of its 2 copies", not a majority.
func TestThisNodeIsNeverItsOwnLostCopy(t *testing.T) {
	member := func(id string, state cluster.MemberState, liveSince, downSince int64) cluster.Member {
		return cluster.Member{ID: id, State: state, Incarnation: 1, LiveSinceEpoch: liveSince, DownSinceEpoch: downSince}
	}

	t.Run("returning owner whose predecessor answers retired", func(t *testing.T) {
		first := owedState(1, 2, []cluster.Member{
			member("V", cluster.MemberActive, 1, 0),
			member("C", cluster.MemberActive, 1, 0),
			member("B", cluster.MemberActive, 1, 0),
		})
		slot := bug0834RankedSlot(t, first, "V", "C")
		states := []cluster.ClusterState{
			owedSeed(t, first, slot, "V", "C"),
			owedSeed(t, owedState(2, 2, []cluster.Member{
				member("V", cluster.MemberDown, 1, 2),
				member("C", cluster.MemberActive, 1, 0),
				member("B", cluster.MemberActive, 1, 0),
			}), slot, "V", "C"),
			owedSeed(t, owedState(3, 2, []cluster.Member{
				member("V", cluster.MemberActive, 3, 0),
				member("C", cluster.MemberActive, 1, 0),
				member("B", cluster.MemberActive, 1, 0),
			}), slot, "V", "C"),
		}
		node := owedNode("V")
		u33SetApplied(node.pairs, slot, u33DB, cluster.Position{Epoch: 1, Seq: 4})
		owedFeed(node, states...)
		logs := captureLogs(t)
		copies, down := owedLists(node, slot)
		if slices.Contains(down, "V") {
			t.Fatalf("V is its own lost copy: oldCopies=%v oldDown=%v", copies, down)
		}
		from := cluster.Position{Epoch: 2, Seq: 5}
		node.link.replies["C"] = PositionReply{State: PositionStateRetired, AppliedPos: from}
		target, err := node.h.Target(context.Background(), slot, u33DB, 2)
		if err != nil {
			t.Fatalf("C answered retired and V's hold did not open: %v", err)
		}
		if target != from {
			t.Fatalf("target %s, want C's %s", target, from)
		}
		if node.h.Degraded(slot, u33DB) {
			t.Fatal("V was marked degraded for its own returning record")
		}
		for _, line := range logs.lines() {
			if strings.Contains(line, "opens") {
				t.Fatalf("a loss line was written for V's own record: %s", line)
			}
		}
	})

	t.Run("only copy back from down at replication factor 1", func(t *testing.T) {
		first := owedState(1, 1, []cluster.Member{
			member("V", cluster.MemberActive, 1, 0),
			member("X", cluster.MemberActive, 1, 0),
		})
		slot := bug0834RankedSlot(t, first, "V")
		states := []cluster.ClusterState{
			owedSeed(t, first, slot, "V"),
			owedSeed(t, owedState(2, 1, []cluster.Member{
				member("V", cluster.MemberDown, 1, 2),
				member("X", cluster.MemberActive, 1, 0),
			}), slot, "V"),
			owedSeed(t, owedState(3, 1, []cluster.Member{
				member("V", cluster.MemberActive, 3, 0),
				member("X", cluster.MemberActive, 1, 0),
			}), slot, "V"),
		}
		node := owedNode("V")
		own := cluster.Position{Epoch: 3, Seq: 5}
		u33SetApplied(node.pairs, slot, u33DB, own)
		owedFeed(node, states...)
		logs := captureLogs(t)
		copies, down := owedLists(node, slot)
		if slices.Contains(down, "V") {
			t.Fatalf("V is its own lost copy: oldCopies=%v oldDown=%v", copies, down)
		}
		target, err := node.h.Target(context.Background(), slot, u33DB, 2)
		if err != nil {
			t.Fatalf("the only copy back from down at replication factor 1 was held: %v", err)
		}
		if target != own {
			t.Fatalf("target %s, want V's own %s", target, own)
		}
		if node.h.Degraded(slot, u33DB) {
			t.Fatal("the only copy back from down was marked degraded for itself")
		}
		for _, line := range logs.lines() {
			if strings.Contains(line, "opens") {
				t.Fatalf("a loss line was written for V's own record: %s", line)
			}
		}
	})

	t.Run("both copies were down and this node ordered last", func(t *testing.T) {
		first := owedState(1, 2, []cluster.Member{
			member("V", cluster.MemberActive, 1, 0),
			member("P", cluster.MemberActive, 1, 0),
		})
		slot := bug0834RankedSlot(t, first, "V", "P")
		states := []cluster.ClusterState{
			owedSeed(t, first, slot, "V", "P"),
			owedSeed(t, owedState(2, 2, []cluster.Member{
				member("V", cluster.MemberActive, 1, 0),
				member("P", cluster.MemberDown, 1, 2),
			}), slot, "V", "P"),
			owedSeed(t, owedState(3, 2, []cluster.Member{
				member("V", cluster.MemberDown, 1, 3),
				member("P", cluster.MemberDown, 1, 2),
			}), slot, "V", "P"),
			owedSeed(t, owedState(4, 2, []cluster.Member{
				member("V", cluster.MemberActive, 4, 0),
				member("P", cluster.MemberDown, 1, 2),
			}), slot, "V", "P"),
		}
		node, _ := owedFactsNode("V", HoldFacts{CoveredEpoch: 2})
		own := cluster.Position{Epoch: 3, Seq: 5}
		u33SetApplied(node.pairs, slot, u33DB, own)
		owedFeed(node, states...)
		logs := captureLogs(t)
		target, err := node.h.Target(context.Background(), slot, u33DB, 3)
		if err != nil {
			t.Fatalf("both copies were down, V returned, and the pair did not open: %v", err)
		}
		if target != own {
			t.Fatalf("target %s, want V's own %s", target, own)
		}
		if !node.h.Degraded(slot, u33DB) {
			t.Fatal("the pair opened without P, committed down, and is not marked degraded")
		}
		node.clock.set(u33Bound)
		_ = node.h.Tick(context.Background())
		var opening []string
		for _, line := range logs.lines() {
			if strings.Contains(line, "opens") {
				opening = append(opening, line)
			}
		}
		if len(opening) != 1 {
			t.Fatalf("got %d opening lines %q, want 1", len(opening), opening)
		}
		if strings.Contains(opening[0], "majority") {
			t.Fatalf("V counted itself as lost: %s", opening[0])
		}
		if !strings.Contains(opening[0], "1 of its 2 copies") {
			t.Fatalf("the opening line does not count only P as lost: %s", opening[0])
		}
	})
}

// TestTheLossLineIsWrittenWhenThePairOpens: a loss line belongs to the opening, not to a
// target publication. A degraded target followed by a commit that re-enters the hold and an
// opening with nothing lost writes no line.
func TestTheLossLineIsWrittenWhenThePairOpens(t *testing.T) {
	member := func(id string, state cluster.MemberState, liveSince, downSince int64) cluster.Member {
		return cluster.Member{ID: id, State: state, Incarnation: 1, LiveSinceEpoch: liveSince, DownSinceEpoch: downSince}
	}
	allActive := owedState(1, 2, []cluster.Member{
		member("V", cluster.MemberActive, 1, 0),
		member("P", cluster.MemberActive, 1, 0),
	})
	slot := bug0834RankedSlot(t, allActive, "V", "P")
	states := []cluster.ClusterState{
		owedSeed(t, owedState(1, 2, []cluster.Member{
			member("V", cluster.MemberDown, 1, 1),
			member("P", cluster.MemberActive, 1, 0),
		}), slot, "V", "P"),
		owedSeed(t, owedState(2, 2, []cluster.Member{
			member("V", cluster.MemberActive, 2, 0),
			member("P", cluster.MemberActive, 1, 0),
		}), slot, "V", "P"),
		owedSeed(t, owedState(3, 2, []cluster.Member{
			member("V", cluster.MemberActive, 2, 0),
			member("P", cluster.MemberDown, 1, 3),
		}), slot, "V", "P"),
		owedSeed(t, owedState(4, 2, []cluster.Member{
			member("V", cluster.MemberActive, 2, 0),
			member("P", cluster.MemberActive, 4, 0),
		}), slot, "V", "P"),
	}
	node, _ := owedFactsNode("V", HoldFacts{CoveredEpoch: 3})
	own := cluster.Position{Epoch: 1, Seq: 4}
	u33SetApplied(node.pairs, slot, u33DB, own)
	logs := captureLogs(t)
	owedFeed(node, states[:3]...)
	if _, err := node.h.Target(context.Background(), slot, u33DB, 2); err != nil {
		t.Fatalf("epoch 3's degraded target: %v", err)
	}
	if !node.h.Degraded(slot, u33DB) {
		t.Fatal("precondition: epoch 3's target is not degraded")
	}
	owedFeed(node, states[3])
	back := cluster.Position{Epoch: 2, Seq: 7}
	node.link.replies["P"] = PositionReply{State: PositionStateReady, AppliedPos: back}
	target, err := node.h.Target(context.Background(), slot, u33DB, 3)
	if err != nil {
		t.Fatalf("epoch 4's target: %v", err)
	}
	if target != back {
		t.Fatalf("target %s, want P's %s", target, back)
	}
	if node.h.Degraded(slot, u33DB) {
		t.Fatal("epoch 4's target with P back is degraded")
	}
	u33SetApplied(node.pairs, slot, u33DB, back)
	node.clock.set(u33Bound)
	_ = node.h.Tick(context.Background())
	if flags := u33Flags(node.pairs, slot); flags&flagAwaiting != 0 {
		t.Fatalf("the pair stayed held after P came back: flags %05b", flags)
	}
	for _, line := range logs.lines() {
		if strings.Contains(line, "opens") {
			t.Fatalf("a loss line was written for a target that was thrown away: %s", line)
		}
	}
}

// owedFactsNode is owedNode with a hold facts record already holding covered epoch K.
func owedFactsNode(self string, facts HoldFacts) (*u33Node, *fakeHoldFactsStore) {
	node := newU33Node(self)
	store := &fakeHoldFactsStore{facts: facts}
	node.h = NewHandoff(HandoffConfig{
		Self: self, Pairs: node.pairs, Link: node.link, CatchUp: node.catch, Drain: node.drain,
		Clock: node.clock, Retry: u33Retry,
		ClusterVersion: func() uint8 { return cluster.FeatureHoldFacts.Level },
		HoldFacts:      store,
	})
	return node, store
}

// owedRow is a member row with explicit incarnation, live_since_epoch and down_since_epoch.
func owedRow(id string, state cluster.MemberState, incarnation, liveSince, downSince int64) cluster.Member {
	return cluster.Member{ID: id, State: state, Incarnation: incarnation, LiveSinceEpoch: liveSince, DownSinceEpoch: downSince}
}

// A returning owner is held for the down orderer that was live when its hold opened, and
// stays held across Ticks past the stop bound with no cached target.
func TestAReturningOwnerWaitsForTheDownMemberThatOrderedAlone(t *testing.T) {
	mk := func(epoch int64, vState, pState cluster.MemberState, vDown, pDown int64) cluster.ClusterState {
		return owedState(epoch, 2, []cluster.Member{
			owedRow("V", vState, 1, 1, vDown),
			owedRow("P", pState, 1, 1, pDown),
			owedRow("X", cluster.MemberActive, 1, 1, 0),
		})
	}
	first := mk(1, cluster.MemberActive, cluster.MemberActive, 0, 0)
	slot := owedRankedSlot(t, []cluster.ClusterState{first}, [][]string{{"V", "P"}})
	states := []cluster.ClusterState{
		first,
		mk(2, cluster.MemberDown, cluster.MemberActive, 2, 0),
		mk(3, cluster.MemberActive, cluster.MemberActive, 0, 0),
		mk(4, cluster.MemberActive, cluster.MemberDown, 0, 4),
	}
	for i := range states {
		states[i] = owedSeed(t, states[i], slot, "V", "P")
	}
	node, _ := owedFactsNode("V", HoldFacts{CoveredEpoch: 1})
	u33SetApplied(node.pairs, slot, u33DB, cluster.Position{Epoch: 1, Seq: 5})
	owedFeed(node, states...)
	if _, err := node.h.Target(context.Background(), slot, u33DB, 3); err == nil {
		t.Fatal("the returning owner opened the pair while P, which ordered alone while V was down, is down and owed")
	} else if !strings.Contains(err.Error(), "P") {
		t.Fatalf("the hold does not name P: %v", err)
	}
	if _, known := node.h.CachedTarget(slot, u33DB); known {
		t.Fatal("a held pair cached a target")
	}
	node.clock.set(5 * u33Bound)
	for range 3 {
		_ = node.h.Tick(context.Background())
	}
	if flags := u33Flags(node.pairs, slot); flags&flagAwaiting == 0 {
		t.Fatalf("the pair opened after Ticks past the stop bound (flags %05b)", flags)
	}
	if _, known := node.h.CachedTarget(slot, u33DB); known {
		t.Fatal("a held pair cached a target after Ticks")
	}
}

// The wait ends when P is active again and answers ready, at the commit that brings it back.
func TestTheWaitEndsWhenTheMemberIsBackAndAnswers(t *testing.T) {
	mk := func(epoch int64, vState, pState cluster.MemberState, vDown, pDown int64) cluster.ClusterState {
		return owedState(epoch, 2, []cluster.Member{
			owedRow("V", vState, 1, 1, vDown),
			owedRow("P", pState, 1, 1, pDown),
			owedRow("X", cluster.MemberActive, 1, 1, 0),
		})
	}
	first := mk(1, cluster.MemberActive, cluster.MemberActive, 0, 0)
	slot := owedRankedSlot(t, []cluster.ClusterState{first}, [][]string{{"V", "P"}})
	states := []cluster.ClusterState{
		first,
		mk(2, cluster.MemberDown, cluster.MemberActive, 2, 0),
		mk(3, cluster.MemberActive, cluster.MemberActive, 0, 0),
		mk(4, cluster.MemberActive, cluster.MemberDown, 0, 4),
		mk(5, cluster.MemberActive, cluster.MemberActive, 0, 0),
	}
	for i := range states {
		states[i] = owedSeed(t, states[i], slot, "V", "P")
	}
	node, _ := owedFactsNode("V", HoldFacts{CoveredEpoch: 1})
	u33SetApplied(node.pairs, slot, u33DB, cluster.Position{Epoch: 1, Seq: 5})
	logs := captureLogs(t)
	owedFeed(node, states[:4]...)
	if _, err := node.h.Target(context.Background(), slot, u33DB, 3); err == nil {
		t.Fatal("precondition: the pair was not held at epoch 4")
	}
	owedFeed(node, states[4])
	reply := PositionReply{State: PositionStateReady, AppliedPos: cluster.Position{Epoch: 2, Seq: 9}}
	node.link.replies["P"] = reply
	target, err := node.h.Target(context.Background(), slot, u33DB, 4)
	if err != nil {
		t.Fatalf("P was active again and answered ready and the pair is still held: %v", err)
	}
	if target != reply.AppliedPos {
		t.Fatalf("target %s, want P's %s", target, reply.AppliedPos)
	}
	if !slices.Contains(node.link.asked, "P") {
		t.Fatal("P was active again at epoch 5 and was not asked")
	}
	if node.h.Degraded(slot, u33DB) {
		t.Fatal("the pair is degraded although P answered")
	}
	for _, line := range logs.lines() {
		if strings.Contains(line, "opens") {
			t.Fatalf("a loss line was written for a pair that opened with P: %s", line)
		}
	}
}

// A returned copy promoted before it read its owner waits; when the orderer went down at or
// before K nothing is owed and the pair opens under the every-copy rule, degraded, without a
// quorum shortfall.
func TestAReturnedCopyPromotedBeforeItReadItsOwnerWaits(t *testing.T) {
	mk := func(epoch int64, vState, pState cluster.MemberState, vDown, pDown int64) cluster.ClusterState {
		return owedState(epoch, 2, []cluster.Member{
			owedRow("V", vState, 1, 1, vDown),
			owedRow("P", pState, 1, 1, pDown),
			owedRow("X", cluster.MemberActive, 1, 1, 0),
		})
	}
	first := mk(1, cluster.MemberActive, cluster.MemberActive, 0, 0)
	slot := owedRankedSlot(t, []cluster.ClusterState{first}, [][]string{{"P", "V"}})
	states := []cluster.ClusterState{
		first,
		mk(2, cluster.MemberDown, cluster.MemberActive, 2, 0),
		mk(3, cluster.MemberActive, cluster.MemberActive, 0, 0),
		mk(4, cluster.MemberActive, cluster.MemberDown, 0, 4),
	}
	for i := range states {
		states[i] = owedSeed(t, states[i], slot, "V", "P")
	}
	t.Run("P down after K is owed", func(t *testing.T) {
		node, _ := owedFactsNode("V", HoldFacts{CoveredEpoch: 1})
		u33SetApplied(node.pairs, slot, u33DB, cluster.Position{Epoch: 1, Seq: 5})
		owedFeed(node, states...)
		if _, err := node.h.Target(context.Background(), slot, u33DB, 3); err == nil {
			t.Fatal("the returned copy promoted before it read its owner opened the pair while P, down after K, is owed")
		} else if !strings.Contains(err.Error(), "P") {
			t.Fatalf("the hold does not name P: %v", err)
		}
	})
	t.Run("P down at or before K is not owed", func(t *testing.T) {
		node, _ := owedFactsNode("V", HoldFacts{CoveredEpoch: 4})
		u33SetApplied(node.pairs, slot, u33DB, cluster.Position{Epoch: 1, Seq: 5})
		owedFeed(node, states...)
		target, err := node.h.Target(context.Background(), slot, u33DB, 3)
		if err != nil {
			t.Fatalf("P went down at or before K and the every-copy rule did not open the pair: %v", err)
		}
		if want := (cluster.Position{Epoch: 1, Seq: 5}); target != want {
			t.Fatalf("target %s, want V's %s", target, want)
		}
		if !node.h.Degraded(slot, u33DB) {
			t.Fatal("the pair opened without P, down and not owed, and is not degraded")
		}
	})
}

// A copy that was away while P ordered alone answers ready and releases nothing; C's position
// raises the target only. The third member that takes the pair over waits on its own facts.
func TestACopyThatWasAwayNeverEndsAWait(t *testing.T) {
	mk := func(epoch int64, vState, pState, cState cluster.MemberState, vDown, pDown, cDown int64) cluster.ClusterState {
		return owedState(epoch, 3, []cluster.Member{
			owedRow("V", vState, 1, 1, vDown),
			owedRow("P", pState, 1, 1, pDown),
			owedRow("C", cState, 1, 1, cDown),
		})
	}
	first := mk(1, cluster.MemberActive, cluster.MemberActive, cluster.MemberActive, 0, 0, 0)
	slot := owedRankedSlot(t, []cluster.ClusterState{first}, [][]string{{"V", "P", "C"}})
	states := []cluster.ClusterState{
		first,
		mk(2, cluster.MemberDown, cluster.MemberActive, cluster.MemberActive, 2, 0, 0),
		mk(3, cluster.MemberDown, cluster.MemberActive, cluster.MemberDown, 2, 0, 3),
		mk(4, cluster.MemberDown, cluster.MemberActive, cluster.MemberActive, 2, 0, 0),
		mk(5, cluster.MemberActive, cluster.MemberActive, cluster.MemberActive, 0, 0, 0),
		mk(6, cluster.MemberActive, cluster.MemberDown, cluster.MemberActive, 0, 6, 0),
	}
	for i := range states {
		states[i] = owedSeed(t, states[i], slot, "V", "P", "C")
	}
	// C's return at epoch 4 changes its live_since to 4, above K=1, and it stays 4: it is
	// not a witness.
	for i := range states {
		if states[i].Epoch >= 4 {
			states[i].Members[2] = owedRow("C", cluster.MemberActive, 1, 4, 0)
		}
	}
	node, _ := owedFactsNode("V", HoldFacts{CoveredEpoch: 1})
	u33SetApplied(node.pairs, slot, u33DB, cluster.Position{Epoch: 1, Seq: 5})
	owedFeed(node, states...)
	reply := PositionReply{State: PositionStateReady, AppliedPos: cluster.Position{Epoch: 1, Seq: 5}}
	node.link.replies["C"] = reply
	if _, err := node.h.Target(context.Background(), slot, u33DB, 5); err == nil {
		t.Fatal("C, which was away while P ordered alone and came back before V, answered ready and released P")
	} else if !strings.Contains(err.Error(), "P") {
		t.Fatalf("the hold does not name P: %v", err)
	}
	if !slices.Contains(node.link.asked, "C") {
		t.Fatal("C was back and was not asked as evidence")
	}

	t.Run("the third member taking the pair waits on its own facts", func(t *testing.T) {
		mk2 := func(epoch int64, wState, pState cluster.MemberState, wDown, pDown int64) cluster.ClusterState {
			return owedState(epoch, 2, []cluster.Member{
				owedRow("W", wState, 1, 1, wDown),
				owedRow("P", pState, 1, 1, pDown),
				owedRow("X", cluster.MemberActive, 1, 1, 0),
			})
		}
		wFirst := mk2(1, cluster.MemberActive, cluster.MemberActive, 0, 0)
		wSlot := owedRankedSlot(t, []cluster.ClusterState{wFirst}, [][]string{{"P", "W"}})
		wStates := []cluster.ClusterState{
			wFirst,
			mk2(2, cluster.MemberDown, cluster.MemberActive, 2, 0),
			mk2(3, cluster.MemberActive, cluster.MemberActive, 0, 0),
			mk2(4, cluster.MemberActive, cluster.MemberDown, 0, 4),
		}
		for i := range wStates {
			wStates[i] = owedSeed(t, wStates[i], wSlot, "W", "P")
		}
		third, _ := owedFactsNode("W", HoldFacts{CoveredEpoch: 1})
		owedFeed(third, wStates...)
		if _, err := third.h.Target(context.Background(), wSlot, u33DB, 3); err == nil {
			t.Fatal("the third member, itself behind and with P down after its K, opened the pair")
		} else if !strings.Contains(err.Error(), "P") {
			t.Fatalf("the third member's hold does not name P: %v", err)
		}
	})
}

// Both copies were down and the committed epochs say who ordered last. P down after K is
// owed and held; P down at or before K opens degraded counting only the other copy.
func TestBothWereDownAndTheCommittedEpochsTellWhoOrderedLast(t *testing.T) {
	mk := func(epoch int64, vState, pState cluster.MemberState, vDown, pDown int64) cluster.ClusterState {
		return owedState(epoch, 2, []cluster.Member{
			owedRow("V", vState, 1, 1, vDown),
			owedRow("P", pState, 1, 1, pDown),
		})
	}
	first := mk(1, cluster.MemberActive, cluster.MemberActive, 0, 0)
	slot := owedRankedSlot(t, []cluster.ClusterState{first}, [][]string{{"V", "P"}})
	t.Run("P down after K is held", func(t *testing.T) {
		states := []cluster.ClusterState{
			first,
			mk(2, cluster.MemberDown, cluster.MemberActive, 2, 0),
			mk(3, cluster.MemberDown, cluster.MemberDown, 2, 3),
			mk(4, cluster.MemberActive, cluster.MemberDown, 0, 3),
		}
		for i := range states {
			states[i] = owedSeed(t, states[i], slot, "V", "P")
		}
		// At epoch 4 V returns; V was down at fromEpoch 3, so its live_since is 4.
		states[3].Members[0] = owedRow("V", cluster.MemberActive, 1, 4, 0)
		node, _ := owedFactsNode("V", HoldFacts{CoveredEpoch: 1})
		u33SetApplied(node.pairs, slot, u33DB, cluster.Position{Epoch: 1, Seq: 5})
		owedFeed(node, states...)
		if _, err := node.h.Target(context.Background(), slot, u33DB, 3); err == nil {
			t.Fatal("both copies were down, P went down after K, and V opened the pair on its own record")
		} else if !strings.Contains(err.Error(), "P") {
			t.Fatalf("the hold does not name P: %v", err)
		}
	})
	t.Run("P down at or before K opens and counts only P", func(t *testing.T) {
		states := []cluster.ClusterState{
			first,
			mk(2, cluster.MemberActive, cluster.MemberDown, 0, 2),
			mk(3, cluster.MemberDown, cluster.MemberDown, 3, 2),
			mk(4, cluster.MemberActive, cluster.MemberDown, 0, 2),
		}
		for i := range states {
			states[i] = owedSeed(t, states[i], slot, "V", "P")
		}
		states[3].Members[0] = owedRow("V", cluster.MemberActive, 1, 4, 0)
		node, _ := owedFactsNode("V", HoldFacts{CoveredEpoch: 2})
		u33SetApplied(node.pairs, slot, u33DB, cluster.Position{Epoch: 3, Seq: 5})
		logs := captureLogs(t)
		owedFeed(node, states...)
		target, err := node.h.Target(context.Background(), slot, u33DB, 3)
		if err != nil {
			t.Fatalf("both copies were down, P went down at or before K, and V did not open: %v", err)
		}
		if want := (cluster.Position{Epoch: 3, Seq: 5}); target != want {
			t.Fatalf("target %s, want V's %s", target, want)
		}
		if !node.h.Degraded(slot, u33DB) {
			t.Fatal("the pair opened without P and is not marked degraded")
		}
		node.clock.set(u33Bound)
		_ = node.h.Tick(context.Background())
		var opening []string
		for _, line := range logs.lines() {
			if strings.Contains(line, "opens") {
				opening = append(opening, line)
			}
		}
		if len(opening) != 1 {
			t.Fatalf("got %d opening lines %q, want 1", len(opening), opening)
		}
		if !strings.Contains(opening[0], "1 of its 2 copies") {
			t.Fatalf("the opening line does not count only P as lost: %s", opening[0])
		}
	})
}

// After an epoch gap the committed facts decide: P down after K is held, before K opens.
func TestAJumpOverEpochsReadsTheCommittedFacts(t *testing.T) {
	t.Run("P down after K is held", func(t *testing.T) {
		s1 := owedState(1, 2, []cluster.Member{
			owedRow("V", cluster.MemberActive, 1, 1, 0),
			owedRow("P", cluster.MemberActive, 1, 1, 0),
		})
		slot := owedRankedSlot(t, []cluster.ClusterState{s1}, [][]string{{"V", "P"}})
		s1 = owedSeed(t, s1, slot, "V", "P")
		s4 := owedState(4, 2, []cluster.Member{
			owedRow("V", cluster.MemberActive, 1, 1, 0),
			owedRow("P", cluster.MemberDown, 1, 1, 4),
		})
		s4 = owedSeed(t, s4, slot, "V", "P")
		node, _ := owedFactsNode("V", HoldFacts{CoveredEpoch: 1})
		u33SetApplied(node.pairs, slot, u33DB, cluster.Position{Epoch: 1, Seq: 5})
		owedFeed(node, s1, s4)
		if _, err := node.h.Target(context.Background(), slot, u33DB, 1); err == nil {
			t.Fatal("after an epoch gap P went down after K and the pair opened")
		} else if !strings.Contains(err.Error(), "P") {
			t.Fatalf("the hold does not name P: %v", err)
		}
	})
	t.Run("P down at or before K opens", func(t *testing.T) {
		s1 := owedState(1, 2, []cluster.Member{
			owedRow("V", cluster.MemberActive, 1, 1, 0),
			owedRow("P", cluster.MemberDown, 1, 1, 1),
		})
		slot := owedRankedSlot(t, []cluster.ClusterState{s1}, [][]string{{"V", "P"}})
		s1 = owedSeed(t, s1, slot, "V", "P")
		s4 := owedState(4, 2, []cluster.Member{
			owedRow("V", cluster.MemberActive, 1, 1, 0),
			owedRow("P", cluster.MemberDown, 1, 1, 1),
		})
		s4 = owedSeed(t, s4, slot, "V", "P")
		node, _ := owedFactsNode("V", HoldFacts{CoveredEpoch: 1})
		u33SetApplied(node.pairs, slot, u33DB, cluster.Position{Epoch: 1, Seq: 5})
		owedFeed(node, s1, s4)
		target, err := node.h.Target(context.Background(), slot, u33DB, 1)
		if err != nil {
			t.Fatalf("after an epoch gap P went down at or before K and the pair stayed held: %v", err)
		}
		if want := (cluster.Position{Epoch: 1, Seq: 5}); target != want {
			t.Fatalf("target %s, want V's %s", target, want)
		}
		if !node.h.Degraded(slot, u33DB) {
			t.Fatal("the pair opened without P and is not marked degraded")
		}
	})
}

// A current copy still opens on an ordinary failover, with no wait and no degraded mark:
// with its mark, with the node caught up since boot, and in a database created after boot. A
// joiner taking a pair from a live owner that answers ready releases a down copy.
func TestACurrentCopyStillOpensOnAnOrdinaryFailover(t *testing.T) {
	mk := func(epoch int64, pState cluster.MemberState, pDown int64) cluster.ClusterState {
		return owedState(epoch, 2, []cluster.Member{
			owedRow("P", pState, 1, 1, pDown),
			owedRow("V", cluster.MemberActive, 1, 1, 0),
			owedRow("X", cluster.MemberActive, 1, 1, 0),
		})
	}
	first := mk(1, cluster.MemberActive, 0)
	slot := owedRankedSlot(t, []cluster.ClusterState{first}, [][]string{{"P", "V"}})
	s1 := owedSeed(t, first, slot, "P", "V")
	s2 := owedSeed(t, mk(2, cluster.MemberDown, 2), slot, "P", "V")
	own := cluster.Position{Epoch: 1, Seq: 4}

	t.Run("the pair has its current mark", func(t *testing.T) {
		node, _ := owedFactsNode("V", HoldFacts{CoveredEpoch: 0})
		u33SetApplied(node.pairs, slot, u33DB, own)
		node.catch.mu.Lock()
		node.catch.current = map[pairKey]bool{{slot, u33DB}: true}
		node.catch.mu.Unlock()
		owedFeed(node, s1, s2)
		target, err := node.h.Target(context.Background(), slot, u33DB, 1)
		if err != nil {
			t.Fatalf("a pair with its current mark was held on an ordinary failover: %v", err)
		}
		if target != own {
			t.Fatalf("target %s, want V's %s", target, own)
		}
		if node.h.Degraded(slot, u33DB) {
			t.Fatal("the ordinary failover with a current copy was marked degraded")
		}
	})

	t.Run("caught up since boot", func(t *testing.T) {
		node, _ := owedFactsNode("V", HoldFacts{CoveredEpoch: 0})
		u33SetApplied(node.pairs, slot, u33DB, own)
		owedFeed(node, s1)
		if changed, err := node.h.raiseCovered(coveredReading{FirstPassDone: true}); err != nil || !changed {
			t.Fatalf("raiseCovered: changed=%v err=%v", changed, err)
		}
		owedFeed(node, s2)
		target, err := node.h.Target(context.Background(), slot, u33DB, 1)
		if err != nil {
			t.Fatalf("the node was caught up since boot and still held an ordinary failover: %v", err)
		}
		if target != own {
			t.Fatalf("target %s, want V's %s", target, own)
		}
		if node.h.Degraded(slot, u33DB) {
			t.Fatal("the ordinary failover with the node caught up since boot was marked degraded")
		}
	})

	t.Run("database created after boot", func(t *testing.T) {
		boot := owedState(1, 2, []cluster.Member{
			owedRow("P", cluster.MemberActive, 1, 1, 0),
			owedRow("V", cluster.MemberActive, 1, 1, 0),
			owedRow("X", cluster.MemberActive, 1, 1, 0),
		})
		boot.Databases = nil
		boot.NextDatabaseID = 1
		created := owedState(1, 2, []cluster.Member{
			owedRow("P", cluster.MemberActive, 1, 1, 0),
			owedRow("V", cluster.MemberActive, 1, 1, 0),
			owedRow("X", cluster.MemberActive, 1, 1, 0),
		})
		slot2 := owedRankedSlot(t, []cluster.ClusterState{created}, [][]string{{"P", "V"}})
		created = owedSeed(t, created, slot2, "P", "V")
		down := owedSeed(t, mk(2, cluster.MemberDown, 2), slot2, "P", "V")
		node, _ := owedFactsNode("V", HoldFacts{CoveredEpoch: 0})
		u33SetApplied(node.pairs, slot2, u33DB, own)
		owedFeed(node, boot, created, down)
		target, err := node.h.Target(context.Background(), slot2, u33DB, 1)
		if err != nil {
			t.Fatalf("a pair in a database created after boot was held on an ordinary failover: %v", err)
		}
		if target != own {
			t.Fatalf("target %s, want V's %s", target, own)
		}
		if node.h.Degraded(slot2, u33DB) {
			t.Fatal("the ordinary failover in a database created after boot was marked degraded")
		}
	})

	t.Run("joiner taking a pair from a live owner that answers ready", func(t *testing.T) {
		first := owedState(1, 3, []cluster.Member{
			owedRow("P", cluster.MemberActive, 1, 1, 0),
			owedRow("D", cluster.MemberActive, 1, 1, 0),
			owedRow("X", cluster.MemberActive, 1, 1, 0),
			owedRow("V", cluster.MemberJoining, 1, 0, 0),
		})
		second := owedState(2, 3, []cluster.Member{
			owedRow("P", cluster.MemberActive, 1, 1, 0),
			owedRow("D", cluster.MemberDown, 1, 1, 2),
			owedRow("X", cluster.MemberActive, 1, 1, 0),
			owedRow("V", cluster.MemberActive, 1, 2, 0),
		})
		slot2 := owedRankedSlot(t, []cluster.ClusterState{first, second}, [][]string{{"P", "D", "X"}, {"V", "P", "D"}})
		first = owedSeed(t, first, slot2, "P", "D", "X")
		second = owedSeed(t, second, slot2, "P", "D", "X", "V")
		node, _ := owedFactsNode("V", HoldFacts{CoveredEpoch: 1})
		u33SetApplied(node.pairs, slot2, u33DB, cluster.Position{Epoch: 1, Seq: 2})
		owedFeed(node, first, second)
		ready := PositionReply{State: PositionStateReady, AppliedPos: cluster.Position{Epoch: 1, Seq: 7}}
		node.link.replies["P"] = ready
		node.link.replies["X"] = PositionReply{State: PositionStateReady, AppliedPos: cluster.Position{Epoch: 1, Seq: 1}}
		target, err := node.h.Target(context.Background(), slot2, u33DB, 1)
		if err != nil {
			t.Fatalf("the joiner took the pair from live P answering ready and was held: %v", err)
		}
		if target != ready.AppliedPos {
			t.Fatalf("target %s, want P's %s", target, ready.AppliedPos)
		}
		if node.h.Degraded(slot2, u33DB) {
			t.Fatal("the pair opened with the live orderer answering ready and is marked degraded")
		}
	})
}

// A witness that was live since before K answers ready and ends the wait, and stays a witness
// if it goes down and comes back while the hold is open; a witness live since after K does
// not, and an orderer live and ready needs no witness.
func TestAWitnessAnsweringReadyEndsTheWait(t *testing.T) {
	mk := func(epoch int64, vState, pState, wState cluster.MemberState, vDown, pDown, wDown, wLive int64) cluster.ClusterState {
		return owedState(epoch, 3, []cluster.Member{
			owedRow("V", vState, 1, 1, vDown),
			owedRow("P", pState, 1, 1, pDown),
			owedRow("W", wState, 1, wLive, wDown),
		})
	}
	first := mk(1, cluster.MemberActive, cluster.MemberActive, cluster.MemberActive, 0, 0, 0, 1)
	slot := owedRankedSlot(t, []cluster.ClusterState{first}, [][]string{{"V", "P", "W"}})
	base := []cluster.ClusterState{
		first,
		mk(2, cluster.MemberDown, cluster.MemberActive, cluster.MemberActive, 2, 0, 0, 1),
		mk(3, cluster.MemberActive, cluster.MemberActive, cluster.MemberActive, 0, 0, 0, 1),
		mk(4, cluster.MemberActive, cluster.MemberDown, cluster.MemberActive, 0, 4, 0, 1),
	}
	for i := range base {
		base[i] = owedSeed(t, base[i], slot, "V", "P", "W")
	}
	wPos := cluster.Position{Epoch: 2, Seq: 8}

	t.Run("W live since before K ends the wait", func(t *testing.T) {
		node, _ := owedFactsNode("V", HoldFacts{CoveredEpoch: 1})
		u33SetApplied(node.pairs, slot, u33DB, cluster.Position{Epoch: 1, Seq: 5})
		logs := captureLogs(t)
		owedFeed(node, base...)
		node.link.replies["W"] = PositionReply{State: PositionStateReady, AppliedPos: wPos}
		target, err := node.h.Target(context.Background(), slot, u33DB, 3)
		if err != nil {
			t.Fatalf("W, live since before K, answered ready and did not release P: %v", err)
		}
		if target != wPos {
			t.Fatalf("target %s, want W's %s", target, wPos)
		}
		if !node.h.Degraded(slot, u33DB) {
			t.Fatal("the pair opened without P and is not marked degraded")
		}
		if !slices.Contains(node.link.asked, "W") {
			t.Fatal("W was not asked")
		}
		u33SetApplied(node.pairs, slot, u33DB, wPos)
		node.clock.set(u33Bound)
		_ = node.h.Tick(context.Background())
		found := false
		for _, line := range logs.lines() {
			if strings.Contains(line, "opens") || strings.Contains(line, "committed down") {
				found = true
			}
		}
		if !found {
			t.Fatalf("no loss line was written for the opening without P: %q", logs.lines())
		}
	})

	t.Run("W live since after K does not", func(t *testing.T) {
		states := append([]cluster.ClusterState(nil), base...)
		states[3].Members[2] = owedRow("W", cluster.MemberActive, 1, 3, 0)
		node, _ := owedFactsNode("V", HoldFacts{CoveredEpoch: 1})
		u33SetApplied(node.pairs, slot, u33DB, cluster.Position{Epoch: 1, Seq: 5})
		owedFeed(node, states...)
		node.link.replies["W"] = PositionReply{State: PositionStateReady, AppliedPos: wPos}
		if _, err := node.h.Target(context.Background(), slot, u33DB, 3); err == nil {
			t.Fatal("W, live since after K, answered ready and released P")
		} else if !strings.Contains(err.Error(), "P") {
			t.Fatalf("the hold does not name P: %v", err)
		}
	})

	t.Run("W down and back while the hold is open still ends the wait", func(t *testing.T) {
		node, _ := owedFactsNode("V", HoldFacts{CoveredEpoch: 1})
		u33SetApplied(node.pairs, slot, u33DB, cluster.Position{Epoch: 1, Seq: 5})
		owedFeed(node, base[:3]...)
		// P is still live but silent, W answers ready and becomes a witness, and P's silence
		// keeps the pair held.
		node.link.replies["W"] = PositionReply{State: PositionStateReady, AppliedPos: wPos}
		node.link.silent["P"] = true
		if _, err := node.h.Target(context.Background(), slot, u33DB, 2); err == nil {
			t.Fatal("precondition: P was silent and the target opened")
		}
		node.link.silent["P"] = false
		// P goes down and W goes down: the pair is held for P (and W), which the base opened.
		down := owedSeed(t, mk(5, cluster.MemberActive, cluster.MemberDown, cluster.MemberDown, 0, 4, 5, 1), slot, "V", "P", "W")
		owedFeed(node, down)
		if _, err := node.h.Target(context.Background(), slot, u33DB, 4); err == nil {
			t.Fatal("P and W are both down after K and the pair opened")
		}
		// W comes back with a live_since_epoch above K: it is still a witness by memory, so its
		// ready answer ends the wait.
		back := owedSeed(t, mk(6, cluster.MemberActive, cluster.MemberDown, cluster.MemberActive, 0, 4, 0, 6), slot, "V", "P", "W")
		owedFeed(node, back)
		node.link.replies["W"] = PositionReply{State: PositionStateReady, AppliedPos: wPos}
		if _, err := node.h.Target(context.Background(), slot, u33DB, 5); err != nil {
			t.Fatalf("W, a witness that went down and came back, answered ready and did not release P: %v", err)
		}
	})

	t.Run("the orderer answers retired and W is down holds", func(t *testing.T) {
		states := []cluster.ClusterState{
			first,
			mk(2, cluster.MemberDown, cluster.MemberActive, cluster.MemberActive, 2, 0, 0, 1),
			mk(3, cluster.MemberActive, cluster.MemberActive, cluster.MemberActive, 0, 0, 0, 1),
			mk(4, cluster.MemberActive, cluster.MemberActive, cluster.MemberDown, 0, 0, 4, 1),
		}
		for i := range states {
			states[i] = owedSeed(t, states[i], slot, "V", "P", "W")
		}
		node, _ := owedFactsNode("V", HoldFacts{CoveredEpoch: 1})
		u33SetApplied(node.pairs, slot, u33DB, cluster.Position{Epoch: 1, Seq: 5})
		owedFeed(node, states...)
		node.link.replies["P"] = PositionReply{State: PositionStateRetired, AppliedPos: cluster.Position{Epoch: 2, Seq: 8}}
		if _, err := node.h.Target(context.Background(), slot, u33DB, 3); err == nil {
			t.Fatal("P answered retired, W is down, and the pair opened")
		} else if !strings.Contains(err.Error(), "W") {
			t.Fatalf("the hold does not name W: %v", err)
		}
	})

	t.Run("the orderer live and ready needs no witness", func(t *testing.T) {
		first := owedState(1, 3, []cluster.Member{
			owedRow("P", cluster.MemberActive, 1, 1, 0),
			owedRow("W", cluster.MemberActive, 1, 1, 0),
			owedRow("V", cluster.MemberJoining, 1, 0, 0),
		})
		second := owedState(2, 3, []cluster.Member{
			owedRow("P", cluster.MemberActive, 1, 1, 0),
			owedRow("W", cluster.MemberDown, 1, 1, 2),
			owedRow("V", cluster.MemberActive, 1, 2, 0),
		})
		slot2 := owedRankedSlot(t, []cluster.ClusterState{first, second}, [][]string{{"P", "W"}, {"V", "P", "W"}})
		first = owedSeed(t, first, slot2, "P", "W")
		second = owedSeed(t, second, slot2, "P", "W", "V")
		node, _ := owedFactsNode("V", HoldFacts{CoveredEpoch: 1})
		u33SetApplied(node.pairs, slot2, u33DB, cluster.Position{Epoch: 1, Seq: 5})
		owedFeed(node, first, second)
		pPos := cluster.Position{Epoch: 1, Seq: 7}
		node.link.replies["P"] = PositionReply{State: PositionStateReady, AppliedPos: pPos}
		target, err := node.h.Target(context.Background(), slot2, u33DB, 1)
		if err != nil {
			t.Fatalf("the live orderer answered ready and the pair was held for down W: %v", err)
		}
		if target != pPos {
			t.Fatalf("target %s, want P's %s", target, pPos)
		}
	})

}

// A restart hold's own record vouches when this node is the first name of the copy set and
// live_since_epoch is at or below K. It does not when the node returned after K, nor when it
// owns the pair as its second name.
func TestAFirstRankedOwnerThatWasNeverDownDoesNotWait(t *testing.T) {
	t.Run("first name live since before K vouches", func(t *testing.T) {
		state := owedState(5, 2, []cluster.Member{
			owedRow("V", cluster.MemberActive, 1, 1, 0),
			owedRow("P", cluster.MemberDown, 1, 1, 2),
		})
		slot := owedRankedSlot(t, []cluster.ClusterState{owedState(1, 2, []cluster.Member{
			owedRow("V", cluster.MemberActive, 1, 1, 0),
			owedRow("P", cluster.MemberActive, 1, 1, 0),
		})}, [][]string{{"V", "P"}})
		state = owedSeed(t, state, slot, "V", "P")
		node, _ := owedFactsNode("V", HoldFacts{CoveredEpoch: 1})
		u33SetApplied(node.pairs, slot, u33DB, cluster.Position{Epoch: 1, Seq: 4})
		owedFeed(node, state)
		if held, decided := node.h.RestartHold(slot, u33DB, 2, 5); !held || !decided {
			t.Fatalf("RestartHold = held %v decided %v, want an awaiting hold", held, decided)
		}
		target, err := node.h.Target(context.Background(), slot, u33DB, 5)
		if err != nil {
			t.Fatalf("the first-ranked owner live since before K was held for P: %v", err)
		}
		if want := (cluster.Position{Epoch: 1, Seq: 4}); target != want {
			t.Fatalf("target %s, want V's %s", target, want)
		}
	})

	t.Run("live since after K does not vouch", func(t *testing.T) {
		pre := owedState(1, 2, []cluster.Member{
			owedRow("V", cluster.MemberActive, 1, 1, 0),
			owedRow("P", cluster.MemberActive, 1, 1, 0),
		})
		slot := owedRankedSlot(t, []cluster.ClusterState{pre}, [][]string{{"V", "P"}})
		state := owedState(5, 2, []cluster.Member{
			owedRow("V", cluster.MemberActive, 1, 5, 0),
			owedRow("P", cluster.MemberDown, 1, 1, 2),
		})
		state = owedSeed(t, state, slot, "V", "P")
		node, _ := owedFactsNode("V", HoldFacts{CoveredEpoch: 1})
		owedFeed(node, state)
		if held, decided := node.h.RestartHold(slot, u33DB, 2, 5); !held || !decided {
			t.Fatalf("RestartHold = held %v decided %v", held, decided)
		}
		if _, err := node.h.Target(context.Background(), slot, u33DB, 5); err == nil {
			t.Fatal("the owner returned after K and opened the pair on its own record")
		} else if !strings.Contains(err.Error(), "P") {
			t.Fatalf("the hold does not name P: %v", err)
		}
	})

	t.Run("second name does not vouch", func(t *testing.T) {
		pre := owedState(1, 2, []cluster.Member{
			owedRow("P", cluster.MemberActive, 1, 1, 0),
			owedRow("V", cluster.MemberActive, 1, 1, 0),
		})
		slot := owedRankedSlot(t, []cluster.ClusterState{pre}, [][]string{{"P", "V"}})
		state := owedState(5, 2, []cluster.Member{
			owedRow("P", cluster.MemberDown, 1, 1, 2),
			owedRow("V", cluster.MemberActive, 1, 1, 0),
		})
		state = owedSeed(t, state, slot, "P", "V")
		node, _ := owedFactsNode("V", HoldFacts{CoveredEpoch: 1})
		owedFeed(node, state)
		if held, decided := node.h.RestartHold(slot, u33DB, 2, 5); !held || !decided {
			t.Fatalf("RestartHold = held %v decided %v", held, decided)
		}
		if _, err := node.h.Target(context.Background(), slot, u33DB, 5); err == nil {
			t.Fatal("the second-ranked owner opened the pair on its own record")
		} else if !strings.Contains(err.Error(), "P") {
			t.Fatalf("the hold does not name P: %v", err)
		}
	})
}

// The wait ends at the member's own deadline on this node's boot clock, with no dead
// commit, degraded, and text D at the opening, wherever the leader moved meanwhile.
func TestTheWaitEndsAtItsOwnDeadline(t *testing.T) {
	mk := func(epoch int64, vState, pState cluster.MemberState, vDown, pDown int64) cluster.ClusterState {
		return owedState(epoch, 2, []cluster.Member{
			owedRow("V", vState, 1, 1, vDown),
			owedRow("P", pState, 1, 1, pDown),
			owedRow("X", cluster.MemberActive, 1, 1, 0),
		})
	}
	first := mk(1, cluster.MemberActive, cluster.MemberActive, 0, 0)
	slot := owedRankedSlot(t, []cluster.ClusterState{first}, [][]string{{"V", "P"}})
	states := []cluster.ClusterState{
		first,
		mk(2, cluster.MemberDown, cluster.MemberActive, 2, 0),
		mk(3, cluster.MemberActive, cluster.MemberActive, 0, 0),
		mk(4, cluster.MemberActive, cluster.MemberDown, 0, 4),
		mk(5, cluster.MemberActive, cluster.MemberDown, 0, 4),
	}
	for i := range states {
		states[i] = owedSeed(t, states[i], slot, "V", "P")
	}
	node, _ := owedFactsNode("V", HoldFacts{CoveredEpoch: 1})
	u33SetApplied(node.pairs, slot, u33DB, cluster.Position{Epoch: 1, Seq: 5})
	logs := captureLogs(t)
	owedFeed(node, states[:4]...)
	if _, err := node.h.Target(context.Background(), slot, u33DB, 3); err == nil {
		t.Fatal("precondition: P went down after K and the pair was not held")
	} else if !strings.Contains(err.Error(), "P") {
		t.Fatalf("the hold does not name P: %v", err)
	}
	// A later committed epoch while the wait is running (a change of leader does not move
	// this node's deadline).
	owedFeed(node, states[4])
	const dead = 600 * time.Second
	node.clock.set(dead - time.Millisecond)
	_ = node.h.Tick(context.Background())
	if flags := u33Flags(node.pairs, slot); flags&flagAwaiting == 0 {
		t.Fatalf("the pair opened a Tick before the deadline: flags %05b", flags)
	}
	node.clock.set(dead)
	_ = node.h.Tick(context.Background())
	if flags := u33Flags(node.pairs, slot); flags&flagAwaiting != 0 {
		t.Fatalf("the pair is still held at the clock's deadline: flags %05b", flags)
	}
	if !node.h.Degraded(slot, u33DB) {
		t.Fatal("the pair opened at the deadline and is not marked degraded")
	}
	found := false
	for _, line := range logs.lines() {
		if strings.Contains(line, "opens without") && strings.Contains(line, "P") &&
			strings.Contains(line, "waited") && strings.Contains(line, "10m0s") &&
			strings.Contains(line, "dead_ms") {
			found = true
		}
	}
	if !found {
		t.Fatalf("no text D loss line for the deadline in %q", logs.lines())
	}
}

// A member that flaps back for less than the stop bound and down again never restarts the
// wait's clock; it is never asked and the pair opens at the first deadline plus the stop
// bound of the last down commit.
func TestAFlappingMemberDoesNotRestartTheDeadline(t *testing.T) {
	mk := func(epoch int64, pState cluster.MemberState, pDown int64) cluster.ClusterState {
		return owedState(epoch, 2, []cluster.Member{
			owedRow("V", cluster.MemberActive, 1, 1, 0),
			owedRow("P", pState, 1, epoch, pDown),
			owedRow("X", cluster.MemberActive, 1, 1, 0),
		})
	}
	first := owedState(1, 2, []cluster.Member{
		owedRow("P", cluster.MemberActive, 1, 1, 0),
		owedRow("V", cluster.MemberActive, 1, 1, 0),
		owedRow("X", cluster.MemberActive, 1, 1, 0),
	})
	slot := owedRankedSlot(t, []cluster.ClusterState{first}, [][]string{{"V", "P"}})
	seed := func(state cluster.ClusterState) cluster.ClusterState {
		return owedSeed(t, state, slot, "V", "P")
	}
	node, _ := owedFactsNode("V", HoldFacts{CoveredEpoch: 1})
	u33SetApplied(node.pairs, slot, u33DB, cluster.Position{Epoch: 1, Seq: 5})
	downV := func(epoch int64, vState, pState cluster.MemberState, vDown, pDown int64) cluster.ClusterState {
		return owedState(epoch, 2, []cluster.Member{
			owedRow("V", vState, 1, epoch, vDown),
			owedRow("P", pState, 1, 1, pDown),
			owedRow("X", cluster.MemberActive, 1, 1, 0),
		})
	}
	owedFeed(node,
		seed(first),
		seed(downV(2, cluster.MemberDown, cluster.MemberActive, 2, 0)),
		seed(downV(3, cluster.MemberActive, cluster.MemberActive, 0, 0)),
		seed(downV(4, cluster.MemberActive, cluster.MemberDown, 0, 4)),
	)
	if _, err := node.h.Target(context.Background(), slot, u33DB, 3); err == nil {
		t.Fatal("precondition: P went down after K and the pair was not held")
	} else if !strings.Contains(err.Error(), "P") {
		t.Fatalf("the hold does not name P: %v", err)
	}
	const dead = 600 * time.Second
	epoch := int64(5)
	for i := range 5 {
		node.clock.set(dead - time.Duration(9-2*i)*100*time.Millisecond)
		node.h.OnEpoch(seed(mk(epoch, cluster.MemberActive, 0)))
		epoch++
		node.clock.set(dead - time.Duration(8-2*i)*100*time.Millisecond)
		node.h.OnEpoch(seed(mk(epoch, cluster.MemberDown, epoch)))
		epoch++
	}
	node.clock.set(dead)
	_ = node.h.Tick(context.Background())
	if flags := u33Flags(node.pairs, slot); flags&flagAwaiting == 0 {
		t.Fatalf("the pair opened at the deadline before the last down commit's stop bound: flags %05b", flags)
	}
	node.clock.set(dead + u33Bound - time.Millisecond)
	_ = node.h.Tick(context.Background())
	if flags := u33Flags(node.pairs, slot); flags&flagAwaiting == 0 {
		t.Fatalf("the pair opened a Tick before the first deadline plus one stop bound: flags %05b", flags)
	}
	node.clock.set(dead + u33Bound)
	_ = node.h.Tick(context.Background())
	if flags := u33Flags(node.pairs, slot); flags&flagAwaiting != 0 {
		t.Fatalf("the pair is still held at the first deadline plus one stop bound: flags %05b", flags)
	}
	if !node.h.Degraded(slot, u33DB) {
		t.Fatal("the pair opened after P flapped and is not marked degraded")
	}
	if slices.Contains(node.link.asked, "P") {
		t.Fatal("P flapped back for less than the stop bound and was asked")
	}
}

// A restarted node keeps waiting from its stored facts; the wait entry's minute is charged
// at boot and the deadline counts from there. Its arms check K at or above P's down epoch,
// V committed down and back during the wait, and P already down above K at boot.
func TestARestartedNodeKeepsWaitingFromItsStoredFacts(t *testing.T) {
	pre := owedState(1, 2, []cluster.Member{
		owedRow("P", cluster.MemberActive, 1, 1, 0),
		owedRow("V", cluster.MemberActive, 1, 1, 0),
		owedRow("X", cluster.MemberActive, 1, 1, 0),
	})
	slot := owedRankedSlot(t, []cluster.ClusterState{pre}, [][]string{{"P", "V"}})
	current := owedState(5, 2, []cluster.Member{
		owedRow("P", cluster.MemberDown, 1, 1, 2),
		owedRow("V", cluster.MemberActive, 1, 1, 0),
		owedRow("X", cluster.MemberActive, 1, 1, 0),
	})
	current = owedSeed(t, current, slot, "P", "V")

	t.Run("stored facts at 4 minutes open at 5 minutes from boot", func(t *testing.T) {
		node, _ := owedFactsNode("V", HoldFacts{
			CoveredEpoch: 1,
			Waits:        []HoldWait{{Member: "P", Incarnation: 1, WaitedMs: 240_000}},
		})
		u33SetApplied(node.pairs, slot, u33DB, cluster.Position{Epoch: 1, Seq: 5})
		node.h.OnEpoch(current)
		if held, decided := node.h.RestartHold(slot, u33DB, 2, 5); !held || !decided {
			t.Fatalf("RestartHold = held %v decided %v, want held", held, decided)
		}
		node.clock.set(5*time.Minute - time.Millisecond)
		_ = node.h.Tick(context.Background())
		if flags := u33Flags(node.pairs, slot); flags&flagAwaiting == 0 {
			t.Fatalf("the restarted node gave up the wait before 5 minutes from boot: flags %05b", flags)
		}
		node.clock.set(5 * time.Minute)
		_ = node.h.Tick(context.Background())
		if flags := u33Flags(node.pairs, slot); flags&flagAwaiting != 0 {
			t.Fatalf("the restarted node kept waiting past 5 minutes from boot: flags %05b", flags)
		}
		if !node.h.Degraded(slot, u33DB) {
			t.Fatal("the pair opened at the stored entry's deadline and is not marked degraded")
		}
	})

	t.Run("K at or above the down epoch opens as today", func(t *testing.T) {
		node, _ := owedFactsNode("V", HoldFacts{
			CoveredEpoch: 2,
			Waits:        []HoldWait{{Member: "P", Incarnation: 1, WaitedMs: 240_000}},
		})
		u33SetApplied(node.pairs, slot, u33DB, cluster.Position{Epoch: 1, Seq: 5})
		node.h.OnEpoch(current)
		if held, decided := node.h.RestartHold(slot, u33DB, 2, 5); !held || !decided {
			t.Fatalf("RestartHold = held %v decided %v, want held", held, decided)
		}
		node.clock.set(u33Bound)
		_ = node.h.Tick(context.Background())
		if flags := u33Flags(node.pairs, slot); flags&flagAwaiting != 0 {
			t.Fatalf("P went down at or before K and the restarted owner stayed held: flags %05b", flags)
		}
	})

	t.Run("V committed down during the wait and back keeps the clock", func(t *testing.T) {
		mk := func(epoch int64, vState, pState cluster.MemberState, vDown, pDown int64) cluster.ClusterState {
			return owedState(epoch, 2, []cluster.Member{
				owedRow("V", vState, 1, 1, vDown),
				owedRow("P", pState, 1, 1, pDown),
				owedRow("X", cluster.MemberActive, 1, 1, 0),
			})
		}
		first := mk(1, cluster.MemberActive, cluster.MemberActive, 0, 0)
		waitSlot := owedRankedSlot(t, []cluster.ClusterState{first}, [][]string{{"V", "P"}})
		states := []cluster.ClusterState{
			first,
			mk(2, cluster.MemberDown, cluster.MemberActive, 2, 0),
			mk(3, cluster.MemberActive, cluster.MemberActive, 0, 0),
			mk(4, cluster.MemberActive, cluster.MemberDown, 0, 4),
		}
		for i := range states {
			states[i] = owedSeed(t, states[i], waitSlot, "V", "P")
		}
		node, _ := owedFactsNode("V", HoldFacts{CoveredEpoch: 1})
		u33SetApplied(node.pairs, waitSlot, u33DB, cluster.Position{Epoch: 1, Seq: 5})
		owedFeed(node, states...)
		if _, err := node.h.Target(context.Background(), waitSlot, u33DB, 3); err == nil {
			t.Fatal("precondition: P went down after K and the pair was not held")
		}
		downV := owedSeed(t, mk(5, cluster.MemberDown, cluster.MemberDown, 5, 4), waitSlot, "V", "P")
		backV := owedSeed(t, mk(6, cluster.MemberActive, cluster.MemberDown, 0, 4), waitSlot, "V", "P")
		// V returns active at epoch 6; it is the pair's owner again.
		backV.Members[0] = owedRow("V", cluster.MemberActive, 1, 6, 0)
		owedFeed(node, downV, backV)
		const dead = 600 * time.Second
		node.clock.set(dead - time.Millisecond)
		_ = node.h.Tick(context.Background())
		if flags := u33Flags(node.pairs, waitSlot); flags&flagAwaiting == 0 {
			t.Fatalf("V's down and return ended the wait before its deadline: flags %05b", flags)
		}
		node.clock.set(dead)
		_ = node.h.Tick(context.Background())
		if flags := u33Flags(node.pairs, waitSlot); flags&flagAwaiting != 0 {
			t.Fatalf("V's down and return restarted the wait past its first deadline: flags %05b", flags)
		}
	})

	t.Run("P down above K at boot is held across restarts", func(t *testing.T) {
		state := owedState(5, 2, []cluster.Member{
			owedRow("P", cluster.MemberDown, 1, 1, 4),
			owedRow("V", cluster.MemberActive, 1, 1, 0),
			owedRow("X", cluster.MemberActive, 1, 1, 0),
		})
		state = owedSeed(t, state, slot, "P", "V")
		node1, store1 := owedFactsNode("V", HoldFacts{CoveredEpoch: 1})
		node1.h.OnEpoch(state)
		raiseCovered(t, node1.h, coveredReading{FirstPassDone: true})
		if got := node1.h.CoveredEpoch(); got >= 4 {
			t.Fatalf("K rose to %d past P's down_since_epoch 4 at boot", got)
		}
		if len(store1.facts.Waits) != 1 || store1.facts.Waits[0].Member != "P" {
			t.Fatalf("the down-at-boot wait record holds %+v, want P", store1.facts.Waits)
		}

		heldOnce := func(t *testing.T, facts HoldFacts) HoldFacts {
			t.Helper()
			node, store := owedFactsNode("V", facts)
			u33SetApplied(node.pairs, slot, u33DB, cluster.Position{Epoch: 1, Seq: 5})
			node.h.OnEpoch(state)
			if held, decided := node.h.RestartHold(slot, u33DB, 2, 5); !held || !decided {
				t.Fatalf("RestartHold = held %v decided %v, want held", held, decided)
			}
			if _, err := node.h.Target(context.Background(), slot, u33DB, 5); err == nil {
				t.Fatal("the pair's first use opened while P, down above K at boot, was owed")
			} else if !strings.Contains(err.Error(), "P") {
				t.Fatalf("the hold does not name P: %v", err)
			}
			return store.facts
		}
		second := heldOnce(t, store1.facts)
		_ = heldOnce(t, second)
	})
}

// TestANodeThatWaitsAnswersAsEvidenceAfterARestart: the stored wait entries make a restarted
// node answer retired for a pair whose copy set holds a member it waits for, until that wait
// ends.
func TestANodeThatWaitsAnswersAsEvidenceAfterARestart(t *testing.T) {
	pre := owedState(1, 2, []cluster.Member{
		owedRow("P", cluster.MemberActive, 1, 1, 0),
		owedRow("V", cluster.MemberActive, 1, 1, 0),
		owedRow("X", cluster.MemberActive, 1, 1, 0),
	})
	slot := owedRankedSlot(t, []cluster.ClusterState{pre}, [][]string{{"P", "V"}})
	state := owedState(5, 2, []cluster.Member{
		owedRow("P", cluster.MemberDown, 1, 1, 4),
		owedRow("V", cluster.MemberActive, 1, 1, 0),
		owedRow("X", cluster.MemberActive, 1, 1, 0),
	})
	state = owedSeed(t, state, slot, "P", "V")
	node, _ := owedFactsNode("V", HoldFacts{
		CoveredEpoch: 1,
		Waits:        []HoldWait{{Member: "P", Incarnation: 1, WaitedMs: 240_000}},
	})
	node.h.OnEpoch(state)
	if !node.h.EvidenceOnly(slot, u33DB) {
		t.Fatal("a restarted node with a stored wait for P answers for the pair as a ready copy")
	}
	node.clock.set(5 * time.Minute)
	_ = node.h.Tick(context.Background())
	if node.h.EvidenceOnly(slot, u33DB) {
		t.Fatal("after its wait for P ended the node still answers only as evidence")
	}
}

// owedReturningOwnerWait builds V as the returning owner of one pair whose orderer P was
// live when the hold opened and went down after K, with a fifth state [4] that brings P back
// active. It returns the node, the slot and the five states.
func owedReturningOwnerWait(t *testing.T) (*u33Node, uint16, []cluster.ClusterState) {
	t.Helper()
	mk := func(epoch int64, vState, pState cluster.MemberState, vDown, pDown int64) cluster.ClusterState {
		return owedState(epoch, 2, []cluster.Member{
			owedRow("V", vState, 1, 1, vDown),
			owedRow("P", pState, 1, 1, pDown),
			owedRow("X", cluster.MemberActive, 1, 1, 0),
		})
	}
	first := mk(1, cluster.MemberActive, cluster.MemberActive, 0, 0)
	slot := owedRankedSlot(t, []cluster.ClusterState{first}, [][]string{{"V", "P"}})
	states := []cluster.ClusterState{
		first,
		mk(2, cluster.MemberDown, cluster.MemberActive, 2, 0),
		mk(3, cluster.MemberActive, cluster.MemberActive, 0, 0),
		mk(4, cluster.MemberActive, cluster.MemberDown, 0, 4),
		mk(5, cluster.MemberActive, cluster.MemberActive, 0, 0),
	}
	for i := range states {
		states[i] = owedSeed(t, states[i], slot, "V", "P")
	}
	node, _ := owedFactsNode("V", HoldFacts{CoveredEpoch: 1})
	u33SetApplied(node.pairs, slot, u33DB, cluster.Position{Epoch: 1, Seq: 5})
	owedFeed(node, states[:4]...)
	return node, slot, states
}

// A read and a write on a pair waiting for a down member are refused at once with text A,
// not parked, and a declaration read is refused after its first look.
func TestAWaitingPairRefusesAtOnceAndNamesTheMember(t *testing.T) {
	node, slot, _ := owedReturningOwnerWait(t)
	if _, err := node.h.Target(context.Background(), slot, u33DB, 3); err == nil {
		t.Fatal("precondition: the pair is not held for the down member P")
	}
	node.clock.set(80 * time.Second)

	parkedNow := func(t *testing.T) (waiters, parked int) {
		t.Helper()
		node.h.mu.Lock()
		defer node.h.mu.Unlock()
		if hp := node.h.pairs[pairKey{slot, u33DB}]; hp != nil {
			waiters = len(hp.waiters)
		}
		return waiters, node.h.parkedWrites
	}

	t.Run("a read", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
		defer cancel()
		began := time.Now()
		release, err := node.h.Hold(ctx, HeldRequest{Slot: slot, DB: u33DB, RequestID: [16]byte{1}, Read: true})
		took := time.Since(began)
		if err == nil {
			t.Fatalf("a read on a pair waiting for P returned %+v, want a refusal", release)
		}
		if took > 150*time.Millisecond {
			t.Fatalf("the read was refused after %s, want at once (not parked)", took)
		}
		if release != (HoldRelease{}) {
			t.Fatalf("a refused read returned release %+v", release)
		}
		var refusal *cluster.Error
		if !errorsAs(err, &refusal) || refusal.Code != cluster.CodeUnavailable {
			t.Fatalf("the read refusal is %v, want UNAVAILABLE", err)
		}
		text := refusal.Message
		for _, want := range []string{
			fmt.Sprintf("slot %d of database \"db\" waits for P, which is down:", slot),
			"P may have ordered writes on this slot while this node was away or catching up, and they may be on no live member.",
			"Nothing was returned.",
			"Start P again: the slot opens as soon as P has answered.",
			"If P stays down the slot opens without it in 8m40s and what only P held is lost;",
			"'replace-node P --with P@<addr> --key-id <key id>' gives up P's copy now.",
			"Run 'nodes' to see P",
		} {
			if !strings.Contains(text, want) {
				t.Errorf("read refusal %q lacks %q", text, want)
			}
		}
		if strings.Contains(text, "request id") {
			t.Errorf("a read refusal talks about a request id: %q", text)
		}
		if endsWithAHold(refusal) {
			t.Errorf("the wait-for-down refusal is listed as a hold that ends on its own: %q", text)
		}
		if waiters, parked := parkedNow(t); waiters != 0 || parked != 0 {
			t.Fatalf("the refused read parked %d waiters and %d writes, want none", waiters, parked)
		}
	})

	t.Run("a write", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
		defer cancel()
		began := time.Now()
		release, parked, err := node.h.HoldWrite(ctx, HeldRequest{Slot: slot, DB: u33DB, RequestID: [16]byte{2}})
		took := time.Since(began)
		if err == nil {
			t.Fatalf("a write on a pair waiting for P returned release %+v, parked %v, want a refusal", release, parked)
		}
		if parked {
			t.Fatal("the refused write reported itself parked")
		}
		if took > 150*time.Millisecond {
			t.Fatalf("the write was refused after %s, want at once (not parked)", took)
		}
		var refusal *cluster.Error
		if !errorsAs(err, &refusal) || refusal.Code != cluster.CodeUnavailable {
			t.Fatalf("the write refusal is %v, want UNAVAILABLE", err)
		}
		text := refusal.Message
		for _, want := range []string{
			fmt.Sprintf("slot %d of database \"db\" waits for P, which is down:", slot),
			"Nothing was written, so a retry with the same request id is safe.",
			"If P stays down the slot opens without it in 8m40s and what only P held is lost;",
			"'replace-node P --with P@<addr> --key-id <key id>' gives up P's copy now.",
			"Run 'nodes' to see P",
		} {
			if !strings.Contains(text, want) {
				t.Errorf("write refusal %q lacks %q", text, want)
			}
		}
		if waiters, parked := parkedNow(t); waiters != 0 || parked != 0 {
			t.Fatalf("the refused write parked %d waiters and %d writes, want none", waiters, parked)
		}
	})

	t.Run("a declaration read is refused after its first look", func(t *testing.T) {
		encoded, err := store.EncodeComponent("Ghost")
		if err != nil {
			t.Fatal(err)
		}
		decls := networkDeclarations{
			self:  "V",
			local: NewLocalDeclarationReader(newFixture(t).kv, "V", ""),
			miss: func(slot uint16, db uint64) *cluster.Error {
				return &cluster.Error{Code: cluster.CodeUnavailable, Message: fmt.Sprintf(
					"V cannot yet say whether a bucket document exists in slot %d of database %q: %s",
					slot, "db", node.h.HoldCause(slot, db))}
			},
			wait: (&Node{handoff: node.h}).awaitMissHold,
		}
		ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
		defer cancel()
		began := time.Now()
		_, found, err := decls.ReadDeclaration(ctx, cluster.Member{ID: "V"}, DeclarationRead{
			DBID: u33DB, DBName: "db", Slot: slot, EncodedID: encoded, WaitOnHold: true,
		})
		took := time.Since(began)
		if found || err == nil {
			t.Fatalf("the declaration read returned found %v, err %v; want the text A refusal", found, err)
		}
		if took > 400*time.Millisecond {
			t.Fatalf("the declaration read refused after %s, want after its first look (not the timeout)", took)
		}
		for _, want := range []string{"waits for P, which is down:", "Run 'nodes' to see P"} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("the declaration refusal %q lacks %q", err.Error(), want)
			}
		}
	})
}

// The wait is logged once per database, member and epoch, with no Tick error and no
// position asked; it repeats after a minute, and text F ends it when the member answers.
func TestTheWaitIsLoggedOncePerDatabaseMemberAndEpoch(t *testing.T) {
	node, slot, states := owedReturningOwnerWait(t)
	// Keep only the target pair: the states move every slot the database has, and this row is
	// about the one pair's wait and its log lines.
	node.h.mu.Lock()
	for key := range node.h.pairs {
		if key != (pairKey{slot, u33DB}) {
			delete(node.h.pairs, key)
		}
	}
	node.h.mu.Unlock()
	logs := captureLogs(t)
	waitLines := func() []string {
		var out []string
		for _, line := range logs.lines() {
			if strings.Contains(line, "slots of database") && strings.Contains(line, "wait for P") {
				out = append(out, line)
			}
		}
		return out
	}
	node.clock.set(5 * u33Bound)
	for i := range 50 {
		if err := node.h.Tick(context.Background()); err != nil {
			t.Fatalf("Tick %d on a pair waiting for a down member returned an error: %v", i, err)
		}
	}
	if len(waitLines()) != 1 {
		t.Fatalf("50 Ticks logged %d wait lines %q, want 1", len(waitLines()), waitLines())
	}
	line := waitLines()[0]
	for _, want := range []string{"WARN ", "1 slots of database \"db\" wait for P, which is down:", "in 10m0s", "'replace-node P --with P@<addr> --key-id <key id>'", "Run 'nodes' to see P"} {
		if !strings.Contains(line, want) {
			t.Errorf("wait log line %q lacks %q", line, want)
		}
	}
	if node.link.singleCalls() != 0 || len(node.link.batchCalls()) != 0 {
		t.Fatal("a Tick on a pair waiting only on an owed down member asked for a position")
	}

	node.clock.set(5*u33Bound + time.Minute)
	if err := node.h.Tick(context.Background()); err != nil {
		t.Fatalf("Tick at the reminder: %v", err)
	}
	if len(waitLines()) != 2 {
		t.Fatalf("after a minute %d wait lines %q, want a reminder (2)", len(waitLines()), waitLines())
	}
	if err := node.h.Tick(context.Background()); err != nil {
		t.Fatalf("Tick inside the minute: %v", err)
	}
	if len(waitLines()) != 2 {
		t.Fatalf("a Tick inside the minute wrote another wait line: %q", waitLines())
	}

	node.link.replies["P"] = PositionReply{State: PositionStateReady, AppliedPos: cluster.Position{Epoch: 1, Seq: 5}}
	owedFeed(node, states[4])
	// A new epoch clears the stop proof; let its bound pass before the Tick opens the pair.
	node.clock.set(5*u33Bound + time.Minute + 2*u33Bound)
	if err := node.h.Tick(context.Background()); err != nil {
		t.Fatalf("Tick when P answered: %v", err)
	}
	if flags := u33Flags(node.pairs, slot); flags&flagAwaiting != 0 {
		t.Fatalf("P answered ready and the pair is still held: flags %05b", flags)
	}
	found := false
	for _, line := range logs.lines() {
		if strings.Contains(line, "INFO ") && strings.Contains(line, "the wait for P is over: it answered, and 1 slots of database \"db\" opened with what it held") {
			found = true
		}
	}
	if !found {
		t.Fatalf("no text F line for the end of the wait in %q", logs.lines())
	}
}

// A member that was down and is back active but silent keeps the pair held and is named
// with text C, in both forms of the way out: one when a down commit would make it owed, and
// one when it would not (its SEEDED bit is clear).
func TestAMemberBackAndSilentKeepsThePairHeldAndIsNamed(t *testing.T) {
	build := func(t *testing.T, seeded ...string) (*u33Node, uint16) {
		t.Helper()
		mk := func(epoch int64, vState, pState cluster.MemberState, vDown, pDown, vLive, pLive int64) cluster.ClusterState {
			return owedState(epoch, 2, []cluster.Member{
				owedRow("V", vState, 1, vLive, vDown),
				owedRow("P", pState, 1, pLive, pDown),
				owedRow("X", cluster.MemberActive, 1, 1, 0),
			})
		}
		first := mk(1, cluster.MemberActive, cluster.MemberActive, 0, 0, 1, 1)
		slot := owedRankedSlot(t, []cluster.ClusterState{first}, [][]string{{"V", "P"}})
		states := []cluster.ClusterState{
			first,
			mk(2, cluster.MemberDown, cluster.MemberActive, 2, 0, 1, 1),
			mk(3, cluster.MemberActive, cluster.MemberDown, 0, 3, 3, 1),
			mk(4, cluster.MemberActive, cluster.MemberActive, 0, 0, 3, 4),
		}
		for i := range states {
			states[i] = owedSeed(t, states[i], slot, seeded...)
		}
		node, _ := owedFactsNode("V", HoldFacts{CoveredEpoch: 1})
		u33SetApplied(node.pairs, slot, u33DB, cluster.Position{Epoch: 1, Seq: 5})
		owedFeed(node, states...)
		node.link.silent["P"] = true
		return node, slot
	}

	t.Run("a down commit would make it owed", func(t *testing.T) {
		node, slot := build(t, "V", "P")
		_, err := node.h.Target(context.Background(), slot, u33DB, 3)
		if err == nil {
			t.Fatal("the pair opened while P, back from down, had not answered")
		}
		text := err.Error()
		for _, want := range []string{
			fmt.Sprintf("slot %d of database \"db\" waits for P: it was committed down and is active again, and it has not answered.", slot),
			"It may hold writes acknowledged with fewer copies than their concern that no other copy has, so nothing is ordered on the slot until it answers.",
			"Run 'nodes' to see it.",
			"If P is committed down again the slot keeps waiting for it, ",
			" more at most; 'replace-node P --with P@<addr> --key-id <key id>' gives up P's copy now",
		} {
			if !strings.Contains(text, want) {
				t.Errorf("text C %q lacks %q", text, want)
			}
		}
		if flags := u33Flags(node.pairs, slot); flags&flagAwaiting == 0 {
			t.Fatalf("the pair opened while P was back and silent: flags %05b", flags)
		}
	})

	t.Run("a down commit would not make it owed", func(t *testing.T) {
		node, slot := build(t, "V")
		_, err := node.h.Target(context.Background(), slot, u33DB, 3)
		if err == nil {
			t.Fatal("the pair opened while P, back from down, had not answered")
		}
		text := err.Error()
		for _, want := range []string{
			fmt.Sprintf("slot %d of database \"db\" waits for P: it was committed down and is active again, and it has not answered.", slot),
			"If P stays unreachable it is committed down again after the cluster's failover_ms and the slot then opens without what only it held; a member that will never come back is replaced with 'replace-node P --with P@<addr> --key-id <key id>'",
		} {
			if !strings.Contains(text, want) {
				t.Errorf("text C %q lacks %q", text, want)
			}
		}
		if strings.Contains(text, "keeps waiting for it") {
			t.Errorf("text C promised a wait for P whose down commit would not make it owed: %q", text)
		}
		if flags := u33Flags(node.pairs, slot); flags&flagAwaiting == 0 {
			t.Fatalf("the pair opened while P was back and silent: flags %05b", flags)
		}
	})
}

// TestHandoffReadsAwaitingAndWaitingFromOneSnapshot: two reads would see two states. The awaiting
// and waiting counts, member and deadline come from one snapshot, so describe_node never
// subtracts a newer waiting count from an older awaiting count.
func TestHandoffReadsAwaitingAndWaitingFromOneSnapshot(t *testing.T) {
	node, slot, states := owedReturningOwnerWait(t)
	node.h.mu.Lock()
	for key := range node.h.pairs {
		if key != (pairKey{slot, u33DB}) {
			delete(node.h.pairs, key)
		}
	}
	node.h.mu.Unlock()
	if _, err := node.h.Target(context.Background(), slot, u33DB, 3); err == nil {
		t.Fatal("precondition: the pair is not held for the down member P")
	}
	node.clock.set(80 * time.Second)
	if err := node.h.Tick(context.Background()); err != nil {
		t.Fatalf("Tick on a waiting pair: %v", err)
	}
	state := node.h.waitingState()
	if state.waiting != 1 || state.member != "P" || state.left != 520*time.Second || state.awaiting < state.waiting {
		t.Fatalf("waitingState = awaiting %d, waiting %d for %q with %s left; want an awaiting count at least 1 and 1 for P with 8m40s", state.awaiting, state.waiting, state.member, state.left)
	}
	_ = states
}

// TestOnlyPairsWithALiveWaitClockCountAsWaiting: Tick counts a pair as waiting for a down member
// only while one of its wait clocks is live. A pair whose only waited member's clock is exhausted
// is not counted, so status and describe_node do not report it as waiting for that member.
func TestOnlyPairsWithALiveWaitClockCountAsWaiting(t *testing.T) {
	logs := captureLogs(t)
	node, slot, _ := owedReturningOwnerWait(t)
	if _, err := node.h.Target(context.Background(), slot, u33DB, 3); err == nil {
		t.Fatal("precondition: the pair is not held for the down member P")
	}
	node.h.mu.Lock()
	for key := range node.h.pairs {
		if key != (pairKey{slot, u33DB}) {
			delete(node.h.pairs, key)
		}
	}
	src := node.h.pairs[pairKey{slot, u33DB}]
	second := *src
	second.waitOwed = []string{"Q"}
	second.waited = []string{"Q"}
	other := pairKey{slot: (slot + 1) % barrierSlots, db: u33DB}
	delete(node.h.pairs, other)
	node.h.pairs[other] = &second
	node.h.waitClocks["Q"] = &waitClock{member: "Q", incarnation: 1, start: -300 * time.Second, lastSaved: -300 * time.Second, exhausted: true}
	node.h.mu.Unlock()
	node.clock.set(80 * time.Second)
	if err := node.h.Tick(context.Background()); err != nil {
		t.Fatalf("Tick with one live and one exhausted wait: %v", err)
	}
	pairs, member, left := node.h.WaitingForDownMember()
	if pairs != 1 || member != "P" || left != 520*time.Second {
		t.Fatalf("waiting = %d for %q with %s left, want 1 for P with 8m40s (the exhausted Q pair is not waiting)", pairs, member, left)
	}
	// The wait log line is built from the same live-clock rule: an exhausted clock must not start
	// a "waiting for Q" line.
	for _, line := range logs.lines() {
		if strings.Contains(line, "Q") && strings.Contains(line, "wait") {
			t.Fatalf("a log line names the exhausted member Q as still waited for: %q", line)
		}
	}
}

// TestWaitingPairsAreCountedAndDropAtOpening: the node-wide waiting count ('status', the
// describe_node meter and the /metrics gauge) names the member a pair waits for, counts the
// pairs, and falls to 0 when the member answers and the pair opens.
func TestWaitingPairsAreCountedAndDropAtOpening(t *testing.T) {
	node, slot, states := owedReturningOwnerWait(t)
	node.h.mu.Lock()
	for key := range node.h.pairs {
		if key != (pairKey{slot, u33DB}) {
			delete(node.h.pairs, key)
		}
	}
	node.h.mu.Unlock()
	if _, err := node.h.Target(context.Background(), slot, u33DB, 3); err == nil {
		t.Fatal("precondition: the pair is not held for the down member P")
	}
	node.clock.set(80 * time.Second)
	if err := node.h.Tick(context.Background()); err != nil {
		t.Fatalf("Tick on a waiting pair: %v", err)
	}
	pairs, member, left := node.h.WaitingForDownMember()
	if pairs != 1 || member != "P" || left != 520*time.Second {
		t.Fatalf("waiting = %d for %q with %s left, want 1 for P with 8m40s", pairs, member, left)
	}
	node.link.replies["P"] = PositionReply{State: PositionStateReady, AppliedPos: cluster.Position{Epoch: 1, Seq: 5}}
	owedFeed(node, states[4])
	node.clock.set(80*time.Second + time.Minute + 2*u33Bound)
	if err := node.h.Tick(context.Background()); err != nil {
		t.Fatalf("Tick when P answered: %v", err)
	}
	if pairs, member, left = node.h.WaitingForDownMember(); pairs != 0 || member != "" || left != 0 {
		t.Fatalf("after P answered, waiting = %d for %q with %s left, want 0", pairs, member, left)
	}
	if flags := u33Flags(node.pairs, slot); flags&flagAwaiting != 0 {
		t.Fatalf("P answered ready and the pair is still held: flags %05b", flags)
	}
}

// TestDescribeNodeNamesEveryMemberPairsWaitFor: two pairs waiting for two different down
// members show each member with its own count and time left, not the total under the member
// whose deadline ends first.
func TestDescribeNodeNamesEveryMemberPairsWaitFor(t *testing.T) {
	node, slot, _ := owedReturningOwnerWait(t)
	if _, err := node.h.Target(context.Background(), slot, u33DB, 3); err == nil {
		t.Fatal("precondition: the pair is not held for the down member P")
	}
	node.h.mu.Lock()
	for key := range node.h.pairs {
		if key != (pairKey{slot, u33DB}) {
			delete(node.h.pairs, key)
		}
	}
	src := node.h.pairs[pairKey{slot, u33DB}]
	second := *src
	second.waitOwed = []string{"Q"}
	other := pairKey{slot: (slot + 1) % barrierSlots, db: u33DB}
	delete(node.h.pairs, other)
	node.h.pairs[other] = &second
	node.h.waitClocks["Q"] = &waitClock{member: "Q", incarnation: 1, start: -300 * time.Second, lastSaved: -300 * time.Second}
	node.h.mu.Unlock()
	node.clock.set(80 * time.Second)
	if err := node.h.Tick(context.Background()); err != nil {
		t.Fatalf("Tick with two waiting members: %v", err)
	}
	state := (&Node{cfg: NodeConfig{NodeID: "V"}, handoff: node.h, cl: &clusterParts{catchUps: &catchUpQueue{}}, pairs: node.pairs}).catchUpState()
	if state == nil {
		t.Fatal("describe_node has no catch_up state for the waiting node")
	}
	text := cluster.CatchUpStatus(*state)
	for _, want := range []string{
		"1 pair this node owns waits for P, which is down: it opens when P is back, or without it in 8m40s",
		"1 pair this node owns waits for Q, which is down: it opens when Q is back, or without it in 3m40s",
	} {
		if !strings.Contains(text, want) {
			t.Fatalf("status with two waiting members:\n got  %s\n want %q", text, want)
		}
	}
	if strings.Contains(text, "2 pairs this node owns wait for Q") {
		t.Fatalf("status counts both pairs under Q:\n got %s", text)
	}
}

// errorsAs keeps the test file's assertion on a *cluster.Error readable.
func errorsAs(err error, target **cluster.Error) bool {
	for err != nil {
		if refusal, ok := err.(*cluster.Error); ok {
			*target = refusal
			return true
		}
		unwrapper, ok := err.(interface{ Unwrap() error })
		if !ok {
			return false
		}
		err = unwrapper.Unwrap()
	}
	return false
}

// TestAPairHeldForASilentReturnedMemberIsNamedInTheLog: the node's error report drops an error that
// wraps a peer's backoff, which is what every call to a silent member soon returns, so text C must
// reach the log on its own: once per database, member and epoch, however many pairs wait, and again
// each minute while they do (BUG-1268).
// [BREAK: Tick never calls noteBackWaitsLocked]
func TestAPairHeldForASilentReturnedMemberIsNamedInTheLog(t *testing.T) {
	node, slot, states := owedReturningOwnerWait(t)
	owedFeed(node, states[4])
	// The state's moves held every slot of the database; the second pair stands for the rest.
	other := pairKey{slot: (slot + 1) % barrierSlots, db: u33DB}
	node.h.mu.Lock()
	for key := range node.h.pairs {
		if key != (pairKey{slot, u33DB}) && key != other {
			delete(node.h.pairs, key)
		}
	}
	held := *node.h.pairs[pairKey{slot, u33DB}]
	node.h.pairs[other] = &held
	node.h.mu.Unlock()
	node.link.silent["P"] = true
	logs := captureLogs(t)
	const named = "of database \"db\" waits for P: it was committed down and is active again, and it has not answered."
	requireLines := func(when string, want int) []string {
		t.Helper()
		var found []string
		for _, line := range logs.lines() {
			if strings.Contains(line, named) {
				found = append(found, line)
			}
		}
		if len(found) != want {
			t.Fatalf("%s the log names P %d times, want %d: %q", when, len(found), want, found)
		}
		return found
	}
	tick := func() {
		t.Helper()
		if err := node.h.Tick(context.Background()); err == nil || !strings.Contains(err.Error(), named) {
			t.Fatalf("Tick on a pair held for the silent P returned %v, want text C", err)
		}
	}

	start := 5 * u33Bound
	node.clock.set(start)
	for range 20 {
		tick()
	}
	line := requireLines("after 20 Ticks on two pairs", 1)[0]
	for _, want := range []string{"WARN ", "Run 'nodes' to see it.", "'replace-node P --with P@<addr> --key-id <key id>'"} {
		if !strings.Contains(line, want) {
			t.Errorf("the line %q lacks %q", line, want)
		}
	}
	node.clock.set(start + time.Minute)
	tick()
	tick()
	requireLines("after a minute", 2)

	next := states[4]
	next.Epoch++
	owedFeed(node, next)
	node.clock.set(start + time.Minute + 2*u33Bound)
	tick()
	requireLines("in a new epoch", 3)
}

// backHungLink is a u33Link whose peer hung takes every position query and says nothing: a single
// query ends with its caller's context, and a batch does too unless answer is set, when it answers
// once answer is closed, however late that is.
type backHungLink struct {
	*u33Link
	hung   string
	answer chan struct{}
}

func (l *backHungLink) QueryPosition(ctx context.Context, peer string, query PositionQuery) (PositionReply, error) {
	if peer == l.hung {
		<-ctx.Done()
		return PositionReply{}, ctx.Err()
	}
	return l.u33Link.QueryPosition(ctx, peer, query)
}

func (l *backHungLink) QueryPositions(ctx context.Context, peer string, db uint64, slots []uint16) ([]PositionBatchEntry, error) {
	if peer == l.hung {
		if l.answer == nil {
			<-ctx.Done()
			return nil, ctx.Err()
		}
		<-l.answer
	}
	return l.u33Link.QueryPositions(ctx, peer, db, slots)
}

// TestAPairHeldForAHungReturnedMemberIsNamedInTheLog: a member that is slow or hung refuses nothing,
// so every call to it ends on the Tick's budget. Tick returns no error a spent budget cut, and text C
// must reach the log all the same once the member has let a whole batch call run out. A member whose
// first batch is only late is not named: it is answering (BUG-1268).
// [BREAK: Tick hands noteBackWaitsLocked only the errors it returns]
// [BREAK: noteBackWaitsLocked logs a cut wait whether or not a batch call ran out]
func TestAPairHeldForAHungReturnedMemberIsNamedInTheLog(t *testing.T) {
	const named = "of database \"db\" waits for P: it was committed down and is active again, and it has not answered."
	hold := func(t *testing.T, answer chan struct{}) (*u33Node, *logCapture) {
		t.Helper()
		node, slot, states := owedReturningOwnerWait(t)
		owedFeed(node, states[4])
		node.h.mu.Lock()
		for key := range node.h.pairs {
			if key != (pairKey{slot, u33DB}) {
				delete(node.h.pairs, key)
			}
		}
		node.h.mu.Unlock()
		node.h.cfg.Link = &backHungLink{u33Link: node.link, hung: "P", answer: answer}
		node.clock.set(5 * u33Bound)
		return node, captureLogs(t)
	}
	lines := func(logs *logCapture) (found []string) {
		for _, line := range logs.lines() {
			if strings.Contains(line, named) {
				found = append(found, line)
			}
		}
		return found
	}

	t.Run("hung", func(t *testing.T) {
		node, logs := hold(t, nil)
		t.Cleanup(node.h.Close)
		// A Tick on a hung peer lasts its batch wait and its budget, so eight outlast a batch call's
		// whole life several times over.
		ticks := func(n int) {
			for range n {
				if err := node.h.Tick(context.Background()); err != nil {
					t.Fatalf("a Tick cut by its own budget returned %v, want nil", err)
				}
			}
		}
		ticks(8)
		if found := lines(logs); len(found) != 1 || !strings.Contains(found[0], "WARN ") {
			t.Fatalf("after 8 Ticks on a pair held for the hung P the log names it %d times, want 1 warning: %q", len(found), found)
		}
		node.clock.set(5*u33Bound + time.Minute)
		ticks(2)
		if found := lines(logs); len(found) != 2 {
			t.Fatalf("after a further minute the log names P %d times, want 2: %q", len(found), found)
		}
	})
	t.Run("late once", func(t *testing.T) {
		answer := make(chan struct{})
		node, logs := hold(t, answer)
		t.Cleanup(node.h.Close)
		if err := node.h.Tick(context.Background()); err != nil {
			t.Errorf("a Tick cut by its own budget returned %v, want nil", err)
		}
		close(answer)
		if found := lines(logs); len(found) != 0 {
			t.Fatalf("P's first batch is late and still out, and the log already says it does not answer: %q", found)
		}
	})
}
