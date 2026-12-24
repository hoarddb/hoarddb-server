package wire

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// BUG-1267: a hold whose copies were all down at some time, and are all back, has nobody left to
// wait for. Every live copy answers, none of the answers counts (this node's record does not vouch
// and a member that was away is evidence only), and the pair stayed in the quorum shortfall until
// the next epoch. The hold must end once every live old copy has answered and nobody is owed, and
// must not end before that.

// awayPairStates are the committed states of a replication factor 2 pair whose copies are V then M:
// both live at epoch 1, V down at 2, M down too at 3, V back at 4 and M back at 5. X is no copy.
func awayPairStates(t *testing.T) (states []cluster.ClusterState, slot uint16) {
	t.Helper()
	at := func(epoch int64, v, m cluster.Member) cluster.ClusterState {
		return owedState(epoch, 2, []cluster.Member{v, m, owedRow("X", cluster.MemberActive, 1, 1, 0)})
	}
	states = []cluster.ClusterState{
		at(1, owedRow("V", cluster.MemberActive, 1, 1, 0), owedRow("M", cluster.MemberActive, 1, 1, 0)),
		at(2, owedRow("V", cluster.MemberDown, 1, 1, 2), owedRow("M", cluster.MemberActive, 1, 1, 0)),
		at(3, owedRow("V", cluster.MemberDown, 1, 1, 2), owedRow("M", cluster.MemberDown, 1, 1, 3)),
		at(4, owedRow("V", cluster.MemberActive, 1, 4, 0), owedRow("M", cluster.MemberDown, 1, 1, 3)),
		at(5, owedRow("V", cluster.MemberActive, 1, 4, 0), owedRow("M", cluster.MemberActive, 1, 5, 0)),
	}
	slot = owedRankedSlot(t, states[:1], [][]string{{"V", "M"}})
	for i := range states {
		states[i] = owedSeed(t, states[i], slot, "V", "M")
	}
	return states, slot
}

// wantHeldFor fails unless the pair's target is refused with an error naming member.
func wantHeldFor(t *testing.T, node *u33Node, slot uint16, fromEpoch uint64, member, why string) {
	t.Helper()
	target, err := node.h.Target(context.Background(), slot, u33DB, fromEpoch)
	if err == nil {
		t.Fatalf("the pair opened at %s although %s", target, why)
	}
	if !strings.Contains(err.Error(), member) {
		t.Fatalf("the hold does not name %s: %v", member, err)
	}
}

// wantOpenedAt fails unless Ticks after the stop bound open the pair at want, unmarked. The pair's
// own record reaches want between the two Ticks, as a catch-up from the member that holds it does,
// and the first Tick must not open the pair before that.
func wantOpenedAt(t *testing.T, node *u33Node, slot uint16, want cluster.Position) {
	t.Helper()
	node.clock.set(10 * u33Bound)
	tickErr := node.h.Tick(context.Background())
	if target, known := node.h.CachedTarget(slot, u33DB); !known || target != want {
		t.Fatalf("every copy is live and answered and the pair has no target: got %s (known %v), want %s; the Tick said: %v", target, known, want, tickErr)
	}
	if u33Flags(node.pairs, slot)&flagAwaiting == 0 {
		t.Fatalf("the pair opened before its own record reached the target %s", want)
	}
	u33SetApplied(node.pairs, slot, u33DB, want)
	// The error is about the node's other pairs, whose copies answer nothing here.
	_ = node.h.Tick(context.Background())
	if flags := u33Flags(node.pairs, slot); flags&flagAwaiting != 0 {
		t.Fatalf("the pair is still held after its record reached the target: flags %05b", flags)
	}
	if node.h.Degraded(slot, u33DB) {
		t.Fatal("the pair is marked degraded although every copy answered")
	}
}

// TestAPairWhoseCopiesWereAllAwayOpensWhenAllAreBack covers both shapes the seed 295017280 runs
// ended in, for a member that answers ready and one that answers retired.
func TestAPairWhoseCopiesWereAllAwayOpensWhenAllAreBack(t *testing.T) {
	states, slot := awayPairStates(t)
	held := cluster.Position{Epoch: 2, Seq: 9}
	own := cluster.Position{Epoch: 1, Seq: 5}
	shapes := []struct {
		name string
		open func(t *testing.T) *u33Node
	}{
		{"a restart hold reopened by the other copy's return", func(t *testing.T) *u33Node {
			node, _ := owedFactsNode("V", HoldFacts{})
			u33SetApplied(node.pairs, slot, u33DB, own)
			owedFeed(node, states[3])
			if isHeld, decided := node.h.RestartHold(slot, u33DB, 2, 4); !isHeld || !decided {
				t.Fatalf("RestartHold = held %v decided %v, want held", isHeld, decided)
			}
			return node
		}},
		{"a move hold whose copies were both down before it", func(t *testing.T) *u33Node {
			node, _ := owedFactsNode("V", HoldFacts{})
			u33SetApplied(node.pairs, slot, u33DB, own)
			owedFeed(node, states[:4]...)
			return node
		}},
	}
	for _, shape := range shapes {
		for _, answer := range []struct {
			name  string
			state uint8
		}{{"ready", PositionStateReady}, {"retired", PositionStateRetired}} {
			t.Run(shape.name+"/"+answer.name, func(t *testing.T) {
				node := shape.open(t)
				wantHeldFor(t, node, slot, node.h.pairs[pairKey{slot, u33DB}].fromEpoch, "M", "M, which ordered alone, is down")
				owedFeed(node, states[4])
				node.link.silent["M"] = true
				wantHeldFor(t, node, slot, 4, "M", "M is back and has not answered")
				node.link.silent["M"] = false
				node.link.replies["M"] = PositionReply{State: answer.state, AppliedPos: held}
				wantOpenedAt(t, node, slot, held)
			})
		}
	}
	t.Run("the member that is back answers seeding and holds nothing", func(t *testing.T) {
		node := shapes[1].open(t)
		owedFeed(node, states[4])
		node.link.replies["M"] = PositionReply{State: PositionStateSeeding}
		if target, err := node.h.Target(context.Background(), slot, u33DB, 4); err != nil {
			t.Fatalf("M answered that it holds no acknowledged write and the pair is held: %v", err)
		} else if target != own {
			t.Fatalf("target %s, want this node's own %s", target, own)
		}
	})
	t.Run("the member that is back goes down again before it answered", func(t *testing.T) {
		node := shapes[1].open(t)
		owedFeed(node, states[4])
		again := owedSeed(t, owedState(6, 2, []cluster.Member{
			owedRow("V", cluster.MemberActive, 1, 4, 0),
			owedRow("M", cluster.MemberDown, 1, 5, 6),
			owedRow("X", cluster.MemberActive, 1, 1, 0),
		}), slot, "V", "M")
		owedFeed(node, again)
		wantHeldFor(t, node, slot, 5, "M", "M went down again before it answered")
	})
}

// TestALiveOrdererOpensAPairWhoseOtherCopyWasAway is the same shortfall at replication factor 3: the
// orderer is live and answers ready, which is one answer of the two needed, and neither this node nor
// the third copy, both away when the hold opened, can ever be the second.
func TestALiveOrdererOpensAPairWhoseOtherCopyWasAway(t *testing.T) {
	at := func(epoch int64, v, c cluster.Member) cluster.ClusterState {
		return owedState(epoch, 3, []cluster.Member{v, owedRow("P", cluster.MemberActive, 1, 1, 0), c})
	}
	live := func(id string, since int64) cluster.Member { return owedRow(id, cluster.MemberActive, 1, since, 0) }
	down := func(id string, since int64) cluster.Member { return owedRow(id, cluster.MemberDown, 1, 1, since) }
	states := []cluster.ClusterState{
		at(1, live("V", 1), live("C", 1)),
		at(2, down("V", 2), live("C", 1)),
		at(3, down("V", 2), down("C", 3)),
		at(4, live("V", 4), down("C", 3)),
		at(5, live("V", 4), live("C", 5)),
	}
	slot := owedRankedSlot(t, states[:1], [][]string{{"V", "P", "C"}})
	for i := range states {
		states[i] = owedSeed(t, states[i], slot, "V", "P", "C")
	}
	node, _ := owedFactsNode("V", HoldFacts{})
	u33SetApplied(node.pairs, slot, u33DB, cluster.Position{Epoch: 1, Seq: 5})
	owedFeed(node, states...)
	ordered := cluster.Position{Epoch: 3, Seq: 9}
	node.link.replies["C"] = PositionReply{State: PositionStateReady, AppliedPos: cluster.Position{Epoch: 2, Seq: 2}}
	node.link.replies["P"] = PositionReply{State: PositionStateReady, AppliedPos: ordered}
	node.link.silent["P"] = true
	wantHeldFor(t, node, slot, 4, "P", "P, the orderer, has not answered")
	node.link.silent["P"] = false
	node.link.silent["C"] = true
	wantHeldFor(t, node, slot, 4, "C", "C is back and has not answered")
	node.link.silent["C"] = false
	wantOpenedAt(t, node, slot, ordered)
}

// TestACurrentCopyWaitsForTheDownOrdererOnlyUntilTheDeadline: at replication factor 3 V is current
// when the orderer P goes down, and C, which was away, comes back before the pair opened. V and C
// both answer and only one answer counts of the two needed. The pair waits for P, which may hold
// what neither has, and the wait ends at dead_ms.
func TestACurrentCopyWaitsForTheDownOrdererOnlyUntilTheDeadline(t *testing.T) {
	at := func(epoch int64, p, c cluster.Member) cluster.ClusterState {
		return owedState(epoch, 3, []cluster.Member{owedRow("V", cluster.MemberActive, 1, 1, 0), p, c})
	}
	live := func(id string, since int64) cluster.Member { return owedRow(id, cluster.MemberActive, 1, since, 0) }
	down := func(id string, since int64) cluster.Member { return owedRow(id, cluster.MemberDown, 1, 1, since) }
	states := []cluster.ClusterState{
		at(1, live("P", 1), live("C", 1)),
		at(2, live("P", 1), down("C", 2)),
		at(3, down("P", 3), down("C", 2)),
		at(4, down("P", 3), live("C", 4)),
	}
	slot := owedRankedSlot(t, states[:1], [][]string{{"P", "V", "C"}})
	for i := range states {
		states[i] = owedSeed(t, states[i], slot, "V", "P", "C")
	}
	node, _ := owedFactsNode("V", HoldFacts{CoveredEpoch: 1})
	node.catch.current = map[pairKey]bool{{slot, u33DB}: true}
	own := cluster.Position{Epoch: 1, Seq: 5}
	u33SetApplied(node.pairs, slot, u33DB, own)
	owedFeed(node, states...)
	node.link.replies["C"] = PositionReply{State: PositionStateReady, AppliedPos: cluster.Position{Epoch: 1, Seq: 2}}
	target, err := node.h.Target(context.Background(), slot, u33DB, 3)
	if err == nil {
		t.Fatalf("the pair opened at %s although P, the orderer, is down", target)
	}
	if !strings.Contains(err.Error(), "waits for P") {
		t.Errorf("the hold does not say it waits for P: %v", err)
	}
	node.clock.set(600*time.Second + 10*u33Bound)
	tickErr := node.h.Tick(context.Background())
	if flags := u33Flags(node.pairs, slot); flags&flagAwaiting != 0 {
		t.Fatalf("the pair is still held after dead_ms: flags %05b, the Tick said: %v", flags, tickErr)
	}
	if !node.h.Degraded(slot, u33DB) {
		t.Fatal("the pair opened without P and is not marked degraded")
	}
}

// TestNoOrderOfRestartsLeavesAPairHeld feeds V every order in which the pair's copies can be down
// and live, over three epochs at replication factor 2 and two at 3, then an epoch with all of them
// live and answering ready, with and without a restart of V before that last epoch. Whatever the
// hold remembers, the pair then has a target, and it is the highest position any copy reports.
func TestNoOrderOfRestartsLeavesAPairHeld(t *testing.T) {
	ids := []string{"V", "M", "P"}
	allLive := owedState(1, 2, []cluster.Member{
		owedRow("V", cluster.MemberActive, 1, 1, 0), owedRow("M", cluster.MemberActive, 1, 1, 0), owedRow("P", cluster.MemberActive, 1, 1, 0),
	})
	slot := owedRankedSlot(t, []cluster.ClusterState{allLive}, [][]string{ids})
	replies := map[string]PositionReply{
		"M": {State: PositionStateReady, AppliedPos: cluster.Position{Epoch: 3, Seq: 4}},
		"P": {State: PositionStateReady, AppliedPos: cluster.Position{Epoch: 4, Seq: 2}},
	}
	const downBits = 6 // one bit per copy and epoch before the last one
	reached := 0
	for _, rf := range []int32{2, 3} {
		middle := downBits / int(rf)
		want := replies["M"].AppliedPos
		if rf == 3 {
			want = replies["P"].AppliedPos
		}
		for order := range 1 << downBits {
			rows := slices.Clone(allLive.Members)
			states := []cluster.ClusterState{owedSeed(t, owedState(1, rf, slices.Clone(rows)), slot, ids[:rf]...)}
			var story []string
			for step := range middle + 1 {
				epoch := int64(step + 2)
				var names []string
				for i := range rows {
					isDown := step < middle && i < int(rf) && order>>(step*int(rf)+i)&1 == 1
					switch {
					case isDown && rows[i].State != cluster.MemberDown:
						rows[i].State, rows[i].DownSinceEpoch = cluster.MemberDown, epoch
					case !isDown && rows[i].State == cluster.MemberDown:
						rows[i] = owedRow(rows[i].ID, cluster.MemberActive, 1, epoch, 0)
					}
					if isDown {
						names = append(names, rows[i].ID)
					}
				}
				story = append(story, "["+strings.Join(names, " ")+"]")
				states = append(states, owedSeed(t, owedState(epoch, rf, slices.Clone(rows)), slot, ids[:rf]...))
			}
			for _, restarted := range []bool{false, true} {
				node, _ := owedFactsNode("V", HoldFacts{})
				node.link.replies = replies
				last := states[len(states)-1]
				if restarted {
					before := states[len(states)-2]
					owedFeed(node, before)
					node.h.RestartHold(slot, u33DB, int(rf), uint64(before.Epoch))
					owedFeed(node, last)
				} else {
					owedFeed(node, states...)
				}
				if u33Flags(node.pairs, slot)&flagAwaiting == 0 {
					continue
				}
				reached++
				scene := fmt.Sprintf("replication factor %d, down per epoch %s, V restarted %v", rf, strings.Join(story, " "), restarted)
				target, err := node.h.Target(context.Background(), slot, u33DB, uint64(last.Epoch-1))
				if err != nil {
					t.Errorf("%s: every member is live and answers ready and the pair is held: %v", scene, err)
				} else if target != want {
					t.Errorf("%s: target %s, want %s, the highest any copy reports", scene, target, want)
				}
			}
		}
	}
	if reached < 50 {
		t.Fatalf("only %d orders ended in a hold, so the sweep checked almost nothing", reached)
	}
}
