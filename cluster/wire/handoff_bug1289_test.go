package wire

import (
	"context"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// BUG-1289: at replication factor 1 the only copy of a pair is committed down and then declared dead.
// Its SEEDED bit is still set, so it is a holder that left the copy set (partLeft) and not a down copy.
// The new owner's hold then has no live copy to ask and no down copy to count, and it must open on
// what the live holders have.

// deadOnlyCopy is V after the pair's only copy M went down at epoch 2 and was declared dead at 3, with
// the pair's slot. X is a member that never owned the pair; holders are the members whose SEEDED bit
// is set, and xState is X's state at epoch 3.
func deadOnlyCopy(t *testing.T, xState cluster.MemberState, holders ...string) (*u33Node, uint16) {
	t.Helper()
	at := func(epoch int64, m, x cluster.Member) cluster.ClusterState {
		return owedState(epoch, 1, []cluster.Member{owedRow("V", cluster.MemberActive, 1, 1, 0), m, x})
	}
	liveX := owedRow("X", cluster.MemberActive, 1, 1, 0)
	lastX := liveX
	if xState == cluster.MemberDown {
		lastX = owedRow("X", cluster.MemberDown, 1, 1, 3)
	}
	states := []cluster.ClusterState{
		at(1, owedRow("M", cluster.MemberActive, 1, 1, 0), liveX),
		at(2, owedRow("M", cluster.MemberDown, 1, 1, 2), liveX),
		at(3, owedRow("M", cluster.MemberDead, 1, 1, 2), lastX),
	}
	slot := owedRankedSlot(t, states[:1], [][]string{{"M", "V", "X"}})
	for i := range states {
		states[i] = owedSeed(t, states[i], slot, holders...)
	}
	node, _ := owedFactsNode("V", HoldFacts{CoveredEpoch: 1})
	// V was never away, so its own record vouches, as every survivor's does. A record that does not
	// vouch takes the every-copy rule instead, which opened this pair before the fix too.
	node.catch.current = map[pairKey]bool{{slot, u33DB}: true}
	owedFeed(node, states...)
	if flags := u33Flags(node.pairs, slot); flags&flagAwaiting == 0 {
		t.Fatalf("the scenario was not reached: V does not hold the dead member's pair (flags %05b)", flags)
	}
	return node, slot
}

func TestAPairWhoseOnlyCopyIsDeadOpensOnTheNewOwner(t *testing.T) {
	node, slot := deadOnlyCopy(t, cluster.MemberActive, "M")
	logs := captureLogs(t)
	node.clock.set(10 * u33Bound)
	tickErr := node.h.Tick(context.Background())
	if flags := u33Flags(node.pairs, slot); flags&flagAwaiting != 0 {
		t.Fatalf("the pair is still held although its only copy is dead and nobody is left to answer: flags %05b, the Tick said: %v", flags, tickErr)
	}
	if !node.h.Degraded(slot, u33DB) {
		t.Error("the pair opened without the dead member's copy and is not marked degraded")
	}
	var named bool
	for _, line := range logs.lines() {
		named = named || strings.Contains(line, "opens without M")
	}
	if !named {
		t.Errorf("no log line says the pair opened without M: %q", logs.lines())
	}
}

// TestADeadOnlyCopyDoesNotReleaseTheOtherHolders guards what the opening must still wait for: another
// member that holds a copy of the pair and is down, or is live and silent, may have what M did not.
func TestADeadOnlyCopyDoesNotReleaseTheOtherHolders(t *testing.T) {
	t.Run("a down holder", func(t *testing.T) {
		node, slot := deadOnlyCopy(t, cluster.MemberDown, "M", "X")
		wantHeldFor(t, node, slot, 2, "X", "X holds a copy and is down, not dead")
	})
	t.Run("a silent live holder", func(t *testing.T) {
		node, slot := deadOnlyCopy(t, cluster.MemberActive, "M", "X")
		node.link.silent["X"] = true
		wantHeldFor(t, node, slot, 2, "X", "X holds a copy and has not answered")
		node.link.silent["X"] = false
		held := cluster.Position{Epoch: 1, Seq: 7}
		node.link.replies["X"] = PositionReply{State: PositionStateRetired, AppliedPos: held}
		if target, err := node.h.Target(context.Background(), slot, u33DB, 2); err != nil || target != held {
			t.Fatalf("X answered: target %s, error %v; want X's %s", target, err, held)
		}
	})
}
