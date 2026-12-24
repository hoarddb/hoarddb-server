package wire

import (
	"context"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// BUG-1194, the handoff side. Replication factor 1. S stands in for V while V is joining and
// acknowledges writes to the pair; V's activation moves the pair back to V and leaves S out of
// the copy set with its SEEDED bit set, so S is the only member that holds those writes. V's hold
// waits for S. If S is then committed down before it answered, the hold is reopened by that epoch
// and S is an old copy it was still owed.

// bug1194Returned is V at epoch 2, awaiting the pair S owned at epoch 1, and the pair's slot.
// holders names the members whose SEEDED bit for the slot is set in every state.
func bug1194Returned(t *testing.T, holders ...string) (*u33Node, uint16, func(epoch int64, sState cluster.MemberState) cluster.ClusterState) {
	t.Helper()
	stateAt := func(epoch int64, vState, sState cluster.MemberState) cluster.ClusterState {
		return u33State(epoch, 1, []cluster.Member{u33Member("V", vState), u33Member("S", sState), u33Member("X", cluster.MemberActive)})
	}
	slot := bug0834RankedSlot(t, stateAt(2, cluster.MemberActive, cluster.MemberActive), "V", "S")
	seeded := func(state cluster.ClusterState) cluster.ClusterState {
		state.SeedBitmaps = bug0834Seeded(t, slot, holders...)
		state.Settings.DeadMs = 600000
		return state
	}
	first := seeded(stateAt(1, cluster.MemberJoining, cluster.MemberActive))
	if owner, _ := cluster.BuildTable(first).Owner(slot, 1); owner.ID != "S" {
		t.Fatalf("the scenario was not reached: %s owns slot %d while V is joining, not S", owner.ID, slot)
	}
	node := newU33Node("V")
	node.h.OnEpoch(first)
	node.clock.set(0)
	node.h.OnEpoch(seeded(stateAt(2, cluster.MemberActive, cluster.MemberActive)))
	return node, slot, func(epoch int64, sState cluster.MemberState) cluster.ClusterState {
		return seeded(stateAt(epoch, cluster.MemberActive, sState))
	}
}

// TestAnOwedHolderCommittedDownKeepsTheHold: the stand-in is silent, then committed down. Before
// the fix that took it out of the rule as a copy committed down: V's target was its own 0:0, the
// pair opened and V answered "is not in" for what S had acknowledged. S is a holder outside the
// copy set, so the hold stays, naming S and dead_ms, until S answers. The other orders are in
// bug1194_orders_test.go.
func TestAnOwedHolderCommittedDownKeepsTheHold(t *testing.T) {
	node, slot, stateAt := bug1194Returned(t, "V", "S")
	node.link.silent["S"] = true
	_, err := node.h.Target(context.Background(), slot, u33DB, 1)
	if err == nil {
		t.Fatal("the scenario was not reached: V's target was taken while S was silent")
	}
	for _, words := range []string{"S left the pair's copy set", "declared dead", "does not open the pair"} {
		if !strings.Contains(err.Error(), words) {
			t.Errorf("the hold on the silent stand-in does not say %q, so it names a way out that does not open the pair: %v", words, err)
		}
	}

	node.h.OnEpoch(stateAt(3, cluster.MemberDown))
	target, err := node.h.Target(context.Background(), slot, u33DB, 2)
	if err == nil {
		t.Fatalf("the pair took target %s with the stand-in committed down: what only S holds would be served as absent and deleted when S returns", target)
	}
	for _, words := range []string{"S", "down", "dead", "'nodes'"} {
		if !strings.Contains(err.Error(), words) {
			t.Errorf("the hold %q does not say %q", err, words)
		}
	}
	if _, known := node.h.CachedTarget(slot, u33DB); known {
		t.Fatal("a target was recorded while the down stand-in was waited for")
	}

	// S is back and answers with what it holds: the target is S's position.
	held := cluster.Position{Epoch: 1, Seq: 2}
	node.link.silent["S"] = false
	node.link.replies["S"] = PositionReply{State: PositionStateRetired, AppliedPos: held}
	node.h.OnEpoch(stateAt(4, cluster.MemberActive))
	target, err = node.h.Target(context.Background(), slot, u33DB, 3)
	if err != nil || target != held {
		t.Fatalf("with S back: target %s, error %v; want S's %s", target, err, held)
	}
	if node.h.Degraded(slot, u33DB) {
		t.Fatal("the pair is marked degraded although every holder answered")
	}
}

// TestAnOwedHolderDeclaredDeadOpensThePairDegraded is the way out of that hold when the stand-in
// never returns: once it is declared dead the pair opens on what V holds and says so.
func TestAnOwedHolderDeclaredDeadOpensThePairDegraded(t *testing.T) {
	node, slot, stateAt := bug1194Returned(t, "V", "S")
	node.link.silent["S"] = true
	node.h.OnEpoch(stateAt(3, cluster.MemberDown))
	if _, err := node.h.Target(context.Background(), slot, u33DB, 2); err == nil {
		t.Fatal("the scenario was not reached: the pair opened with the stand-in committed down")
	}
	node.h.OnEpoch(stateAt(4, cluster.MemberDead))
	target, err := node.h.Target(context.Background(), slot, u33DB, 3)
	if err != nil || !target.Zero() {
		t.Fatalf("once S is dead: target %s, error %v; want V's own 0:0", target, err)
	}
	if !node.h.Degraded(slot, u33DB) {
		t.Fatal("the pair opened without the dead stand-in and is not marked degraded")
	}
}

// TestAnOwedCopyWithoutTheBitStillLeavesTheRuleWhenDown guards the rule the fix narrows: an owed
// member whose committed SEEDED bit is clear is not a holder the cluster knows of, so committed
// down it leaves the rule as before and the pair opens, degraded (BUG-0926). A clear bit means the
// member's RETIRE committed, after its deletion gate passed, or that it never reported the pair.
// The bit follows the member's record by up to a second and a commit (seedreport.go,
// reportInterval), in both directions; the bug file says what each lag costs.
func TestAnOwedCopyWithoutTheBitStillLeavesTheRuleWhenDown(t *testing.T) {
	node, slot, stateAt := bug1194Returned(t, "V")
	node.link.silent["S"] = true
	if _, err := node.h.Target(context.Background(), slot, u33DB, 1); err == nil {
		t.Fatal("the scenario was not reached: V's target was taken while S was silent")
	} else if strings.Contains(err.Error(), "declared dead") {
		t.Errorf("the hold on a silent copy that holds no bit names the holders' way out: %v", err)
	}
	node.h.OnEpoch(stateAt(3, cluster.MemberDown))
	target, err := node.h.Target(context.Background(), slot, u33DB, 2)
	if err != nil || !target.Zero() {
		t.Fatalf("with S down and holding no bit: target %s, error %v; want V's own 0:0", target, err)
	}
	if !node.h.Degraded(slot, u33DB) {
		t.Fatal("the pair opened without the down copy and is not marked degraded")
	}
}
