package wire

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// BUG-1194: orderings around the held slot. The rule: a member that today's copy set leaves
// out, that still holds the pair's committed SEEDED bit and that is committed down keeps the
// pair held until it answers or is declared dead, whichever epoch committed it down. These
// tests pin the orders, the one case the rule leaves to the copy-set rule (a live old owner
// that answers ready, at replication factor 2 and above), and the ways out.

// bug1194Epoch is one committed epoch of a test: the states of V, S and X, and the members whose
// SEEDED bit for the pair is set in it.
type bug1194Epoch struct {
	v, s, x cluster.MemberState
	bits    []string
}

// bug1194Fed is V fed the epochs in order, the first as epoch 1, and the pair's slot: V is ranked
// first for it and S second. The clock starts after the first epoch, as a booted node's does.
func bug1194Fed(t *testing.T, epochs ...bug1194Epoch) (*u33Node, uint16) {
	t.Helper()
	stateAt := func(epoch int64, at bug1194Epoch) cluster.ClusterState {
		return u33State(epoch, 1, []cluster.Member{u33Member("V", at.v), u33Member("S", at.s), u33Member("X", at.x)})
	}
	active := bug1194Epoch{v: cluster.MemberActive, s: cluster.MemberActive, x: cluster.MemberActive}
	slot := bug0834RankedSlot(t, stateAt(1, active), "V", "S")
	node := newU33Node("V")
	for i, at := range epochs {
		state := stateAt(int64(i+1), at)
		state.SeedBitmaps = bug0834Seeded(t, slot, at.bits...)
		state.Settings.DeadMs = 600000
		node.h.OnEpoch(state)
		if i == 0 {
			node.clock.set(0)
		}
	}
	return node, slot
}

// bug1194Logged captures the log for the test.
func bug1194Logged(t *testing.T) *bytes.Buffer {
	t.Helper()
	var logged bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logged, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })
	return &logged
}

const (
	bug1194Joining = cluster.MemberJoining
	bug1194Active  = cluster.MemberActive
	bug1194Down    = cluster.MemberDown
)

// bug1194Orders are the orders in which the stand-in S of a returned member V can be committed
// down, each ending with V active, S down and V's hold open. In every one S owned the pair while V
// was joining and holds its bit.
func bug1194Orders() map[string][]bug1194Epoch {
	both := []string{"V", "S"}
	joining := bug1194Epoch{v: bug1194Joining, s: bug1194Active, x: bug1194Active, bits: both}
	joiningDown := bug1194Epoch{v: bug1194Joining, s: bug1194Down, x: bug1194Active, bits: both}
	returned := bug1194Epoch{v: bug1194Active, s: bug1194Active, x: bug1194Active, bits: both}
	returnedOther := bug1194Epoch{v: bug1194Active, s: bug1194Active, x: cluster.MemberLeaving, bits: both}
	down := bug1194Epoch{v: bug1194Active, s: bug1194Down, x: bug1194Active, bits: both}
	downOther := bug1194Epoch{v: bug1194Active, s: bug1194Down, x: cluster.MemberLeaving, bits: both}
	return map[string][]bug1194Epoch{
		"down before the activation":                       {joining, joiningDown, down},
		"down before the activation, then another epoch":   {joining, joiningDown, down, downOther},
		"down after the activation":                        {joining, returned, down},
		"another epoch after the activation, then down":    {joining, returned, returnedOther, downOther},
		"down after the activation, then another epoch":    {joining, returned, down, downOther},
		"down before the activation, two further epochs":   {joining, joiningDown, down, downOther, down},
		"down after the activation, two further epochs":    {joining, returned, down, downOther, down},
		"another epoch, then down, then another epoch":     {joining, returned, returnedOther, downOther, down},
		"down before the activation, back, and down again": {joining, joiningDown, down, returned, down},
	}
}

// TestADownStandInKeepsTheHoldInEveryOrder: whichever epoch committed the stand-in down, V's hold
// stays, names S and dead_ms, and records no target. Before the fix the first order opened at
// once on V's own 0:0 (S was a copy committed down, which the copy-set rule lets go), and the
// second held only because an unrelated epoch had reopened the hold.
func TestADownStandInKeepsTheHoldInEveryOrder(t *testing.T) {
	for name, epochs := range bug1194Orders() {
		t.Run(name, func(t *testing.T) {
			node, slot := bug1194Fed(t, epochs...)
			node.link.silent["S"] = true
			from := uint64(len(epochs) - 1)
			target, err := node.h.Target(context.Background(), slot, u33DB, from)
			if err == nil {
				t.Fatalf("the pair took target %s with the stand-in committed down: what only S holds would be served as absent and deleted when S returns", target)
			}
			for _, words := range []string{"waits for S", "it is down", "declared dead", "'nodes'"} {
				if !strings.Contains(err.Error(), words) {
					t.Errorf("the hold %q does not say %q", err, words)
				}
			}
			if _, known := node.h.CachedTarget(slot, u33DB); known {
				t.Fatal("a target was recorded while the down stand-in was waited for")
			}
		})
	}
}

// TestADownStandInThatReturnsGivesTheTargetInEveryOrder: once S is active again and answers, the
// target is S's position and the pair is not marked degraded, in every order.
func TestADownStandInThatReturnsGivesTheTargetInEveryOrder(t *testing.T) {
	held := cluster.Position{Epoch: 1, Seq: 2}
	for name, epochs := range bug1194Orders() {
		t.Run(name, func(t *testing.T) {
			back := bug1194Epoch{v: bug1194Active, s: bug1194Active, x: bug1194Active, bits: []string{"V", "S"}}
			node, slot := bug1194Fed(t, append(epochs, back)...)
			node.link.replies["S"] = PositionReply{State: PositionStateRetired, AppliedPos: held}
			target, err := node.h.Target(context.Background(), slot, u33DB, uint64(len(epochs)))
			if err != nil || target != held {
				t.Fatalf("with S back: target %s, error %v; want S's %s", target, err, held)
			}
			if node.h.Degraded(slot, u33DB) {
				t.Fatal("the pair is marked degraded although the only holder answered")
			}
		})
	}
}

// TestADownStandInDeclaredDeadOpensThePairDegradedInEveryOrder: the way out when S never returns.
func TestADownStandInDeclaredDeadOpensThePairDegradedInEveryOrder(t *testing.T) {
	for name, epochs := range bug1194Orders() {
		t.Run(name, func(t *testing.T) {
			logged := bug1194Logged(t)
			dead := bug1194Epoch{v: bug1194Active, s: cluster.MemberDead, x: bug1194Active, bits: []string{"V", "S"}}
			node, slot := bug1194Fed(t, append(epochs, dead)...)
			target, err := node.h.Target(context.Background(), slot, u33DB, uint64(len(epochs)))
			if err != nil || !target.Zero() {
				t.Fatalf("once S is dead: target %s, error %v; want V's own 0:0", target, err)
			}
			if !node.h.Degraded(slot, u33DB) {
				t.Fatal("the pair opened without the dead stand-in and is not marked degraded")
			}
			if !strings.Contains(logged.String(), "opens without S") {
				t.Errorf("the open without the dead stand-in is not announced: %s", logged.String())
			}
		})
	}
}

// TestADownCopyWithoutTheBitLeavesTheRuleInEveryOrder guards the copy-set rule the fix leaves
// alone: a member whose SEEDED bit for the pair is clear is not a holder, so committed down it
// leaves the rule and the pair opens, marked degraded, whichever epoch committed it down.
func TestADownCopyWithoutTheBitLeavesTheRuleInEveryOrder(t *testing.T) {
	for name, epochs := range bug1194Orders() {
		t.Run(name, func(t *testing.T) {
			for i := range epochs {
				epochs[i].bits = []string{"V"}
			}
			node, slot := bug1194Fed(t, epochs...)
			node.link.silent["S"] = true
			target, err := node.h.Target(context.Background(), slot, u33DB, uint64(len(epochs)-1))
			if err != nil || !target.Zero() {
				t.Fatalf("with S down and holding no bit: target %s, error %v; want V's own 0:0", target, err)
			}
			if !node.h.Degraded(slot, u33DB) {
				t.Fatal("the pair opened without the down copy and is not marked degraded")
			}
		})
	}
}

// TestAWaitedStandInThatIsReplacedOpensThePairDegraded: the operator's way out. replace-node
// commits the down stand-in joining again and clears its bits: it comes back as a new life that
// holds nothing, so the pair opens, and it must be marked degraded and announced, in both orders.
// Before the fix the pair opened unmarked with no log line when S went down after the activation.
func TestAWaitedStandInThatIsReplacedOpensThePairDegraded(t *testing.T) {
	both := []string{"V", "S"}
	replaced := bug1194Epoch{v: bug1194Active, s: bug1194Joining, x: bug1194Active, bits: []string{"V"}}
	for name, epochs := range map[string][]bug1194Epoch{
		"down after the activation": {
			{v: bug1194Joining, s: bug1194Active, x: bug1194Active, bits: both},
			{v: bug1194Active, s: bug1194Active, x: bug1194Active, bits: both},
			{v: bug1194Active, s: bug1194Down, x: bug1194Active, bits: both},
			replaced,
		},
		"down before the activation": {
			{v: bug1194Joining, s: bug1194Active, x: bug1194Active, bits: both},
			{v: bug1194Joining, s: bug1194Down, x: bug1194Active, bits: both},
			{v: bug1194Active, s: bug1194Down, x: bug1194Active, bits: both},
			replaced,
		},
		"live and silent, then joining again": {
			{v: bug1194Joining, s: bug1194Active, x: bug1194Active, bits: both},
			{v: bug1194Active, s: bug1194Active, x: bug1194Active, bits: both},
			replaced,
		},
	} {
		t.Run(name, func(t *testing.T) {
			logged := bug1194Logged(t)
			node, slot := bug1194Fed(t, epochs...)
			node.link.silent["S"] = true
			target, err := node.h.Target(context.Background(), slot, u33DB, uint64(len(epochs)-1))
			if err != nil || !target.Zero() {
				t.Fatalf("once S is replaced: target %s, error %v; want V's own 0:0", target, err)
			}
			if !node.h.Degraded(slot, u33DB) {
				t.Fatal("the pair opened without what the replaced stand-in held and is not marked degraded")
			}
			if !strings.Contains(logged.String(), "opens without S") {
				t.Errorf("the open without the replaced stand-in is not announced: %s", logged.String())
			}
		})
	}
}

// TestAWaitedStandInThatIsRemovedOpensThePairDegraded: remove-node is the other operator's way
// out. A removed member never answers again, so a hold that still listed it as a live copy would
// never end; before the fix it did, when the node was fed the removal without the down epoch
// before it.
func TestAWaitedStandInThatIsRemovedOpensThePairDegraded(t *testing.T) {
	both := []string{"V", "S"}
	removed := bug1194Epoch{v: bug1194Active, s: cluster.MemberRemoved, x: bug1194Active, bits: both}
	for name, epochs := range map[string][]bug1194Epoch{
		"down, then removed": {
			{v: bug1194Joining, s: bug1194Active, x: bug1194Active, bits: both},
			{v: bug1194Active, s: bug1194Active, x: bug1194Active, bits: both},
			{v: bug1194Active, s: bug1194Down, x: bug1194Active, bits: both},
			removed,
		},
		"live and silent, then removed": {
			{v: bug1194Joining, s: bug1194Active, x: bug1194Active, bits: both},
			{v: bug1194Active, s: bug1194Active, x: bug1194Active, bits: both},
			removed,
		},
	} {
		t.Run(name, func(t *testing.T) {
			logged := bug1194Logged(t)
			node, slot := bug1194Fed(t, epochs...)
			node.link.silent["S"] = true
			target, err := node.h.Target(context.Background(), slot, u33DB, uint64(len(epochs)-1))
			if err != nil || !target.Zero() {
				t.Fatalf("once S is removed: target %s, error %v; want V's own 0:0", target, err)
			}
			if !node.h.Degraded(slot, u33DB) {
				t.Fatal("the pair opened without the removed stand-in and is not marked degraded")
			}
			if !strings.Contains(logged.String(), "opens without S") {
				t.Errorf("the open without the removed stand-in is not announced: %s", logged.String())
			}
		})
	}
}

// bug1194Displaced is V at replication factor rf, awaiting a pair whose copies were A (the owner)
// and B while V was joining. V's activation makes the copy set start with V and A and leaves B
// out, holding its bit. bDownAt is the epoch that commits B down: 2 is V's activation itself (B
// went down while V was joining), 3 a further epoch after V's hold opened.
func bug1194Displaced(t *testing.T, rf int32, bDownAt int64) (*u33Node, uint16, uint64) {
	t.Helper()
	members := func(v, b cluster.MemberState) []cluster.Member {
		out := []cluster.Member{u33Member("V", v), u33Member("A", cluster.MemberActive), u33Member("B", b)}
		if rf == 3 {
			out = append(out, u33Member("C", cluster.MemberActive))
		}
		return out
	}
	order := []string{"V", "A", "B"}
	if rf == 3 {
		order = []string{"V", "A", "C", "B"}
	}
	slot := bug0834RankedSlot(t, u33State(2, rf, members(cluster.MemberActive, cluster.MemberActive)), order...)
	seeded := func(state cluster.ClusterState) cluster.ClusterState {
		state.SeedBitmaps = bug0834Seeded(t, slot, "V", "A", "B", "C")
		state.Settings.DeadMs = 600000
		return state
	}
	bAt := func(epoch int64) cluster.MemberState {
		if epoch >= bDownAt {
			return cluster.MemberDown
		}
		return cluster.MemberActive
	}
	node := newU33Node("V")
	node.h.OnEpoch(seeded(u33State(1, rf, members(cluster.MemberJoining, cluster.MemberActive))))
	node.clock.set(0)
	node.h.OnEpoch(seeded(u33State(2, rf, members(cluster.MemberActive, bAt(2)))))
	node.link.silent["B"] = true
	if bDownAt <= 2 {
		return node, slot, 1
	}
	node.h.OnEpoch(seeded(u33State(3, rf, members(cluster.MemberActive, bAt(3)))))
	return node, slot, 2
}

// TestADownDisplacedCopyDoesNotHoldWhenTheOldOwnerAnsweredReady: at replication factor 2 and 3
// the old owner A ordered every write B could hold, so when A is live and answers as a ready
// copy, B committed down keeps nothing only it has and the pair opens on A's position. Holding it
// until B is declared dead would trade ten minutes of the slot for nothing.
func TestADownDisplacedCopyDoesNotHoldWhenTheOldOwnerAnsweredReady(t *testing.T) {
	held := cluster.Position{Epoch: 1, Seq: 5}
	for _, rf := range []int32{2, 3} {
		for name, bDownAt := range map[string]int64{"down before the activation": 2, "down after the activation": 3} {
			t.Run(fmt.Sprintf("rf%d, %s", rf, name), func(t *testing.T) {
				node, slot, from := bug1194Displaced(t, rf, bDownAt)
				node.link.replies["A"] = PositionReply{State: PositionStateReady, AppliedPos: held}
				node.link.replies["C"] = PositionReply{State: PositionStateReady, AppliedPos: held}
				target, err := node.h.Target(context.Background(), slot, u33DB, from)
				if err != nil || target != held {
					t.Fatalf("replication factor %d, old owner ready at %s, displaced copy down: target %s, error %v; want the old owner's position", rf, held, target, err)
				}
			})
		}
	}
}

// TestADownDisplacedCopyKeepsTheHoldWhenTheOldOwnerAnsweredEvidenceOnly: the other arm. An old
// owner that answers retired gives evidence of what it holds and vouches for nothing: its own
// hold may never have had what a copy it waited for holds (BUG-0926). Then B may be the only
// member with an acknowledged write, and committed down it keeps the hold.
func TestADownDisplacedCopyKeepsTheHoldWhenTheOldOwnerAnsweredEvidenceOnly(t *testing.T) {
	held := cluster.Position{Epoch: 1, Seq: 5}
	for _, rf := range []int32{2, 3} {
		for name, bDownAt := range map[string]int64{"down before the activation": 2, "down after the activation": 3} {
			t.Run(fmt.Sprintf("rf%d, %s", rf, name), func(t *testing.T) {
				node, slot, from := bug1194Displaced(t, rf, bDownAt)
				node.link.replies["A"] = PositionReply{State: PositionStateRetired, AppliedPos: held}
				node.link.replies["C"] = PositionReply{State: PositionStateReady, AppliedPos: held}
				target, err := node.h.Target(context.Background(), slot, u33DB, from)
				if err == nil {
					t.Fatalf("replication factor %d: the pair took target %s although the old owner answered evidence only and the displaced copy B is down", rf, target)
				}
				for _, words := range []string{"waits for B", "it is down", "declared dead"} {
					if !strings.Contains(err.Error(), words) {
						t.Errorf("the hold %q does not say %q", err, words)
					}
				}
			})
		}
	}
}
