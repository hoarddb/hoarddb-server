package wire

import (
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
)

// The checks before the first removal (BUG-0829). Between the cheap refusals and the sample an attempt
// can stall, and a seed or a membership move that starts in that time is seen only by the cheap
// refusals. So the attempt runs the cheap refusals again, as a whole, after the store sync and before it
// removes anything, and says the same sentence the first run would have said.

// cutGiveAwaySlot makes the node's routing table rank another member first for every slot that member
// wins, as after a join activated it, and returns the function that puts the view back. The committed
// state is unchanged, so only the given-away rule reads the move. It runs on the attempt's goroutine, so it
// does not fail the test: when no held slot of db moves, the view stays and the try is not reached.
func cutGiveAwaySlot(node *Node, db uint64) (restore func()) {
	held := node.topology.view.Load()
	moved := *held
	state := node.raft.State()
	state.Members = append(state.Members, cluster.Member{ID: "zz-new-owner", State: cluster.MemberActive})
	moved.table = cluster.BuildTable(state)
	info, known := held.byID[db]
	if !known {
		return func() {}
	}
	for _, slot := range cutHeldWithCursor(node, db) {
		if copies := moved.table.Copies(slot, info.info.RF); len(copies) > 0 && copies[0].ID != node.cfg.NodeID {
			node.topology.view.Store(&moved)
			return func() { node.topology.view.Store(held) }
		}
	}
	return func() {}
}

// cutOpenSendingHold opens a sending hold on the first held pair of db with a log cursor, as the handoff does
// for a slot whose new owner is brought level from this node's log, and returns the function that puts the
// handoff's entry for that pair back.
func cutOpenSendingHold(node *Node, db uint64) (restore func()) {
	key := pairKey{cutHeldWithCursor(node, db)[0], db}
	h := node.handoff
	h.mu.Lock()
	defer h.mu.Unlock()
	held := h.pairs[key]
	h.pairs[key] = &handoffPair{barrier: machine.BarrierPair{Hold: machine.HoldSending}, rf: 1}
	return func() {
		h.mu.Lock()
		defer h.mu.Unlock()
		if held == nil {
			delete(h.pairs, key)
			return
		}
		h.pairs[key] = held
	}
}

// TestTheChecksBeforeTheFirstRemovalAreTheCheapRefusals parks an attempt after its store sync, makes one
// cheap refusal true, and lets it go on: nothing is removed and the refusal is the sentence the cheap
// refusals give at that moment. [BREAK: step 7 calls only the member-down, moving and handover rules]
func TestTheChecksBeforeTheFirstRemovalAreTheCheapRefusals(t *testing.T) {
	arms := []struct {
		name string
		// makeTrue runs at stage synced; it makes one rule true and returns how to undo it.
		makeTrue func(t *testing.T, node *Node, db uint64) (undo func())
		// sentence, when set, is how the refusal must begin, read from the rule's text and not from the
		// cheap refusals of the moment: a rule dropped from them would make both sides empty.
		sentence string
	}{
		{"a held pair's record is seeding", func(t *testing.T, node *Node, db uint64) func() {
			slot := cutHeldWithCursor(node, db)[0]
			cutSetRecordState(t, node, slot, db, machine.SeedSeeding)
			return func() { cutSetRecordState(t, node, slot, db, machine.SeedReady) }
		}, ""},
		{"a held pair's record is retired", func(t *testing.T, node *Node, db uint64) func() {
			slot := cutHeldWithCursor(node, db)[0]
			cutSetRecordState(t, node, slot, db, machine.SeedRetired)
			return func() { cutSetRecordState(t, node, slot, db, machine.SeedReady) }
		}, ""},
		{"a ready record of a slot outside the copy set", func(t *testing.T, node *Node, db uint64) func() {
			return cutGiveAwaySlot(node, db)
		}, ""},
		{"an open seed", func(t *testing.T, node *Node, _ uint64) func() {
			return cutOpenSeed(t, node)
		}, ""},
		// The handover rule on its own: every ready record stays in its copy set, so the given-away rule,
		// which follows the handover rule in the cheap refusals, cannot answer for it.
		// [BREAK: drop the handover rule from the cheap refusals]
		{"a slot this node hands over", func(t *testing.T, node *Node, db uint64) func() {
			return cutOpenSendingHold(node, db)
		}, "log cut: not run. This node is handing "},
	}
	for _, arm := range arms {
		t.Run(arm.name, func(t *testing.T) {
			// A node whose table moved releases the pairs it gave away by itself, and can do so before the
			// check reads them; such a try proves nothing and is made again on a fresh node.
			for try := 1; ; try++ {
				if cutChecksTry(t, arm.makeTrue, arm.sentence) {
					return
				}
				if try == 3 {
					t.Fatal("SCENARIO NOT REACHED: in 3 tries the node let the rule go false before the attempt's checks read it")
				}
				t.Logf("try %d: the node let the rule go false before the attempt's checks read it; trying again", try)
			}
		})
	}
}

// cutChecksTry is one try of TestTheChecksBeforeTheFirstRemovalAreTheCheapRefusals on a fresh node. It
// reports false when the rule was false again by the time the attempt's checks read it.
func cutChecksTry(t *testing.T, makeTrue func(t *testing.T, node *Node, db uint64) (undo func()), sentence string) bool {
	t.Helper()
	node, dir, db := cutClusterNode(t)
	if refusal := node.cheapRefusal(); refusal != "" {
		t.Fatalf("SCENARIO NOT REACHED: the node refuses before the rule is made true: %q", refusal)
	}
	before := cutLogFiles(t, dir)
	var want string
	var undo func()
	cutOnStage(t, func(n *Node, stage cutStage) {
		if stage != cutSynced || undo != nil {
			return
		}
		undo = makeTrue(t, n, db)
		want = n.cheapRefusal()
	})

	outcome := cutAttempt(t, node)
	if undo == nil {
		t.Fatal("SCENARIO NOT REACHED: the attempt did not reach the store sync")
	}
	atLogCut.Store(nil)
	if sentence != "" {
		want = sentence
	} else if want == "" || outcome.Refusal == "" && node.cheapRefusal() == "" {
		undo()
		return false
	}
	// The sentence up to its count: a node whose table moved goes on retiring and releasing the pairs it
	// gave away while the attempt runs, so the number beside the named slot can change.
	if head := cutSentenceHead(want); !strings.HasPrefix(outcome.Refusal, head) {
		t.Errorf("an attempt released after the rule became true gave:\n got %q\nwant %q", outcome.Refusal, want)
	}
	cutRequireUntouched(t, dir, before, outcome)

	undo()
	if again := cutAttempt(t, node); again.Removed == 0 || !again.Done {
		t.Fatalf("with the rule false again the attempt = %+v, want segments removed", again)
	}
	return true
}

// cutSentenceHead is a refusal up to the parenthesis that counts the other pairs, or the whole of it.
func cutSentenceHead(refusal string) string {
	if at := strings.Index(refusal, " (and "); at >= 0 {
		return refusal[:at]
	}
	return refusal
}
