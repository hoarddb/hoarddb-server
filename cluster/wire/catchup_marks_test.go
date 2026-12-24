package wire

import (
	"context"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// marksState is a two-member state (n1 this node, n2 the other) with one database at id 3.
func marksState(seq int64, self cluster.MemberState, liveSince int64) cluster.ClusterState {
	return cluster.ClusterState{
		Epoch: seq, StateSeq: seq, NextDatabaseID: 4,
		Members: []cluster.Member{
			{ID: "n1", State: self, Incarnation: 1, LiveSinceEpoch: liveSince},
			{ID: "n2", State: cluster.MemberActive, Incarnation: 1, LiveSinceEpoch: 1},
		},
		Databases: []cluster.Database{{Name: "app", ID: 3, RF: 2}},
	}
}

func marksCurrent(rep *Replicator, slot uint16, db uint64) {
	rep.mu.Lock()
	rep.current[pairKey{slot, db}] = struct{}{}
	rep.mu.Unlock()
}

// TestCurrentMarksAreDroppedWhenThisNodeIsCommittedDown: a node that sees its own row committed
// down, and again when it comes back live, drops every current mark, raises suspectBelow to the
// database it was at, and offers every copy pair to the catch-up queue again. A jump over epochs
// that changed its own live_since_epoch does the same. Below the feature's level the current
// marks used to survive a partition, so status could read 0 pairs behind on a node that came
// back behind.
func TestCurrentMarksAreDroppedWhenThisNodeIsCommittedDown(t *testing.T) {
	copyNode := newU32Node(t, "n1", nil)
	node := &Node{cfg: NodeConfig{NodeID: "n1"}, cl: &clusterParts{repl: copyNode.rep}}

	// The first applied state is the baseline: no transition and no raise beyond boot's.
	node.observeOwnRow(marksState(4, cluster.MemberActive, 1))
	marksCurrent(copyNode.rep, 5, 3)
	node.observeOwnRow(marksState(5, cluster.MemberDown, 1))
	if copyNode.rep.IsCurrent(5, 3) {
		t.Fatal("a current mark survived this node's own committed down")
	}

	// The return from down: marks from before the down are gone, suspectBelow covers every
	// database that existed then, and the pair is not vouched until it is current or caught up.
	marksCurrent(copyNode.rep, 5, 3)
	node.observeOwnRow(marksState(6, cluster.MemberActive, 6))
	if copyNode.rep.IsCurrent(5, 3) {
		t.Fatal("a current mark survived this node's return from down")
	}
	if got := node.cl.suspectBelow.Load(); got <= 3 {
		t.Fatalf("suspectBelow after the return is %d, want above database 3", got)
	}

	// A jump over epochs whose own live_since_epoch changed counts as a return too.
	marksCurrent(copyNode.rep, 5, 3)
	jump := marksState(12, cluster.MemberActive, 12)
	jump.NextDatabaseID = 5
	node.observeOwnRow(jump)
	if copyNode.rep.IsCurrent(5, 3) {
		t.Fatal("a current mark survived a jump over epochs that changed this node's live_since_epoch")
	}
	if got := node.cl.suspectBelow.Load(); got != 5 {
		t.Fatalf("suspectBelow after the jump is %d, want 5 (the next free database id)", got)
	}
}

// TestVouchesReadsTheCurrentMarkAndSuspectBelow: this node's own record vouches when the pair is
// current, or when it is not queued for a catch-up and its database is at or above suspectBelow or
// the node has been caught up since. A pair queued for a catch-up is not vouched without its mark.
func TestVouchesReadsTheCurrentMarkAndSuspectBelow(t *testing.T) {
	copyNode := newU32Node(t, "n1", nil)
	rep := copyNode.rep
	facts := VouchFacts{SuspectBelow: 4}
	if rep.Vouches(5, 3, facts) {
		t.Fatal("an unproved pair in a database below suspectBelow vouched")
	}
	if !rep.Vouches(5, 3, VouchFacts{SuspectBelow: 4, CaughtUpSince: true}) {
		t.Fatal("a pair whose node has been caught up since did not vouch on having been caught up")
	}
	if rep.Vouches(5, 3, VouchFacts{SuspectBelow: 4, CaughtUpSince: true, QueuedForCatchUp: true}) {
		t.Fatal("a pair queued for a catch-up vouched without its current mark")
	}
	if !rep.Vouches(5, 4, VouchFacts{SuspectBelow: 4}) {
		t.Fatal("a pair in a database created after suspectBelow was raised did not vouch on its database being newer than the mark")
	}
	marksCurrent(rep, 5, 3)
	if !rep.Vouches(5, 3, VouchFacts{SuspectBelow: 4, QueuedForCatchUp: true}) {
		t.Fatal("a current pair did not vouch on its current mark, though it is queued for a catch-up")
	}
}

// l4CopyNode builds a two-member state where n2 copies slot u32Slot of database u32DB with
// "owner" first, and a replicator whose catch-up source is Node.catchUpSourceVia over a link that
// answers owner's position with reply.
func l4CopyNode(t *testing.T, reply PositionReply) (*u32Node, uint16) {
	t.Helper()
	state := cluster.ClusterState{
		Epoch: int64(u32Epoch), StateSeq: 7, NextDatabaseID: int64(u32DB) + 1,
		Members: []cluster.Member{
			{ID: "owner", State: cluster.MemberActive, Incarnation: 1, LiveSinceEpoch: 1},
			{ID: "copy", State: cluster.MemberActive, Incarnation: 1, LiveSinceEpoch: 1},
		},
		Databases: []cluster.Database{{Name: "app", ID: int64(u32DB), RF: 2}},
	}
	link := newU33Link()
	link.replies["owner"] = reply
	var node *Node
	copyNode := newU32Node(t, "copy", func(cfg *ReplicatorConfig) {
		cfg.Owner = func(uint16, uint64) (string, bool) { return "owner", true }
		cfg.Copies = func(uint16, uint64) []string { return []string{"owner"} }
		cfg.CatchUpSource = func(slot uint16, db uint64, _ PairPositions) (string, error) {
			return node.catchUpSourceVia(link, slot, db)
		}
	})
	node = &Node{
		cfg: NodeConfig{NodeID: "copy"}, topology: NewClusterTopology("copy", c5Source{state: state}),
		handoff: &Handoff{}, pairs: copyNode.pairs, cl: &clusterParts{ctx: context.Background()},
	}
	slot := uint16(0)
	for s := uint16(0); s < 8192; s++ {
		if owner, ok := node.ownerOf(s, u32DB); ok && owner == "owner" {
			slot = s
			break
		}
	}
	u33SetApplied(copyNode.pairs, slot, u32DB, u32Pos(u32Epoch, 4))
	return copyNode, slot
}

// TestACopyIsNotMarkedCurrentAgainstAnOwnerThatIsWaiting: a copy whose catch-up finds no source
// beyond itself is marked current only when its owner answered as a ready copy. An owner that is
// itself waiting answers retired; marking the pair current then would vouch for what neither of
// them has. An owner that answers ready at the same position still lets the copy count as
// current.
func TestACopyIsNotMarkedCurrentAgainstAnOwnerThatIsWaiting(t *testing.T) {
	own := u32Pos(u32Epoch, 4)
	copyNode, slot := l4CopyNode(t, PositionReply{State: PositionStateRetired, AppliedPos: own})
	if err := copyNode.rep.CatchUpAsCopy(context.Background(), slot, u32DB); err != nil {
		t.Fatalf("a copy's catch-up against a waiting owner: %v", err)
	}
	if copyNode.rep.IsCurrent(slot, u32DB) {
		t.Fatal("a copy marked its pair current against an owner that answered retired")
	}

	copyNode, slot = l4CopyNode(t, PositionReply{State: PositionStateReady, AppliedPos: own})
	if err := copyNode.rep.CatchUpAsCopy(context.Background(), slot, u32DB); err != nil {
		t.Fatalf("a copy's catch-up against a ready owner: %v", err)
	}
	if !copyNode.rep.IsCurrent(slot, u32DB) {
		t.Fatal("a copy whose owner answered ready at the same position was not marked current")
	}
}

// TestAReturnedCopyWithNoRecordIsBehindUntilItHasReadItsOwner: a copy pair with no record on
// this node, whose owner wrote its first records while this node was down, must be offered to
// the catch-up queue when the node returns and must not read caught up until it has read those
// records from its owner.
func TestAReturnedCopyWithNoRecordIsBehindUntilItHasReadItsOwner(t *testing.T) {
	down := cluster.ClusterState{
		Epoch: int64(u32Epoch) - 1, StateSeq: 6, NextDatabaseID: int64(u32DB) + 1,
		Members: []cluster.Member{
			{ID: "owner", State: cluster.MemberActive, Incarnation: 1, LiveSinceEpoch: 1},
			{ID: "copy", State: cluster.MemberDown, Incarnation: 1, LiveSinceEpoch: 1, DownSinceEpoch: int64(u32Epoch) - 1},
		},
		Databases: []cluster.Database{{Name: "app", ID: int64(u32DB), RF: 2}},
	}
	state := cluster.ClusterState{
		Epoch: int64(u32Epoch), StateSeq: 7, NextDatabaseID: int64(u32DB) + 1,
		Members: []cluster.Member{
			{ID: "owner", State: cluster.MemberActive, Incarnation: 1, LiveSinceEpoch: 1},
			{ID: "copy", State: cluster.MemberActive, Incarnation: 1, LiveSinceEpoch: int64(u32Epoch)},
		},
		Databases: []cluster.Database{{Name: "app", ID: int64(u32DB), RF: 2}},
	}
	table := cluster.BuildTable(state)
	slot := uint16(0)
	for s := uint16(0); s < 8192; s++ {
		if ownerID, ok := table.OwnerID(s, 2); ok && ownerID == "owner" {
			slot = s
			break
		}
	}
	owner := newU32Node(t, "owner", nil)
	owner.ownAppend(slot, u32Pos(u32Epoch, 1), cluster.Position{})
	owner.ownAppend(slot, u32Pos(u32Epoch, 2), cluster.Position{})

	copyNode := newU32Node(t, "copy", func(cfg *ReplicatorConfig) {
		cfg.Owner = func(uint16, uint64) (string, bool) { return "owner", true }
		cfg.Copies = func(uint16, uint64) []string { return []string{"owner"} }
		cfg.CatchUpSource = func(uint16, uint64, PairPositions) (string, error) { return "owner", nil }
	})
	copyNode.link.source = owner.rep

	recon := NewReconciler(Config{
		NodeID: "copy", Store: copyNode.kv, Clock: &reconClock{at: time.Unix(1_700_000_000, 0)},
		State: stateFn(func() cluster.ClusterState { return state }), Sink: &recordingSink{}, Pairs: copyNode.pairs,
		Current: func(slot uint16, db uint64) bool { return copyNode.rep.IsCurrent(slot, db) },
	})
	if err := recon.LoadRecords(); err != nil {
		t.Fatalf("LoadRecords: %v", err)
	}
	parts := newSeedPartsFor(recon, state, "copy")
	ctx, cancel := context.WithCancel(context.Background())
	node := &Node{
		cfg: NodeConfig{NodeID: "copy"}, topology: NewClusterTopology("copy", c5Source{state: state}),
		handoff: &Handoff{}, pairs: copyNode.pairs,
		cl: &clusterParts{ctx: ctx, repl: copyNode.rep},
	}
	node.cl.seeding.Store(parts)
	node.cl.catchUps = node.newCatchUpQueue()
	node.observeOwnRow(down)
	node.observeOwnRow(state)
	cancel()
	if node.cl.catchUps.Behind() == 0 {
		t.Fatal("a returned copy with no record of the pair read caught up before it had read its owner")
	}
	node.cl.catchUps.mu.Lock()
	_, queued := node.cl.catchUps.entries[pairKey{slot, u32DB}]
	node.cl.catchUps.mu.Unlock()
	if !queued {
		t.Fatal("the returned copy's recordless pair was not offered to the catch-up queue")
	}
	if copyNode.rep.IsCurrent(slot, u32DB) || !copyNode.pairs.Snapshot(slot, u32DB).AppliedPos.Zero() {
		t.Fatalf("a returned copy with no record was caught up before it had read its owner: applied %s, current %v",
			copyNode.pairs.Snapshot(slot, u32DB).AppliedPos, copyNode.rep.IsCurrent(slot, u32DB))
	}
	if err := copyNode.rep.CatchUpAsCopy(context.Background(), slot, u32DB); err != nil {
		t.Fatalf("the returned copy's catch-up from its owner: %v", err)
	}
	if got := copyNode.pairs.Snapshot(slot, u32DB).AppliedPos; got != u32Pos(u32Epoch, 2) {
		t.Fatalf("the returned copy applied %s, want the owner's tail %s", got, u32Pos(u32Epoch, 2))
	}
	if !copyNode.rep.IsCurrent(slot, u32DB) {
		t.Fatal("the returned copy was not current after reading its owner's tail")
	}
}
