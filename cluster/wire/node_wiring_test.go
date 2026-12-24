package wire

import (
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// TestAnAppliedStateBeforeWiringDoesNotOfferCopyPairs: a state applied while the node is still
// wiring (Raft can apply before wire builds the catch-up queue and replicator) must not read the
// half-built cluster parts; the apply hook skips the copy-pair offer until wiring is done, so no applied
// state races the peer wiring or reaches a queue whose topology is not built.
func TestAnAppliedStateBeforeWiringDoesNotOfferCopyPairs(t *testing.T) {
	node := &Node{cfg: NodeConfig{NodeID: "n1"}, cl: &clusterParts{}}
	node.cl.unwired.Store(true)
	node.observeOwnRow(marksState(1, cluster.MemberDown, 1))
	node.cl.catchUps = newCatchUpQueue(catchUpQueueConfig{
		Workers: 1, StartsPerStep: 1, BackoffMin: time.Second, BackoffMax: time.Minute, Now: time.Now,
		Offer: func(pairKey) catchUpVerdict { return catchUpRun },
	})
	node.observeOwnRow(marksState(2, cluster.MemberActive, 2))
	if got := node.cl.catchUps.Stats().Offered; got != 0 {
		t.Fatalf("an applied return from down before wiring offered %d copy pairs, want none until wiring is done", got)
	}
}

// TestAReturnAppliedBeforeWiringOffersCopyPairsOnceWired: a restarted node replays its own down
// and return commits in OpenRaft, before peers() builds the catch-up queue. The return must not be
// consumed with no offer there: once wiring is done its copy pairs are offered, or a record-less
// copy pair, which no push gap ever reaches, stays behind. [BREAK: drop the return seen while
// unwired instead of keeping it for after wiring]
func TestAReturnAppliedBeforeWiringOffersCopyPairsOnceWired(t *testing.T) {
	node := &Node{cfg: NodeConfig{NodeID: "n1"}, cl: &clusterParts{}}
	node.cl.unwired.Store(true)
	node.observeOwnRow(marksState(1, cluster.MemberDown, 1))
	node.observeOwnRow(marksState(2, cluster.MemberActive, 2))
	node.cl.catchUps = newCatchUpQueue(catchUpQueueConfig{
		Workers: 1, StartsPerStep: 1, BackoffMin: time.Second, BackoffMax: time.Minute, Now: time.Now,
		Offer: func(pairKey) catchUpVerdict { return catchUpRun },
	})
	node.cl.unwired.Store(false)
	// The next applied state carries no edge of its own: same row, the next state_seq.
	node.observeOwnRow(marksState(3, cluster.MemberActive, 2))
	if got := node.cl.catchUps.Stats().Offered; got == 0 {
		t.Fatal("a return from down applied before wiring offered no copy pair after wiring; a record-less copy pair stays behind until a gap that never comes")
	}
}
