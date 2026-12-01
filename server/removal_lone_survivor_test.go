package server

import (
	"context"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/ring"
)

// TestTheLoneAnswerFollowsARemovalAndAJoin pins the invalidation of
// aloneAfterARemoval's stored answer (BUG-0630's per-request cost): it is
// asked before each membership change, so a stale answer would be what the
// next ask returns. Two members: not alone. Node 2 removed: alone, and the
// door answers as the owner. A member joined to the survivor: not alone, and
// its requests take the routed door again. Guard: never invalidate the stored
// answer, and the survivor still answers "not alone" after the removal.
func TestTheLoneAnswerFollowsARemovalAndAJoin(t *testing.T) {
	// The joined member is fabricated and never runs, so its join never
	// settles; the test is about the answer, not the freeze.
	switchJoinFreezeOff(t)
	tc := newTestCluster(t, 2, 1)
	t.Cleanup(tc.stop)
	survivor := clusterOf(tc, 0)
	if survivor.aloneAfterARemoval() {
		t.Fatal("a member of a two-node cluster answers alone after a removal")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if err := survivor.proposeRemoval(ctx, tc.addrs[1]); err != nil {
		t.Fatalf("removing node 2: %v", err)
	}
	if survivor.Enabled() || !survivor.aloneAfterARemoval() {
		t.Fatalf("after node 2's removal the survivor answers alone after a removal %v (enabled %v)", survivor.aloneAfterARemoval(), survivor.Enabled())
	}
	joined := fabricatedMemberAddr(t)
	if err := survivor.proposeJoin(ctx, ring.Node{ID: joined, Addr: joined}); err != nil {
		t.Fatalf("joining a member to the survivor: %v", err)
	}
	if !survivor.Enabled() {
		t.Fatal("setup: the survivor is not routed after the join")
	}
	if survivor.aloneAfterARemoval() {
		t.Error("after a member joined, the survivor still answers alone after a removal: its requests would take the one-member door")
	}
}
