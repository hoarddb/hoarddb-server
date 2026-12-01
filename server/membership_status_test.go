package server

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/transport"
)

// statusMembershipOf asks node for its status and returns the membership it
// reports.
func statusMembershipOf(t *testing.T, tc *testCluster, node *testNode) string {
	t.Helper()
	frame := tc.frameOn(node, transport.OpHealthCheck, HealthRequest{})
	if frame.Opcode == transport.OpError {
		t.Fatalf("status through %s was refused: %s; it is served while a node waits for 'join'", node.addr, string(frame.Payload))
	}
	var health HealthResponse
	if err := bson.Unmarshal(frame.Payload, &health); err != nil {
		t.Fatalf("decoding %s's status: %v", node.addr, err)
	}
	return health.Membership
}

// TestStatusSaysWhetherTheNodeHasBeenAdded: status is where a node says it
// has not been added (confirmation pass §9.3): "not added yet" from a node
// started to join, "confirmed" once it has adopted the join, and nothing from
// a standalone server.
func TestStatusSaysWhetherTheNodeHasBeenAdded(t *testing.T) {
	tc := newTestCluster(t, 3, 3)
	defer tc.stop()
	ports := reserveNodePorts(t)
	newcomer := startJoinTarget(t, tc, ports, tc.token)
	if got := statusMembershipOf(t, tc, newcomer); got != MembershipNotAddedYet {
		t.Errorf("status of a node waiting for 'join' says membership %q, want %q", got, MembershipNotAddedYet)
	}
	if got := statusMembershipOf(t, tc, tc.nodes[0]); got != MembershipConfirmed {
		t.Errorf("status of a founder says membership %q, want %q", got, MembershipConfirmed)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := clusterOf(tc, 0).proposeJoin(ctx, ports.ringNode()); err != nil {
		t.Fatalf("proposeJoin: %v", err)
	}
	deadline := time.Now().Add(20 * time.Second)
	for statusMembershipOf(t, tc, newcomer) != MembershipConfirmed {
		if time.Now().After(deadline) {
			t.Fatalf("status of the newcomer never said %q after its join", MembershipConfirmed)
		}
		time.Sleep(50 * time.Millisecond)
	}

	health, err := newTestServer(t).HealthCheck()
	if err != nil {
		t.Fatalf("a standalone server's health check: %v", err)
	}
	if health.Membership != "" {
		t.Errorf("a standalone server reports membership %q; it has no member list to confirm", health.Membership)
	}
}

// TestTheClusterFixtureWaitsForConfirmation: newTestCluster hands back a
// cluster only when no node is still bootstrapped, so the first request of
// every cluster test is never answered "not added yet". Confirmation is held
// back for a few seconds by a seam: left alone it lands in the same gossip
// exchange that makes the nodes known to each other, and a fixture that waited
// only for that would pass by luck.
func TestTheClusterFixtureWaitsForConfirmation(t *testing.T) {
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseAll := func() { releaseOnce.Do(func() { close(release) }) }
	hold := func(string) { <-release }
	confirmMembershipHook.Store(&hold)
	defer confirmMembershipHook.Store(nil)
	defer releaseAll()
	time.AfterFunc(3*time.Second, releaseAll)

	tc := newTestCluster(t, 3, 3)
	defer tc.stop()
	for index := range tc.nodes {
		if clusterOf(tc, index).bootstrapped.Load() {
			t.Errorf("newTestCluster returned with node %d still bootstrapped", index+1)
		}
	}
}
