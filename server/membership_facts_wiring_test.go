package server

import (
	"context"
	"fmt"
	"testing"
	"time"
)

// TestTheNodesMembershipFactsDoNotCopyTheClusterState: [admission review finding F3, the wiring
// half: cluster.Raft.MembershipView shares the committed slices
// (TestTheMembershipViewCopiesNothingAtAnyDatabaseCount), and the health answer is only as cheap as
// the call that reads it. cluster/wire.Node.MembershipFacts is what HealthCheck calls on every
// request, the unauthenticated /health and /ready probes included, so it must read the view and
// not Raft.State(): a state copy takes every seed bitmap, one allocation of 1 KiB per member per
// database. The cost of the facts must therefore not grow with the database count]. Red while
// Node.MembershipFacts builds its view from n.raft.State().
func TestTheNodesMembershipFactsDoNotCopyTheClusterState(t *testing.T) {
	const databases = 48
	qs := ringClusterService(t, ringClusterPeerPort(t), nil, nil)
	ringClusterStart(t, qs)
	node := qs.ringNode
	var facts string
	// The mean over many calls: the node's own goroutines allocate now and then, a state copy
	// allocates once per bitmap on every call.
	measure := func() float64 {
		return testing.AllocsPerRun(300, func() { facts = node.MembershipFacts() })
	}
	few := measure()

	for i := range databases {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		_, err := node.CreateDatabase(ctx, fmt.Sprintf("facts%d", i))
		cancel()
		if err != nil {
			t.Fatalf("creating database %d of %d: %v", i+1, databases, err)
		}
	}
	deadline := time.Now().Add(60 * time.Second)
	for len(node.State().SeedBitmaps) < databases {
		if time.Now().After(deadline) {
			t.Fatalf("the state holds %d seed bitmaps for %d new databases, and the test needs one for each: a state copy is told from the view by the bitmaps it copies", len(node.State().SeedBitmaps), databases)
		}
		time.Sleep(50 * time.Millisecond)
	}
	many := measure()
	if grew := many - few; grew > databases/4 {
		t.Errorf("reading the membership facts allocates %.0f times with %d more databases and %.0f without them: it copies the cluster state, and it runs on every unauthenticated health probe", many, databases, few)
	}
	health, err := qs.core.HealthCheck()
	if err != nil {
		t.Fatal(err)
	}
	if health.MembershipFacts == "" || health.MembershipFacts != facts {
		t.Errorf("health carries %q and the node's membership facts are %q", health.MembershipFacts, facts)
	}
}
