package server

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/ring"
	"github.com/hoarddb/hoarddb-server/transport"
)

// A write's ownership was read twice around the join fence, so a
// membership adopted between the two reads let a write past the fence of a
// bucket its node holds no copy of.

// bucketNamed returns the first name of the form prefix%03d for which want
// holds, or fails the test.
func bucketNamed(t *testing.T, prefix string, want func(name string) bool) string {
	t.Helper()
	if name, found := findBucketName(prefix, want); found {
		return name
	}
	t.Fatalf("setup: no bucket name of the form %s000 satisfies the test's placement", prefix)
	return ""
}

// findBucketName is bucketNamed's search, reporting a miss instead of failing.
// A name's placement is that of its partition (ring.PartitionCount of them),
// and 2000 names of one prefix reach nearly all: a miss means the ring has no
// partition the test wants, which no longer search changes.
func findBucketName(prefix string, want func(name string) bool) (string, bool) {
	for i := 0; i < 2000; i++ {
		if name := fmt.Sprintf("%s%03d", prefix, i); want(name) {
			return name, true
		}
	}
	return "", false
}

func ownerOn(r *ring.Ring, name string) string {
	owner, err := r.Owner(placementOf(testDatabase, name).encoded)
	if err != nil {
		return ""
	}
	return owner.ID
}

// frameOn sends a request to a node that is not one of tc.nodes (a joiner)
// and returns its answer.
func (tc *testCluster) frameOn(node *testNode, op transport.Opcode, req any) *transport.Frame {
	tc.t.Helper()
	payload, err := bson.Marshal(req)
	if err != nil {
		tc.t.Fatalf("marshal %s: %v", op, err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	frame, err := node.client.SendRequest(ctx, op, payload)
	if err != nil {
		tc.t.Fatalf("send %s to %s: %v", op, node.addr, err)
	}
	return frame
}
