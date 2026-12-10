package harness_test

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster/harness"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
	"github.com/hoarddb/hoarddb-server/transport"
)

// showBucketsThrough pages `show buckets in database` through node's ring handler, the way a
// client connection would, and returns every name listed.
func showBucketsThrough(t *testing.T, c *harness.Cluster, node, database string, limit int32) []string {
	t.Helper()
	handler, err := wire.NewRingHandler(c.Node(node), batchNext, batchAllowAll{})
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	var cursor []byte
	// A node whose last majority round is a moment old refuses reads (NO_QUORUM) under -race; it is
	// not the behaviour under test, so the page is asked again.
	quorumDeadline := time.Now().Add(30 * time.Second)
	for range 50 {
		payload, err := wire.EncodeRingAdmin(wire.RingAdminRequest{Cmd: wire.AdminShowBuckets, Database: database, Limit: &limit, Cursor: cursor})
		if err != nil {
			t.Fatal(err)
		}
		frame, err := handler(proofCtx(t), transport.NewFrameWithID(transport.OpRingAdmin, [16]byte{7}, payload))
		if err != nil {
			t.Fatalf("show buckets through %s: %v", node, err)
		}
		if frame.Opcode != transport.OpRingReply && strings.Contains(string(frame.Payload), "cannot see a majority") && time.Now().Before(quorumDeadline) {
			// sleep-lint:allow spaces the re-asks of the page inside quorumDeadline; the reply, not the sleep, decides
			time.Sleep(300 * time.Millisecond)
			continue
		}
		if frame.Opcode != transport.OpRingReply {
			t.Fatalf("show buckets through %s answered %s %q, want RING_REPLY", node, frame.Opcode, frame.Payload)
		}
		reply, err := wire.DecodeRingAdminReply(frame.Payload)
		if err != nil {
			t.Fatal(err)
		}
		for _, listed := range reply.Buckets {
			names = append(names, listed.Name)
		}
		if !reply.More {
			slices.Sort(names)
			return names
		}
		cursor = reply.Cursor
	}
	t.Fatalf("show buckets through %s did not end in 50 pages", node)
	return nil
}

// TestShowBucketsListsEveryBucketThroughEveryNode is BUG-0765: a bucket's declaration is a
// document of the database's _buckets system bucket, placed by slot, so the node that was asked
// listed only the declarations in its own slots. Eight buckets over three owners must read the
// same eight names through every node, with a page size that forces several pages.
func TestShowBucketsListsEveryBucketThroughEveryNode(t *testing.T) {
	const database = "app"
	c := harness.NewCluster(t, 3, harness.Options{RaftTimeout: 400 * time.Millisecond})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	leader := c.Node(c.AwaitLeader(10 * time.Second))
	if _, err := leader.CreateDatabaseRF(ctx, database, 2); err != nil {
		t.Fatal(err)
	}
	c.AwaitConverged(10 * time.Second)
	var want []string
	for i := range 8 {
		name := fmt.Sprintf("Bucket%d", i)
		for range 20 {
			c.AwaitLeases(30 * time.Second)
			_, err := leader.CreateBucket(ctx, database, name, wire.Field{Name: "name", Type: "string"})
			if err == nil {
				break
			}
			if !strings.Contains(err.Error(), "lease") {
				t.Fatal(err)
			}
		}
		want = append(want, name)
	}
	slices.Sort(want)
	for _, node := range c.IDs() {
		for _, limit := range []int32{3, 100} {
			if got := showBucketsThrough(t, c, node, database, limit); !slices.Equal(got, want) {
				t.Errorf("show buckets in %s through %s at limit %d listed %v, want %v", database, node, limit, got, want)
			}
		}
	}
}
