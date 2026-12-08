package server

import (
	"context"
	"errors"
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/transport"
)

// These tests pin what a Server with no Cluster does — every reachable start,
// the ring included: the old replicated mode is refused at Validate and at
// newService's guard, so `s.cluster` is always nil. They exist for the shared
// files that carried a `s.cluster` branch for that mode (manage.go,
// catalog.go, dispatch.go's node listing, fence.go): the branch goes and the
// answers stay.

// TestRingNodeNamesNoHolderForABucketItDoesNotHold: a node with no cluster is
// not a ring node that misrouted a read. The plain "not found" is the answer,
// and it must not become the old mode's "this node is not a holder" sentence
// with another node to connect to.
func TestRingNodeNamesNoHolderForABucketItDoesNotHold(t *testing.T) {
	s := newTestServer(t)

	if err := s.missingBucketErr("app", "absent"); !errors.Is(err, ErrBucketNotFound) {
		t.Errorf("missingBucketErr = %v; want a bucket-not-found error", err)
	}
}

// TestRingNodeCountsTheBucketsItHolds: the database listing counts what this
// node holds. An owned count was a cluster member narrowing its part of a
// merged listing and went with the mode, so the count is the held count.
func TestRingNodeCountsTheBucketsItHolds(t *testing.T) {
	s := newTestServer(t)
	if resp, err := s.CreateDatabase("app"); err != nil || !resp.Success {
		t.Fatalf("CreateDatabase = %+v, %v", resp, err)
	}
	for _, name := range []string{"users", "orders"} {
		if resp := createPlacementBucket(t, s, name, BucketTypeHash, ""); resp == nil || !resp.Success {
			t.Fatalf("CreateBucket(%q) = %+v", name, resp)
		}
	}

	listing, err := s.ListDatabases(ListDatabasesRequest{})
	if err != nil {
		t.Fatalf("ListDatabases: %v", err)
	}
	if len(listing.Databases) != 1 || listing.Databases[0].Name != "app" || listing.Databases[0].BucketCount != 2 {
		t.Fatalf("ListDatabases = %+v; want app with 2 buckets", listing.Databases)
	}

	db := s.serverDataAccessor().getDB("app")
	if db == nil {
		t.Fatal("no database app after creating two buckets in it")
	}
	if count := s.bucketCountOf(db); count != 2 {
		t.Errorf("bucketCountOf = %d; want the 2 buckets this node holds", count)
	}
}

// TestRingNodeCreatesAndDropsABucketWithoutClusterState: the bucket's own
// record is what survives a create and a drop. Recording its replication
// factor is the old mode's per-bucket bookkeeping, so a node with no cluster
// keeps no such state and must not need any to drop the bucket.
func TestRingNodeCreatesAndDropsABucketWithoutClusterState(t *testing.T) {
	s := newTestServer(t)
	if resp, err := s.CreateDatabase("app"); err != nil || !resp.Success {
		t.Fatalf("CreateDatabase = %+v, %v", resp, err)
	}
	createPlacementBucket(t, s, "users", BucketTypeHash, "")
	if resp, err := s.DeleteBucket(DeleteBucketRequest{Database: "app", Name: "users"}); err != nil || !resp.Success {
		t.Fatalf("DeleteBucket = %+v, %v", resp, err)
	}
}

// TestRingNodeListsItselfAsStandalone: the node listing is the standalone
// answer — no member count, no epoch, no schema-change report, no membership
// history — because the node holds no membership. The sort by node ID is the
// whole of the ordering it promises.
func TestRingNodeListsItselfAsStandalone(t *testing.T) {
	s := newTestServer(t)
	s.knownNodes["peer-b"] = &NodeInfo{NodeID: "peer-b", Addr: "192.0.2.2:7000", Status: "active"}
	s.knownNodes["peer-a"] = &NodeInfo{NodeID: "peer-a", Addr: "192.0.2.1:7000", Status: "active"}

	reply, err := handleListNodes(context.Background(), transport.NewFrame(transport.OpListNodes, nil), s)
	if err != nil {
		t.Fatalf("handleListNodes: %v", err)
	}
	var listing NodeListResponse
	if err := bson.Unmarshal(reply.Payload, &listing); err != nil {
		t.Fatalf("decoding the node listing: %v", err)
	}
	if !listing.Standalone {
		t.Error("Standalone = false on a node with no cluster")
	}
	if listing.MemberCount != 0 || listing.Epoch != 0 {
		t.Errorf("MemberCount, Epoch = %d, %d; want 0, 0 on a node with no membership", listing.MemberCount, listing.Epoch)
	}
	if listing.SchemaChanges != nil {
		t.Errorf("SchemaChanges = %+v; want none without a cluster", listing.SchemaChanges)
	}
	if len(listing.Nodes) != 2 || listing.Nodes[0].NodeID != "peer-a" || listing.Nodes[1].NodeID != "peer-b" {
		t.Errorf("Nodes = %+v; want peer-a then peer-b", listing.Nodes)
	}

	history, err := handleListNodes(context.Background(), requestFrame(t, transport.OpListNodes, NodeListRequest{History: true}), s)
	if err != nil {
		t.Fatalf("handleListNodes(history): %v", err)
	}
	listing = NodeListResponse{}
	if err := bson.Unmarshal(history.Payload, &listing); err != nil {
		t.Fatalf("decoding the history listing: %v", err)
	}
	if !listing.HistoryReported {
		t.Error("HistoryReported = false for a request that asked for it")
	}
	if len(listing.MembershipHistory) != 0 {
		t.Errorf("MembershipHistory = %+v; want none without a cluster", listing.MembershipHistory)
	}
}

// TestRingNodeAnswersAKeyedWriteAtItsOwnDoor: the write door of a node with no
// cluster is its own owner's door. It admits the write and answers the read,
// rather than asking a member door that a cluster node would ask.
func TestRingNodeAnswersAKeyedWriteAtItsOwnDoor(t *testing.T) {
	s := newTestServer(t)
	if resp, err := s.CreateDatabase("app"); err != nil || !resp.Success {
		t.Fatalf("CreateDatabase = %+v, %v", resp, err)
	}
	createPlacementBucket(t, s, "users", BucketTypeHash, "")

	put, err := s.fencedDispatch(context.Background(), requestFrame(t, transport.OpPut, InsertRequest{
		Database: "app", Bucket: "users", Key: "ada", Data: map[string]interface{}{"City": "Paris"},
	}))
	if err != nil {
		t.Fatalf("fencedDispatch(put): %v", err)
	}
	if put.Opcode == transport.OpError {
		t.Fatalf("a keyed write was refused at the door: %q", put.Payload)
	}

	get, err := s.fencedDispatch(context.Background(), requestFrame(t, transport.OpGet, FindRequest{
		Database: "app", Bucket: "users", Key: "ada",
	}))
	if err != nil {
		t.Fatalf("fencedDispatch(get): %v", err)
	}
	if get.Opcode == transport.OpError {
		t.Fatalf("a keyed read was refused at the door: %q", get.Payload)
	}
	var found FindResponse
	if err := bson.Unmarshal(get.Payload, &found); err != nil {
		t.Fatalf("decoding the read answer: %v", err)
	}
	if !found.Found {
		t.Error("the document written at this node's own door was not found there")
	}
}
