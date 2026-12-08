package wire

import (
	"context"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/hashicorp/go-hclog"
	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// BUG-1040: a keyed request carries a bucket id, and a member looks the id up only in the
// databases its own committed view already holds. A member that has not applied the database
// row yet found nothing and answered PERMISSION_DENIED, the final refusal, although it was only
// behind. The fixture holds one member's apply of a database row with the node's own Raft apply
// seam (raftApplyGate, the one BUG-0760 uses) and sends a keyed request for a bucket of that
// database to it.

// holdApplyOf makes every Raft FSM opened after this call call reached and then block before it
// applies a command of kind, so the node's committed state stays behind its committed log. Only
// that kind is held; the commands before it apply, which is the production shape of the bug.
func holdApplyOf(t *testing.T, kind byte, reached chan<- struct{}) (release func()) {
	t.Helper()
	gate := make(chan struct{})
	var once sync.Once
	previous := raftApplyGate
	var signalled sync.Once
	raftApplyGate = func(held byte) {
		if previous != nil {
			previous(held)
		}
		if held != kind {
			return
		}
		signalled.Do(func() { close(reached) })
		<-gate
	}
	release = func() { once.Do(func() { close(gate) }) }
	t.Cleanup(func() { raftApplyGate = previous })
	return release
}

// openJoinedBehind reopens the cluster node in dir as a member that does not bootstrap, so the
// open does not wait for its log to be applied (as a member of three waits for a leader).
// release is registered after the node's Close so it runs before it: Close waits for the held
// apply.
func openJoinedBehind(t *testing.T, dir string, release func()) *Node {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	opened, err := OpenNode(ctx, NodeConfig{Dir: dir, NodeID: "s0", Cluster: &ClusterOptions{
		Listener: listener, InsecureTestOnly: true, Join: true, RaftLogger: hclog.NewNullLogger(), OnError: bug0760Errors.report,
	}})
	if err != nil {
		t.Fatalf("opening the node in %s with an apply held: %v", dir, err)
	}
	t.Cleanup(func() { _ = opened.Close() })
	t.Cleanup(release)
	return opened
}

// bug1040KeyedGet is the keyed request for b1 of Box in the named database.
func bug1040KeyedGet(t *testing.T, bucketID uint64) RingKeyedRequest {
	t.Helper()
	return RingKeyedRequest{Read: &RingRead{Class: RingClassGet, BucketID: bucketID, EncID: u66EncID(t, "b1")}}
}

// TestABucketBehindAnUnappliedDatabaseRowAnswersUnavailableNotDenied is acceptance criterion 1:
// one member's apply of a new database row is held while that database's bucket is committed, so
// a keyed request for the bucket must be refused with the transient code the driver retries, and
// must succeed once the row applies.
func TestABucketBehindAnUnappliedDatabaseRowAnswersUnavailableNotDenied(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	node := s0OpenClusterNode(t, dir, nil)
	dbID, err := node.CreateDatabaseRF(ctx, u30iDB, 1)
	if err != nil {
		t.Fatalf("CreateDatabaseRF %s: %v", u30iDB, err)
	}
	bucketID, err := node.CreateBucket(ctx, u30iDB, "Box", Field{Name: "Name", Type: "string"})
	if err != nil {
		t.Fatalf("CreateBucket Box in %s: %v", u30iDB, err)
	}
	if _, err := node.Insert(ctx, u30iDB, "Box", bson.D{{Key: "_id_", Value: "b1"}, {Key: "Name", Value: "one"}}); err != nil {
		t.Fatalf("Insert b1: %v", err)
	}
	if err := node.Close(); err != nil {
		t.Fatalf("closing the node before the held reopen: %v", err)
	}

	reached := make(chan struct{})
	release := holdApplyOf(t, cluster.CommandCreateDatabase, reached)
	behind := openJoinedBehind(t, dir, release)
	select {
	case <-reached:
	case <-time.After(30 * time.Second):
		t.Fatal("the restarted node did not reach the database row's apply within 30 s")
	}
	if _, named := behind.topology.DatabaseName(dbID); named {
		t.Fatalf("the fixture applied the database row of %s; the test needs it unapplied", u30iDB)
	}
	server := &ringServer{node: behind, authz: u70AllowAll{}}
	request := bug1040KeyedGet(t, bucketID)
	if _, err := server.admit(ctx, request); err == nil {
		t.Fatal("a keyed request for a bucket of a database this node has not applied was admitted")
	} else if code := bug0981Code(t, err); code != cluster.CodeUnavailable {
		t.Fatalf("a member behind on the bucket's database answered %v (%v), want UNAVAILABLE, the code the driver retries",
			code, err)
	}

	release()
	deadline := time.Now().Add(30 * time.Second)
	for {
		if _, named := behind.topology.DatabaseName(dbID); named {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the database row was not applied within 30 s of the hold ending")
		}
		time.Sleep(20 * time.Millisecond)
	}
	reply, err := server.serve(ctx, [16]byte{0x04, 0x10}, request)
	if err != nil {
		t.Fatalf("the same keyed request after the row applied: %v", err)
	}
	if reply.Found == nil || !*reply.Found || len(reply.Elements) != 1 {
		t.Fatalf("the get after the row applied answered found=%v elements=%d, want the document", reply.Found, len(reply.Elements))
	}
}

// TestACurrentMemberStillRefusesAnUnknownBucketID is acceptance criterion 2: the transient answer
// is only for a member that may be behind. A member that has applied every committed command and
// holds no database with the id still refuses it as PERMISSION_DENIED, at once.
func TestACurrentMemberStillRefusesAnUnknownBucketID(t *testing.T) {
	node := s0OpenClusterNode(t, t.TempDir(), nil)
	deadline := time.Now().Add(30 * time.Second)
	for node.raft.StateSeq() == 0 {
		if time.Now().After(deadline) {
			t.Fatal("the node applied no committed state within 30 s, so it cannot be the current member this test needs")
		}
		time.Sleep(20 * time.Millisecond)
	}
	server := &ringServer{node: node, authz: u70AllowAll{}}
	request := bug1040KeyedGet(t, 0xFEEDFACECAFE0001)
	_, err := server.admit(context.Background(), request)
	if err == nil {
		t.Fatal("a keyed request for an id no database has was admitted")
	}
	if code := bug0981Code(t, err); code != cluster.CodePermissionDenied {
		t.Fatalf("a current member refused an id no database holds with %v (%v), want PERMISSION_DENIED as before", code, err)
	}
}
