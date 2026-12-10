package harness_test

import (
	"fmt"
	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/harness"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
	"github.com/hoarddb/hoarddb-server/transport"
	"regexp"
	"testing"
	"time"
)

// TestShowBucketsRightAfterCreateDatabaseWaitsForALaggingMember (BUG-1099): a create database
// answered success through one member, then 'show buckets' (what the CLI's 'use' sends next)
// through the same member, fans the _buckets scan out to every member. A member that has not
// applied the new database yet answered NOT_FOUND with the database id and the _buckets id
// (2^64-1) in place of names, and the text told the developer to create a bucket by that number.
// The scan must wait for the member (or say 'run it again'), never name ids.
func TestShowBucketsRightAfterCreateDatabaseWaitsForALaggingMember(t *testing.T) {
	const lag = 400 * time.Millisecond
	c, creator, laggard := laggingMemberCluster(t, lag)
	creatorID := creatorID(c, creator, laggard)
	for round := range 3 {
		db := fmt.Sprintf("showlag%d", round)
		if _, err := creator.CreateDatabaseRF(proofCtx(t), db, 1); err != nil {
			t.Fatalf("creating database %s: %v", db, err)
		}
		names := showBucketsThrough(t, c, creatorID, db, 10)
		if len(names) != 0 {
			t.Fatalf("round %d: a new database lists %v, want no buckets", round, names)
		}
		c.AwaitConverged(60 * time.Second)
	}
}

// creatorID is the id of the member that is neither the leader nor the laggard.
func creatorID(c *harness.Cluster, creator, _ *wire.Node) string {
	for _, id := range c.IDs() {
		if c.Node(id) == creator {
			return id
		}
	}
	return ""
}

// TestShowBucketsOnAMemberStillBehindAtTheCapSaysUnavailable (BUG-1099): a member 4 s behind is
// still behind when the 2 s catch-up cap ends, so it cannot say whether the database exists and the
// scan answers UNAVAILABLE (run it again), never NOT_FOUND, and never with an id in the text.
func TestShowBucketsOnAMemberStillBehindAtTheCapSaysUnavailable(t *testing.T) {
	c, creator, _ := laggingMemberCluster(t, 4*time.Second)
	creatorID := creatorID(c, creator, nil)
	if _, err := creator.CreateDatabaseRF(proofCtx(t), "toofarscan", 1); err != nil {
		t.Fatal(err)
	}
	handler, err := wire.NewRingHandler(creator, batchNext, batchAllowAll{})
	if err != nil {
		t.Fatal(err)
	}
	limit := int32(10)
	payload, err := wire.EncodeRingAdmin(wire.RingAdminRequest{Cmd: wire.AdminShowBuckets, Database: "toofarscan", Limit: &limit})
	if err != nil {
		t.Fatal(err)
	}
	frame, err := handler(proofCtx(t), transport.NewFrameWithID(transport.OpRingAdmin, [16]byte{9}, payload))
	if err != nil {
		t.Fatalf("show buckets through %s: %v", creatorID, err)
	}
	if frame.Opcode == transport.OpRingReply {
		t.Fatalf("show buckets listed through a member 4 s behind, want UNAVAILABLE")
	}
	refusal, err := wire.DecodeRingError(frame.Payload)
	if err != nil {
		t.Fatal(err)
	}
	if refusal.Code != cluster.CodeUnavailable || regexp.MustCompile(`\d{3,}`).MatchString(refusal.Message) {
		t.Fatalf("got code %v %q, want UNAVAILABLE with no id", refusal.Code, refusal.Message)
	}
}
