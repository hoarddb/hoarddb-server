package wire_test

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/cluster/wire"
)

// TestAnInsertOverTheSmallestMembersBoundIsRefusedBeforeItIsLogged (BUG-0956): the owner runs a 256 MiB
// memtable (batch bound about 40 MB) and its copy the smallest a member may run (about 5 MB). A document
// whose batch is about 6 MB fits the owner and not the copy. Before the fix the owner acknowledged it and
// the copy appended it, failed to build the batch and fenced the pair for good. The owner must judge by
// the cluster-wide bound, refuse it up front, and leave the copy's pair healthy; the same holds for an
// update that would write that much.
func TestAnInsertOverTheSmallestMembersBoundIsRefusedBeforeItIsLogged(t *testing.T) {
	c, ctx := manyCluster(t)
	if owner, copyBound := c.Node("n1").MaxBatchBytesForTest(), c.Node("n2").MaxBatchBytesForTest(); owner < 4*copyBound || copyBound > 6_000_000 {
		t.Fatalf("the owner's batch bound is %d and the copy's %d, want about 40 MB and 5 MB", owner, copyBound)
	}
	leader := c.Node(c.AwaitLeader(10 * time.Second))
	var fields []wire.Field
	for i := range 10 {
		fields = append(fields, wire.Field{Name: fmt.Sprintf("F%d", i), Type: "string"})
	}
	manyRetry(t, c, "create bucket Parts", func() error {
		_, err := leader.CreateBucket(ctx, "app", "Parts", fields...)
		if err != nil && strings.Contains(err.Error(), "already") {
			return nil
		}
		return err
	})
	id := ownedBy(t, c, ctx, "Parts", "p")
	owner := c.Node("n1")
	// Each value is under Badger's value threshold, so it counts in full: ten of them are about 6 MB.
	part := strings.Repeat("x", 600<<10)
	doc := bson.D{{Key: "_id_", Value: id}}
	set := bson.D{}
	for i := range 10 {
		doc = append(doc, bson.E{Key: fmt.Sprintf("F%d", i), Value: part})
		set = append(set, bson.E{Key: fmt.Sprintf("F%d", i), Value: part})
	}
	refused := func(what string, err error) {
		t.Helper()
		if err == nil {
			replay, _ := c.Node("n2").PairReplayNeededForTest(ctx, "app", "Parts", id)
			t.Fatalf("%s was acknowledged by the owner though its copy cannot commit it (the copy's pair marked for a replay: %v)", what, replay)
		}
		if !strings.Contains(err.Error(), "one batch holds at most") {
			t.Fatalf("%s was refused, but not by the batch bound: %v", what, err)
		}
		if strings.Contains(err.Error(), "memtable") {
			t.Fatalf("the refusal advises a memtable change, which would widen the mismatch: %v", err)
		}
	}
	var err error
	for range 60 {
		if _, err = owner.Insert(ctx, "app", "Parts", doc); err == nil || strings.Contains(err.Error(), "one batch holds at most") {
			break
		}
		c.AwaitLeases(30 * time.Second)
		time.Sleep(100 * time.Millisecond)
	}
	refused("an insert of about 6 MB", err)

	manyRetry(t, c, "insert a small document", func() error {
		_, err := owner.Insert(ctx, "app", "Parts", bson.D{{Key: "_id_", Value: id}, {Key: "F0", Value: "small"}})
		return err
	})
	_, err = owner.Update(ctx, wire.UpdateRequest{Database: "app", Bucket: "Parts", ID: id, Set: set})
	refused("an update that writes about 6 MB", err)

	// A write the copy can commit still goes through, and the copy's pair is not fenced.
	if _, err := owner.Update(ctx, wire.UpdateRequest{Database: "app", Bucket: "Parts", ID: id, Set: bson.D{{Key: "F1", Value: "after"}}}); err != nil {
		t.Fatalf("an update after the refusals: %v", err)
	}
	time.Sleep(2 * time.Second)
	if replay, err := c.Node("n2").PairReplayNeededForTest(ctx, "app", "Parts", id); err != nil || replay {
		t.Fatalf("the copy's pair is marked for a replay after the refusals (%v, %v)", err, replay)
	}
}
