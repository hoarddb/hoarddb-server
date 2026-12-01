package server

import (
	"context"
	"slices"
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/transport"
)

// pushRefused delivers entries to receiver as a replication push from source
// and returns its answer, which must be a refusal.
func pushRefused(t *testing.T, receiver *testNode, source string, entries []ReplEntry) ReplPushResponse {
	t.Helper()
	core := receiver.server.core
	push, err := bson.Marshal(ReplPushRequest{Token: core.cluster.localToken(), FromNode: source, Entries: entries,
		Epoch: core.cluster.Epoch(), Stream: streamOf(t, core.cluster, source)})
	if err != nil {
		t.Fatalf("marshal replication push: %v", err)
	}
	respFrame, err := handleReplPush(context.Background(), transport.NewFrame(transport.OpReplPush, push), core)
	if err != nil {
		t.Fatalf("replication push: %v", err)
	}
	var resp ReplPushResponse
	if err := bson.Unmarshal(respFrame.Payload, &resp); err != nil {
		t.Fatalf("decode replication ack: %v", err)
	}
	if resp.Success {
		t.Fatalf("the receiver accepted %d entries it should have refused", len(entries))
	}
	return resp
}

// TestADatabaseDropRemovesOnlyTheGenerationsItNames replaces the rework's
// boundary test (TestADatabaseEntryIsPassedOverOnlyBelowASnapshotInItsDatabase):
// database DDL is no longer decided by snapshot positions but by the
// generations it names. Each row is pushed to one receiver.
//
// Guards: G-4's generation filter (row "two generations") and G-6 (rows
// "tombstoned" and "replaced").
func TestADatabaseDropRemovesOnlyTheGenerationsItNames(t *testing.T) {
	tc := newTestCluster(t, 2, 2)
	defer tc.stop()
	receiver := tc.nodes[1]
	core := receiver.server.core
	const source = "test-source"
	seq := sourcePosition(receiver, source)
	next := func() uint64 { seq++; return seq }
	createDB := func(database string, generation int64) ReplEntry {
		return ReplEntry{Seq: next(), Op: int32(transport.OpCreateDB), Payload: requestBody(t, CreateDatabaseRequest{Name: database, Generation: generation})}
	}
	dropDB := func(database string, generations ...int64) ReplEntry {
		return ReplEntry{Seq: next(), Op: int32(transport.OpDeleteDB), Payload: requestBody(t, DeleteDatabaseRequest{Name: database, Generations: generations})}
	}
	createBucket := func(database, bucket string, generation int64) ReplEntry {
		return ReplEntry{Seq: next(), Op: int32(transport.OpCreateBucket), Bucket: bucket,
			Payload: requestBody(t, CreateBucketRequest{Database: database, Name: bucket, Type: BucketTypeHash, DatabaseGeneration: generation})}
	}
	// Names the other node does not own, so the receiver applies them as a
	// replica and never as their owner.
	name := func(database, prefix string) string { return bucketOwnedIn(t, tc, 0, database, prefix) }

	t.Run("two generations", func(t *testing.T) {
		const database = "two"
		older, newer := name(database, "older"), name(database, "newer")
		pushToReceiver(t, receiver, source, []ReplEntry{
			createDB(database, 11), createDB(database, 12),
			createBucket(database, older, 11), createBucket(database, newer, 12),
			dropDB(database, 11),
		})
		if core.bucketStoreOpen(database, older) || !core.bucketStoreOpen(database, newer) || !listsDatabase(t, receiver, database) {
			t.Errorf("after a drop of generation 11: %s open %v, %s open %v, database listed %v; want false, true, true",
				older, core.bucketStoreOpen(database, older), newer, core.bucketStoreOpen(database, newer), listsDatabase(t, receiver, database))
		}
	})
	t.Run("not live", func(t *testing.T) {
		const database = "notlive"
		kept := name(database, "kept")
		pushToReceiver(t, receiver, source, []ReplEntry{createDB(database, 21), createBucket(database, kept, 21), dropDB(database, 99)})
		dropped, err := core.generationDropped(database, 99)
		if !core.bucketStoreOpen(database, kept) || !dropped || err != nil {
			t.Errorf("a drop of a generation not live here: %s open %v, generation 99 recorded dropped %v (%v); want true and true",
				kept, core.bucketStoreOpen(database, kept), dropped, err)
		}
	})
	t.Run("repeated create", func(t *testing.T) {
		const database = "repeat"
		pushToReceiver(t, receiver, source, []ReplEntry{createDB(database, 31), createDB(database, 31)})
		live, err := core.liveGenerations(database)
		if err != nil || !slices.Equal(live, []int64{31}) {
			t.Errorf("a create repeated: live generations %v (%v); want [31]", live, err)
		}
	})
	t.Run("unknown database", func(t *testing.T) {
		const database = "unknown"
		bucket := name(database, "first")
		pushToReceiver(t, receiver, source, []ReplEntry{createBucket(database, bucket, 41)})
		live, err := core.liveGenerations(database)
		if !core.bucketStoreOpen(database, bucket) || err != nil || !slices.Equal(live, []int64{41}) {
			t.Errorf("a bucket create in a database unknown here: open %v, live generations %v (%v); want true and [41]",
				core.bucketStoreOpen(database, bucket), live, err)
		}
	})
	t.Run("tombstoned", func(t *testing.T) {
		const database = "tombstoned"
		bucket := name(database, "late")
		pushToReceiver(t, receiver, source, []ReplEntry{dropDB(database, 51)})
		resp := pushRefused(t, receiver, source, []ReplEntry{createBucket(database, bucket, 51)})
		if core.bucketStoreOpen(database, bucket) || listsDatabase(t, receiver, database) {
			t.Errorf("a bucket create in a dropped generation created something: open %v, listed %v", core.bucketStoreOpen(database, bucket), listsDatabase(t, receiver, database))
		}
		if len(resp.DroppedGenerations) != 1 || !slices.Equal(resp.DroppedGenerations[0].Generations, []int64{51}) {
			t.Errorf("the refusal carries %+v; want the database's dropped generation 51", resp.DroppedGenerations)
		}
	})
	// G-6 (d) as the create-beside-copy fix narrowed it: a held copy is replaced when the create
	// carries its generation as dropped, and kept, with the create answered as
	// already existing, when nobody has dropped it. A refusal would stall the
	// sender's stream for ever (verifier D-2).
	t.Run("replaced", func(t *testing.T) {
		const database = "replaced"
		bucket := name(database, "same")
		pushToReceiver(t, receiver, source, []ReplEntry{createDB(database, 61), createBucket(database, bucket, 61)})
		pushToReceiver(t, receiver, source, []ReplEntry{{Seq: next(), Op: int32(transport.OpPut), Bucket: bucket,
			Payload: requestBody(t, InsertRequest{Database: database, Bucket: bucket, Key: "old", Data: map[string]interface{}{"n": 1}})}})
		recreateDB := createDB(database, 62)
		recreate := ReplEntry{Seq: next(), Op: int32(transport.OpCreateBucket), Bucket: bucket, Payload: requestBody(t, CreateBucketRequest{
			Database: database, Name: bucket, Type: BucketTypeHash, DatabaseGeneration: 62, DroppedGenerations: []int64{61},
		})}
		pushToReceiver(t, receiver, source, []ReplEntry{recreateDB, recreate})
		if generation := heldBucketGeneration(receiver, database, bucket); generation != 62 || holdsKeyIn(receiver, database, bucket, "old") {
			t.Errorf("a create of a held name in another generation: held in generation %d, old document there %v; want 62 and false",
				generation, holdsKeyIn(receiver, database, bucket, "old"))
		}
	})
	// Kept on a replica, and on the bucket's owner: a stream push reaches a node
	// that owns the bucket now, and the rule in decideGenerationOfCreate is its
	// only defence.
	for _, kept := range []struct {
		row, database string
		owner         int
	}{{"kept", "kept", 0}, {"kept at the owner", "keptowner", 1}} {
		t.Run(kept.row, func(t *testing.T) {
			bucket := bucketOwnedIn(t, tc, kept.owner, kept.database, "same")
			pushToReceiver(t, receiver, source, []ReplEntry{createDB(kept.database, 71), createBucket(kept.database, bucket, 71)})
			pushToReceiver(t, receiver, source, []ReplEntry{{Seq: next(), Op: int32(transport.OpPut), Bucket: bucket,
				Payload: requestBody(t, InsertRequest{Database: kept.database, Bucket: bucket, Key: "old", Data: map[string]interface{}{"n": 1}})}})
			pushToReceiver(t, receiver, source, []ReplEntry{createBucket(kept.database, bucket, 72)})
			if generation := heldBucketGeneration(receiver, kept.database, bucket); generation != 71 || !holdsKeyIn(receiver, kept.database, bucket, "old") {
				t.Errorf("a create in a generation nobody dropped replaced the live copy: held in generation %d, old document there %v; want 71 and true",
					generation, holdsKeyIn(receiver, kept.database, bucket, "old"))
			}
		})
	}
}
