package server

import (
	"bytes"
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/storage"
	"github.com/hoarddb/hoarddb-server/storage/kvfault"
	"github.com/hoarddb/hoarddb-server/transport"
)

// rewindStoredPositions sets every "p" record of a node's store back to
// position zero, as the record the stream's handshake wrote stands when no
// checkpoint after it reached the disk. The incarnation it records is kept:
// the handshake writes it, synced, before the first entry is acknowledged, so
// no kill loses it (stream_handshake.go:Cluster.rebaseStream).
func rewindStoredPositions(t *testing.T, cluster *Cluster) {
	t.Helper()
	snapshot := cluster.s.kv.NewSnapshot()
	defer snapshot.Discard()
	lower := storage.NodeKey(storage.NSReplication, []byte{positionRecordKind})
	iterator := snapshot.NewIterator(storage.IterOptions{Lower: lower, Upper: keyPrefixEnd(lower)})
	defer iterator.Close()
	batch := cluster.s.kv.NewBatch()
	defer batch.Discard()
	for iterator.Seek(nil); iterator.Valid(); iterator.Next() {
		stored, err := iterator.Value()
		if err != nil {
			t.Fatalf("reading a position record: %v", err)
		}
		var record positionRecord
		if err := bson.Unmarshal(stored, &record); err != nil {
			t.Fatalf("decoding a position record: %v", err)
		}
		record.AppliedThrough = 0
		rewound, err := bson.Marshal(record)
		if err != nil {
			t.Fatalf("encoding a position record: %v", err)
		}
		if err := batch.Set(bytes.Clone(iterator.Key()), rewound); err != nil {
			t.Fatalf("rewinding a position record: %v", err)
		}
	}
	if err := batch.Commit(true); err != nil {
		t.Fatalf("committing the rewound position records: %v", err)
	}
}

// pushToReplica sends entries to replica as owner's stream would.
func pushToReplica(t *testing.T, replica *Cluster, ownerID string, entries []ReplEntry) ReplPushResponse {
	t.Helper()
	// An owner ships each entry in its bucket's term (step 9.2), which the
	// replica judges it by (step 10b.2): an entry made here is stamped with
	// the term the replica's copy follows, as its owner's would be.
	stamped := make([]ReplEntry, len(entries))
	for index, entry := range entries {
		if entry.Term == 0 && judgedByLineage(transport.Opcode(entry.Op), entry.Bucket) {
			_, database := decodeFrameMeta(entry.Payload).scope(transport.Opcode(entry.Op))
			if term, _, err := replica.s.bucketLineage(database, entry.Bucket); err == nil {
				entry.Term = term
			}
		}
		stamped[index] = entry
	}
	entries = stamped
	push, err := bson.Marshal(ReplPushRequest{Token: replica.localToken(), FromNode: ownerID, Entries: entries,
		Epoch: replica.Epoch(), Stream: streamOf(t, replica, ownerID)})
	if err != nil {
		t.Fatalf("marshal replication push: %v", err)
	}
	respFrame, err := handleReplPush(context.Background(), transport.NewFrame(transport.OpReplPush, push), replica.s)
	if err != nil {
		t.Fatalf("replication push: %v", err)
	}
	var resp ReplPushResponse
	if err := bson.Unmarshal(respFrame.Payload, &resp); err != nil {
		t.Fatalf("decode replication ack: %v", err)
	}
	return resp
}

// commitRefusingKV is a store whose commits fail while refuse is set: the store
// failing, as opposed to an operation the store refuses.
type commitRefusingKV struct {
	storage.KV
	refuse atomic.Bool
}

func (kv *commitRefusingKV) NewBatch() storage.KVBatch {
	return &commitRefusingBatch{KVBatch: kv.KV.NewBatch(), owner: kv}
}

type commitRefusingBatch struct {
	storage.KVBatch
	owner *commitRefusingKV
}

func (batch *commitRefusingBatch) Commit(sync bool) error {
	if batch.owner.refuse.Load() {
		return errors.New("the store refused the commit")
	}
	return batch.KVBatch.Commit(sync)
}

// TestAnEntryWhoseApplyFailedIsCountedAndReplayed is SA-2.1: a replica logs an
// entry before it applies it, so one whose apply fails is in the log and above
// the bucket's applied sequence. The rebuilt position counts it, and the node's
// own replay applies it at the next start, so the owner's re-send, now skipped,
// costs the node nothing.
func TestAnEntryWhoseApplyFailedIsCountedAndReplayed(t *testing.T) {
	dataDir := t.TempDir()
	kv := &commitRefusingKV{KV: kvfault.New()}
	s := newKVFaultServer(dataDir, kv)
	if resp, err := s.CreateBucket(CreateBucketRequest{Database: "app", Name: "held", Type: BucketTypeHash}); err != nil || !resp.Success {
		t.Fatalf("creating the bucket: %+v, %v", resp, err)
	}
	if err := kv.Sync(); err != nil {
		t.Fatalf("syncing the catalog: %v", err)
	}
	c := retentionTestCluster(t, s, dataDir)
	defer c.cancel()

	// The store fails the commit: the log takes the entry and the apply fails.
	kv.refuse.Store(true)
	payload, err := bson.Marshal(InsertRequest{Database: "app", Bucket: "held", Key: "k", Data: map[string]interface{}{"v": "value"}})
	if err != nil {
		t.Fatalf("encoding the put: %v", err)
	}
	const ownerSeq = 77
	if _, err := c.applyAsReplica(context.Background(), ReplEntry{Seq: ownerSeq, Op: int32(transport.OpPut), Bucket: "held", Key: []byte("k"), Payload: payload}, true, "test-owner", false); err == nil {
		t.Fatal("test setup: the apply was expected to fail and did not")
	}
	if s.wal.LastSequence() != 1 {
		t.Fatalf("test setup: the log holds %d entries, want the failed one", s.wal.LastSequence())
	}
	kv.refuse.Store(false)
	if err := s.wal.Close(); err != nil {
		t.Fatalf("closing the log: %v", err)
	}

	restarted := newKVFaultServer(dataDir, kv)
	if err := restarted.LoadCatalog(); err != nil {
		t.Fatalf("LoadCatalog: %v", err)
	}
	restartedCluster := retentionTestCluster(t, restarted, dataDir)
	defer restartedCluster.cancel()
	if restartedCluster.shouldApply("test-owner", ownerSeq) {
		t.Fatalf("the rebuilt position of test-owner is below %d: the entry whose apply failed was not counted", ownerSeq)
	}
	if err := restarted.replayWAL(context.Background()); err != nil {
		t.Fatalf("replaying the log: %v", err)
	}
	found, err := restarted.Find(FindRequest{Database: "app", Bucket: "held", Key: "k"})
	if err != nil {
		t.Fatalf("reading the document: %v", err)
	}
	if !found.Found {
		t.Fatal("the replay did not apply the entry whose apply had failed, yet its re-send is skipped: the node would never hold it (SA-2.1)")
	}
}
