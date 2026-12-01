package server

import (
	"context"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/config"
	"github.com/hoarddb/hoarddb-server/storage"
	"github.com/hoarddb/hoarddb-server/transport"
)

// memtableMixedCluster is three nodes at replication factor 3, two at the
// test default of 64 MiB and node 3 at 32 MiB: the misconfiguration this
// cluster is about, which a template start on unequal hosts can produce.
func memtableMixedCluster(t *testing.T) *testCluster {
	t.Helper()
	return newTestClusterWith(t, 3, 3, func(index int, cfg *config.Config) {
		if index == 2 {
			cfg.Storage.MemtableMB = config.MinMemtableMB
		}
	})
}

// largeBatch is documents totalling count x size bytes.
func largeBatch(database, bucket string, count, size int) BatchInsertRequest {
	docs := make([]map[string]interface{}, count)
	for i := range docs {
		docs[i] = map[string]interface{}{"_id_": strings.Repeat("k", 4) + string(rune('A'+i%26)) + string(rune('a'+i/26)), "body": strings.Repeat("x", size)}
	}
	return BatchInsertRequest{Database: database, Bucket: bucket, Data: docs, WriteConcern: "one"}
}

// TestBatchTooLargeReason pins the words of the stall by the batch's two
// bounds: the needed memtable is the larger of what the bytes need
// and what the keys need, and a member that already runs that size is told to
// restart, not to resize.
func TestBatchTooLargeReason(t *testing.T) {
	smallDocuments := func(count int) ReplEntry {
		payload, err := bson.Marshal(smallDocumentBatch("app", "b", count))
		if err != nil {
			t.Fatalf("encoding %d small documents: %v", count, err)
		}
		return ReplEntry{Seq: 7, Op: int32(transport.OpBatchPut), Bucket: "b", Payload: payload}
	}
	largeDocuments := func(count, size int) ReplEntry {
		payload, err := bson.Marshal(largeBatch("app", "b", count, size))
		if err != nil {
			t.Fatalf("encoding %d large documents: %v", count, err)
		}
		return ReplEntry{Seq: 7, Op: int32(transport.OpBatchPut), Bucket: "b", Payload: payload}
	}

	tests := []struct {
		name    string
		ownMB   int
		entry   ReplEntry
		want    []string
		wantNot []string
	}{
		{
			name: "entry count over a 32 MiB member's bound, bytes far under it", ownMB: 32, entry: smallDocuments(27_000),
			want:    []string{"runs a 32 MiB memtable", "needs at least 64 MiB", "54,002 keys", "52,428", "Set storage.memtable_mb", "SIGTERM"},
			wantNot: []string{"needs at least 32 MiB"},
		},
		{
			name: "bytes over a 32 MiB member's bound", ownMB: 32, entry: largeDocuments(60, 120_000),
			want:    []string{"runs a 32 MiB memtable", "needs at least 64 MiB", "Set storage.memtable_mb"},
			wantNot: []string{"needs at least 32 MiB"},
		},
		{
			name: "a member already at the size the batch needs is told to restart", ownMB: 64, entry: smallDocuments(27_000),
			want:    []string{"runs a 64 MiB memtable", "already", "restart", "SIGTERM", "from its own log"},
			wantNot: []string{"Set storage.memtable_mb", "needs at least"},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			reason := batchTooLargeReason(tc.ownMB, tc.entry)
			for _, want := range tc.want {
				if !strings.Contains(reason, want) {
					t.Errorf("reason %q does not contain %q", reason, want)
				}
			}
			for _, unwanted := range tc.wantNot {
				if strings.Contains(reason, unwanted) {
					t.Errorf("reason %q contains %q", reason, unwanted)
				}
			}
		})
	}
}

// stopNodeKeepingData stops a node and returns the base directory startNode
// brings it back on.
func (tc *testCluster) stopNodeKeepingData(index int) string {
	tc.t.Helper()
	base := filepath.Dir(tc.nodes[index].cfg.Storage.DataDir)
	_ = tc.nodes[index].client.Close()
	tc.nodes[index].client = nil
	if err := tc.nodes[index].server.Stop(); err != nil {
		tc.t.Fatalf("stopping node %d: %v", index+1, err)
	}
	tc.nodes[index].server = nil
	return base
}

// sizeRefusalRecords counts the durable stall records (kind s) on one node.
func (tc *testCluster) sizeRefusalRecords(index int) int {
	tc.t.Helper()
	snapshot := tc.nodes[index].server.core.kv.NewSnapshot()
	defer snapshot.Discard()
	lower := storage.NodeKey(storage.NSReplication, []byte{sizeRefusalRecordKind})
	iterator := snapshot.NewIterator(storage.IterOptions{Lower: lower, Upper: keyPrefixEnd(lower)})
	defer iterator.Close()
	records := 0
	for iterator.Seek(nil); iterator.Valid(); iterator.Next() {
		records++
	}
	return records
}

// TestTheEntryThresholdCoversABatchTheOwnerFirstCommitsAtReplay pins
// largeCommitEntries' quarter. Badger fits a batch of K keys when
// K+2 is under its entry bound (its count starts at 1 for the commit marker),
// and a replica's live apply of N documents is 2N+1 keys: each document, its
// read-repair version, and the state document. An owner that first commits
// the entry at replay writes N+1. The smallest N the 32 MiB replica refuses
// must be recorded from the owner's replay count, which half the bound does
// not do by one document.
func TestTheEntryThresholdCoversABatchTheOwnerFirstCommitsAtReplay(t *testing.T) {
	bound := storage.BatchEntryBound(config.MemtableBatchBytes(config.MinMemtableMB))
	documents := (bound - 1) / 2
	if live := 2*documents + 1; live+2 < bound {
		t.Fatalf("arithmetic: %d documents are %d keys live, which a %d-entry bound fits", documents, live, bound)
	}
	if replay := documents + 1; replay <= largeCommitEntries {
		t.Fatalf("a batch of %d documents that the 32 MiB replica refuses live (%d keys against %d) is %d keys at the owner's replay, not over largeCommitEntries %d: its re-send would carry no owner outcome",
			documents, 2*documents+1, bound, replay, largeCommitEntries)
	}
}

// TestARemovedSourcesSizeRefusalIsCleared is BUG-0250 item 2. The 32 MiB
// replica records that it refused a source's entry as too large for its store,
// and its start holds the source's position below it (lowerPastSizeRefusals).
// Nothing asks about that record once the source is removed from the
// membership: no re-send can arrive from a node that is gone, and a restart
// would otherwise load a stale record and lower a position for a member that
// no longer exists. The adoption that removes the source must delete it.
func TestARemovedSourcesSizeRefusalIsCleared(t *testing.T) {
	tc := memtableMixedCluster(t)
	defer tc.stop()

	small := tc.nodes[2].server.core.cluster
	const refusedSeq = 42
	if err := small.recordSizeRefusal(tc.addrs[0], refusedSeq); err != nil {
		t.Fatalf("recording the 32 MiB replica's size refusal of the owner's sequence %d: %v", refusedSeq, err)
	}
	if records := tc.sizeRefusalRecords(2); records != 1 {
		t.Fatalf("setup: the 32 MiB replica holds %d size refusal records, want 1", records)
	}

	// A survivor removes the owner, the source the record names, and node 3
	// adopts the membership without it.
	remover := tc.nodes[1].server.core.cluster
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := remover.proposeRemoval(ctx, tc.addrs[0]); err != nil {
		t.Fatalf("removing the owner from the cluster: %v", err)
	}
	for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(50 * time.Millisecond) {
		if small.Epoch() >= InitialEpoch+1 && !nodeListed(small.Members(), tc.addrs[0]) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the 32 MiB replica did not adopt the owner's removal: epoch %d, members %v", small.Epoch(), small.Members())
		}
	}
	if records := tc.sizeRefusalRecords(2); records != 0 {
		t.Fatalf("the 32 MiB replica still holds %d size refusal records for the removed owner %s", records, tc.addrs[0])
	}

	// The record is gone from the store, not only forgotten in memory: a
	// restart's start scan (lowerPastSizeRefusals) must not load it again.
	tc.restartNode(2)
	if records := tc.sizeRefusalRecords(2); records != 0 {
		t.Fatalf("the restarted 32 MiB replica re-loaded %d size refusal records for the removed owner", records)
	}
}

// TestASnapshotSeedRebasePastASizeRefusalClearsIt is BUG-0250 item 2's rebase
// half. A replica records that it refused a source's entry as too large for
// its store. A snapshot of the refused bucket from that source, taken past the
// entry, then lands here: the covered entry is skipped and the position moves
// past it with no log entry of the source's origin (handleReplPush's
// snapshotCovers branch). The source's log is rebased under this node's
// record, and the rebase validates through a sequence past the refusal. The
// refused sequence is now below the position the rebase declares, so nothing
// of it is owed: the record must be cleared with the rebase. Left, the next
// start's scan (lowerPastSizeRefusals) lowers the position below an entry
// that the snapshot and the rebase both passed.
func TestASnapshotSeedRebasePastASizeRefusalClearsIt(t *testing.T) {
	tc := newTestCluster(t, 1, 1)
	defer tc.stop()
	c := tc.nodes[0].server.core.cluster
	const source = "seed-source"
	const refusedSeq = 42
	if err := c.recordSizeRefusal(source, refusedSeq); err != nil {
		t.Fatalf("recording the size refusal of %s's sequence %d: %v", source, refusedSeq, err)
	}
	if records := tc.sizeRefusalRecords(0); records != 1 {
		t.Fatalf("setup: the replica holds %d size refusal records, want 1", records)
	}

	// A snapshot of the refused bucket, taken from source past the refusal,
	// has landed: the covered entries are skipped and raise the position past
	// them, as handleReplPush's snapshotCovers branch does.
	const seededAt = refusedSeq + 8
	if err := c.recordSeeded(source, testDatabase, testBucket, seededAt); err != nil {
		t.Fatalf("recording the snapshot position of %s/%s from %s at %d: %v", testDatabase, testBucket, source, seededAt, err)
	}
	c.raisePositionOwingCheckpoint(source, seededAt)

	// The source's log is rebased under this node's record; the rebase
	// validates through the seeded sequence and so passes the refusal.
	incarnation := []byte{0x5e, 0xed}
	c.appliedMu.Lock()
	c.recordedStream[source] = recordedStream{incarnation: incarnation}
	c.appliedMu.Unlock()
	if _, err := c.rebaseStream(source, incarnation, ReplRebase{From: incarnation, ValidThrough: seededAt}); err != nil {
		t.Fatalf("rebasing %s's position through its seeded sequence %d: %v", source, seededAt, err)
	}

	if records := tc.sizeRefusalRecords(0); records != 0 {
		t.Fatalf("the replica still holds %d size refusal records for %s after a rebase passed the refused sequence %d", records, source, refusedSeq)
	}
	c.memtableMu.Lock()
	_, held := c.batchSizeRefusals[source]
	c.memtableMu.Unlock()
	if held {
		t.Fatalf("the replica still holds %s's size refusal in memory after a rebase passed the refused sequence %d", source, refusedSeq)
	}
}

// TestAClampedRebaseBelowASizeRefusalKeepsIt is the guard of BUG-0250 item 2's
// rebase half. A rebase that validates only through a sequence below the
// refused one does not pass the refused entry: the source is still stalled on
// it, so the record must stay in the store and in memory and the position must
// stay below it. Clearing on any record would let the next apply from the
// source skip an entry this node never applied.
func TestAClampedRebaseBelowASizeRefusalKeepsIt(t *testing.T) {
	tc := newTestCluster(t, 1, 1)
	defer tc.stop()
	c := tc.nodes[0].server.core.cluster
	const source = "clamp-source"
	const refusedSeq = 42
	const validThrough = 10
	if err := c.recordSizeRefusal(source, refusedSeq); err != nil {
		t.Fatalf("recording the size refusal of %s's sequence %d: %v", source, refusedSeq, err)
	}
	c.raisePositionOwingCheckpoint(source, refusedSeq-1)

	incarnation := []byte{0xc1, 0xa5}
	c.appliedMu.Lock()
	c.recordedStream[source] = recordedStream{incarnation: incarnation}
	c.appliedMu.Unlock()
	position, err := c.rebaseStream(source, incarnation, ReplRebase{From: incarnation, ValidThrough: validThrough})
	if err != nil {
		t.Fatalf("rebasing %s's position down to %d: %v", source, validThrough, err)
	}

	c.appliedMu.Lock()
	applied := c.appliedFrom[source]
	c.appliedMu.Unlock()
	if applied != validThrough {
		t.Fatalf("%s's position is %d after a rebase clamped to %d (reply %+v), want %d", source, applied, validThrough, position, validThrough)
	}
	if records := tc.sizeRefusalRecords(0); records != 1 {
		t.Fatalf("the replica holds %d size refusal records after a rebase below the refused sequence %d, want 1", records, refusedSeq)
	}
	c.memtableMu.Lock()
	refusal, held := c.batchSizeRefusals[source]
	c.memtableMu.Unlock()
	if !held || refusal.Seq != refusedSeq {
		t.Fatalf("the in-memory size refusal of %s is %+v (held %v) after a rebase below it, want sequence %d kept", source, refusal, held, refusedSeq)
	}
}
