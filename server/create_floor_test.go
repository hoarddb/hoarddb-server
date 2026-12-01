package server

import (
	"testing"

	"github.com/hoarddb/hoarddb-server/store"
)

// bucketStateOf reads a served bucket's state document through its recorded
// slot and id.
func bucketStateOf(t *testing.T, s *Server, database, bucket string) store.BucketState {
	t.Helper()
	b := lookupBucket(s, database, bucket)
	if b == nil {
		t.Fatalf("bucket %s/%s is not served", database, bucket)
	}
	b.rec.mu.RLock()
	slot, databaseID, id := b.slot, b.databaseID, b.id.Load()
	b.rec.mu.RUnlock()
	snap := s.kv.NewSnapshot()
	defer snap.Discard()
	st, err := store.LoadBucketState(snap, slot, databaseID, id)
	if err != nil {
		t.Fatalf("LoadBucketState(%s/%s): %v", database, bucket, err)
	}
	return st
}

// TestApplySeqAndWriteVersionAreSeparate is SA-17's separation: on a replica
// the node's own WAL sequence (the apply sequence) and the owner's (the write
// version) differ, so neither may be read from the other's key, and replay is
// marked on its own.
func TestApplySeqAndWriteVersionAreSeparate(t *testing.T) {
	ctx := withWriteVersion(withApplySeq(t.Context(), 7), 42)
	if got := applySeqFrom(ctx); got != 7 {
		t.Errorf("apply sequence = %d, want this node's 7", got)
	}
	if got := writeVersionFrom(ctx); got != 42 {
		t.Errorf("write version = %d, want the owner's 42", got)
	}
	if isReplay(ctx) {
		t.Error("a live dispatch reads as replay")
	}
	replayed := withReplay(withApplySeq(t.Context(), 9))
	if !isReplay(replayed) || applySeqFrom(replayed) != 9 || writeVersionFrom(replayed) != 0 {
		t.Errorf("a replayed dispatch = (replay %v, apply seq %d, version %d), want (true, 9, 0)",
			isReplay(replayed), applySeqFrom(replayed), writeVersionFrom(replayed))
	}
}
