package server

import (
	"context"
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/ring"
	"github.com/hoarddb/hoarddb-server/transport"
)

// Step 10b.6 (rev 7 step 10.6; spec §20.8.6): every other copy follows its
// owner. A copy that holds what the owner's term was opened from takes the
// term without a copy; a copy above that base, owing, diverged or back from
// outside its set is copied afresh from the owner; a copy of another
// incarnation is never copied over.

// TestAnEntryLoggedBeforeAnAcceptIsNotReplayedAfterIt (rev 7 steps 10.2 and
// 10.6; trap 8): a replica logs an entry of its copy's term and the apply
// fails, as a store failure leaves it — logged, not applied. The copy then
// accepts its owner's next term, whose base is the copy as it stands, without
// the entry. The power goes and the log is replayed: the entry belongs to the
// copy this one no longer is, and it is not applied onto the new term. Guard:
// leave applied_seq as it was in acceptTerm — the replay applies it.
func TestAnEntryLoggedBeforeAnAcceptIsNotReplayedAfterIt(t *testing.T) {
	s, kv, c, dataDir := newReplicaOnFaultStore(t)
	failed := failNextApplyOn(t, kv, anySeq)
	payload, err := bson.Marshal(InsertRequest{Database: "app", Bucket: "held", Key: "old-term", Data: map[string]interface{}{"v": 1}})
	if err != nil {
		t.Fatalf("encoding the put: %v", err)
	}
	if _, err := asReplica(c, ReplEntry{Seq: 40, Op: int32(transport.OpPut), Bucket: "held", Key: []byte("old-term"), Payload: payload}); err == nil {
		t.Fatal("setup: the replica's apply of the old term's entry succeeded; the store failure did not fire")
	}
	if failed.Load() == 0 || s.wal.LastSequence() == 0 {
		t.Fatalf("setup: the entry is not logged and unapplied (failed sequence %d, log at %d)", failed.Load(), s.wal.LastSequence())
	}
	if found, _ := s.Find(FindRequest{Database: "app", Bucket: "held", Key: "old-term"}); found != nil && found.Found {
		t.Fatal("setup: the failed apply stored the entry")
	}

	held := heldBucket{database: "app", bucket: "held"}
	ref := ReplBucketRef{Database: held.database, Bucket: held.bucket}
	asked, err := c.answerCopy(ref)
	if err != nil {
		t.Fatalf("reading the replica's copy: %v", err)
	}
	baseTerm, baseThrough := copyLineage(asked.Term, asked.Through, asked.BaseTerm, asked.BaseThrough)
	ownersTerm := ReplCopy{Holds: true, Opened: true, Incarnation: asked.Incarnation, Term: asked.Term + 3,
		BaseTerm: baseTerm, BaseThrough: baseThrough}
	if err := c.acceptTerm(held, placementOf(held.database, held.bucket), asked, ownersTerm, ring.Node{ID: "test-owner"}); err != nil {
		t.Fatalf("accepting the owner's term: %v", err)
	}

	restarted := killedAfterPowerLoss(t, dataDir, kv, s)
	if err := restarted.s.replayWAL(context.Background()); err != nil {
		t.Fatalf("replaying the log: %v", err)
	}
	if found, err := restarted.s.Find(FindRequest{Database: "app", Bucket: "held", Key: "old-term"}); err == nil && found.Found {
		t.Error("the replay applied an entry of the old term, logged before the accept, onto the owner's new term")
	}
	if term, _, err := restarted.s.bucketLineage("app", "held"); err != nil || term != ownersTerm.Term {
		t.Errorf("after the replay the copy follows term %d (%v), want the accepted %d", term, err, ownersTerm.Term)
	}
}
