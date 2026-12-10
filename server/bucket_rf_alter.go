package server

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/ring"
	"github.com/hoarddb/hoarddb-server/storage"
	"github.com/hoarddb/hoarddb-server/store"
	"github.com/hoarddb/hoarddb-server/transport"
)

// The factor alter: alter bucket Sessions { replication_factor: 5 }
// (bucket-replication-rev8-spec rev 9.1, §3 to §6; build doc
// bucket-replication-g1g2-build.md). The alter is an entry of the owner's term,
// logged and shipped on the owner's stream to the union of the bucket's sets
// before and after the change (§5.1).
//
// The factor is held in three places and the alter writes all three, in this
// order and inside the bucket's exclusive fence: the catalog entry, in the
// apply's batch; then, once the batch has committed, the bucket's record
// (bucketRec.replicationFactor), which a snapshot ships and the listings read;
// then the registry (Cluster.bucketFactors), which places and routes. An apply
// that left the record at the old factor would compile and route correctly and
// ship the old factor to every puller (§3.1, RF-2). On the owner the awaiting
// map is published before all three (§5.2 step 5).
//
// The handler decides the owner's path or a member's by the entry's origin, as
// its log records it, never by the ring: an `own` alter replayed at start takes
// the owner's path even after a membership change (§5.2).

// decodeAlter reads an alter's payload.
func decodeAlter(payload []byte) (AlterBucketRequest, error) {
	var req AlterBucketRequest
	if err := bson.Unmarshal(payload, &req); err != nil {
		return AlterBucketRequest{}, fmt.Errorf("decoding the alter of a bucket's replication factor: %w", err)
	}
	return req, nil
}

// The alter's refusals before it is logged (spec §4.3). R2 and R3 are the
// shape predicate the create shares, in the alter's own words, answered as a
// success: false body, which the same request meets again until an operator
// acts; R4 is UNAVAILABLE, retried with back-off. A refused alter is in no log
// and can never be replayed.

// alterShapeRefusal is R2 or R3 for an alter, in its own words, or "". A
// factor below one is no number of copies (spec §4.1: an integer of 1 or
// more). It reads only the factor asked for: a decrease has no shape refusal
// of its own, and R11 judges it on the owner (G5 removed R10).
func (s *Server) alterShapeRefusal(req AlterBucketRequest) string {
	if req.ReplicationFactor < 1 {
		return fmt.Sprintf("replication_factor of bucket %q must be 1 or more: it is the number of copies the cluster keeps, and %d asks for none. "+
			"Run the alter again with replication_factor 1 or more.", req.Name, req.ReplicationFactor)
	}
	if keepsOneCopyOnly(int(req.ReplicationFactor)) {
		return fmt.Sprintf("bucket %q cannot be raised to replication_factor %d: this server is running standalone, so there is no cluster "+
			"to place a second copy on. Form a cluster as the replication page of the user docs describes, then run the alter once 'nodes' shows the members.",
			req.Name, req.ReplicationFactor)
	}
	return ""
}

// handleAlterBucket applies an alter: the owner's path for an entry this node
// originated and for one nothing stamped, a member's for one another node's
// stream carried here. Nothing stamps an alter on a node that does not route:
// one with no cluster, or a cluster node alone on its ring, which logs nothing
// and reaches here through fencedDispatch (BUG-0623). Either is the bucket's
// owner at every factor, and the member's path would read the missing stamp's
// epoch 0 as a ring it has lost and mark the only copy outside its set.
func handleAlterBucket(ctx context.Context, frame *transport.Frame, s *Server) (*transport.Frame, error) {
	req, err := decodeAlter(frame.Payload)
	if err != nil {
		return errorResponse(frame, err)
	}
	resp, err := s.alterAsOwner(ctx, req)
	if err != nil {
		return errorResponse(frame, err)
	}
	return respond(frame, transport.OpAlterBucket, resp)
}

// alterAsOwner is the owner's apply of an alter it stamped (spec §5.2 steps 4
// and 5): in the apply's batch, the catalog entry rewritten and, for an
// increase, one awaiting record per member it newly places; once the batch
// has committed, the awaiting map, then the record, then the registry, all
// inside the fence the caller holds exclusively, so nothing here takes it
// again (build doc §2 traps 2 and 6).
func (s *Server) alterAsOwner(ctx context.Context, req AlterBucketRequest) (*AlterBucketResponse, error) {
	bucket, unlock, err := s.lockBucket(req.Database, req.Name)
	if err != nil {
		return nil, err
	}
	defer unlock()
	declared := bucket.rec.replicationFactor.Load()
	// The node logs nothing, so it stamps here, under the fence fencedDispatch
	// holds: the factor from its record and the record's generation.
	previous := int32(s.effectiveFactorOf(int(declared)))
	req.PreviousFactor, req.Generation = previous, bucket.rec.generation.Load()
	if declared != 0 && declared == req.ReplicationFactor {
		return &AlterBucketResponse{Success: true, ReplicationFactor: req.ReplicationFactor, PreviousFactor: previous,
			Message: fmt.Sprintf("bucket %q already asks for %s; nothing changed.", req.Name, copiesOf(req.ReplicationFactor))}, nil
	}
	rewrite := factorRewrite{req: req, info: applyInfoFrom(ctx, s), catalog: true}
	applied, failed, err := s.rewriteFactor(ctx, bucket, &rewrite)
	if failed != nil || err != nil {
		return failed, err
	}
	if !applied {
		// A replay of an alter the bucket holds already: the store passed it
		// over (store.Gate), and nothing of it is applied again.
		return &AlterBucketResponse{Success: true, ReplicationFactor: req.ReplicationFactor, PreviousFactor: previous,
			Message: fmt.Sprintf("bucket %q holds this change of its replication_factor already; nothing was applied again.", req.Name)}, nil
	}
	bucket.rec.replicationFactor.Store(req.ReplicationFactor)
	s.audit.Log(AuditEntry{Event: EventSchemaAlter, Target: "bucket:" + req.Database + "." + req.Name,
		Result: fmt.Sprintf("ok: replication_factor %d (was %d)", req.ReplicationFactor, previous)})
	return s.alterAnswerOf(req, previous)
}

// factorRewrite is one apply of an alter: whether it rewrites the catalog
// entry, the awaiting records it writes beside it, one per member in placed,
// each with awaiting's fields and the copy's term, and, on the owner, the
// set at the new factor: the apply deletes the awaiting record of every member
// not in it, and lists them in superseded. On a member, marks, when set, are
// the copy's placement marks the batch writes (rule F4).
type factorRewrite struct {
	req        AlterBucketRequest
	info       store.ApplyInfo
	catalog    bool
	placed     []string
	awaiting   awaitingRecord
	keeps      []ring.Node
	superseded []string
	marks      *placementMarks
}

// alterBatchHook, when set, is handed the batch of every alter's apply and
// returns the batch the apply writes to: a test counts what one alter writes.
// Nil in production.
var alterBatchHook atomic.Pointer[func(storage.KVBatch) storage.KVBatch]

// rewriteFactor commits one apply of an alter, with the bucket's applied
// sequence and lineage as the rewrite's info says. The catalog entry is the
// one the apply's snapshot holds, changed in one field and re-encoded with
// encodeCatalogEntry, so no field another feature wrote is lost (BUG-0128).
// The first result says whether the batch committed: a replay of an entry at
// or below the bucket's applied mark commits nothing and is no failure. A
// store failure is the second result, as the answer.
func (s *Server) rewriteFactor(ctx context.Context, bucket *inMemoryBucket, rewrite *factorRewrite) (bool, *AlterBucketResponse, error) {
	req := rewrite.req
	applied, applyErr := store.Apply(store.ApplyRequest{
		KV: bucket.kv, Slot: bucket.slot, DatabaseID: bucket.databaseID, ID: bucket.id.Load(), Keyed: false, Info: rewrite.info, Owed: bucket.owedApplies(),
		Op: func(snap storage.KVSnapshot, st *store.BucketState, b storage.KVBatch) error {
			if hook := alterBatchHook.Load(); hook != nil {
				b = (*hook)(b)
			}
			if rewrite.catalog {
				if err := rewriteCatalogFactor(snap, b, req); err != nil {
					return err
				}
			}
			key := placementOf(req.Database, req.Name)
			if rewrite.marks != nil {
				if err := putPlacementMarks(b, key, *rewrite.marks); err != nil {
					return err
				}
			}
			rewrite.awaiting.Term = int64(st.Term)
			if rewrite.keeps != nil {
				superseded, err := supersedeAwaiting(snap, b, key, rewrite.keeps)
				if err != nil {
					return err
				}
				rewrite.superseded = superseded
			}
			return writeAwaiting(b, key, rewrite.placed, rewrite.awaiting)
		},
	})
	s.noteApplyOutcome(ctx, appliedWrite{database: req.Database, bucket: req.Name, b: bucket, op: "ALTER BUCKET"}, applyErr)
	if applyErr != nil {
		failed, err := alterApplyFailure(req, applyErr)
		return false, failed, err
	}
	return applied, nil, nil
}

// rewriteCatalogFactor puts the bucket's catalog entry, as snap holds it, into
// b with the alter's factor.
func rewriteCatalogFactor(snap storage.KVSnapshot, b storage.KVBatch, req AlterBucketRequest) error {
	encoded, err := snap.Get(catalogKey(req.Database, req.Name))
	if err != nil {
		return fmt.Errorf("reading the catalog entry of bucket %q in database %q: %w", req.Name, req.Database, err)
	}
	var entry catalogEntry
	if err := bson.Unmarshal(encoded, &entry); err != nil {
		return fmt.Errorf("decoding the catalog entry of bucket %q in database %q: %w", req.Name, req.Database, err)
	}
	entry.database, entry.bucket = req.Database, req.Name
	entry.ReplicationFactor = req.ReplicationFactor
	if encoded, err = encodeCatalogEntry(entry); err != nil {
		return err
	}
	return b.Set(catalogKey(req.Database, req.Name), encoded)
}

// alterApplyFailure answers an alter whose apply failed: a store failure in
// the answer, as the declare answers one, and any other error as itself.
func alterApplyFailure(req AlterBucketRequest, applyErr error) (*AlterBucketResponse, error) {
	if errors.Is(applyErr, store.ErrApplyFailed) {
		return &AlterBucketResponse{Success: false, ReplicationFactor: req.ReplicationFactor, PreviousFactor: req.PreviousFactor,
			Message: failureMessage(fmt.Sprintf("changing the replication_factor of bucket %q failed", req.Name), applyErr)}, nil
	}
	return nil, applyErr
}

// alterAnswerOf is the owner's answer to an alter it applied (spec §4.2): the
// members an increase newly places, or a decrease un-places, at req's epoch
// (the one the alter was logged under, or ownerPlacingEpoch's current one),
// and the sentence for the case.
func (s *Server) alterAnswerOf(req AlterBucketRequest, previous int32) (*AlterBucketResponse, error) {
	answer := &AlterBucketResponse{Success: true, ReplicationFactor: req.ReplicationFactor, PreviousFactor: previous}
	if previous == req.ReplicationFactor {
		// An inheriting bucket asked for the factor it inherits: inherit
		// becomes declared (owner R9-Q7).
		answer.Message = fmt.Sprintf("bucket %q now declares %s (it inherited %d from this node's default); "+
			"a later change of the default no longer changes it.", req.Name, copiesOf(req.ReplicationFactor), previous)
		return answer, nil
	}
	answer.Message = fmt.Sprintf("bucket %q now asks for %s (was %d).", req.Name, copiesOf(req.ReplicationFactor), previous)
	return answer, nil
}

// copiesOf is a count of copies as a sentence says it: "1 copy", "3 copies".
func copiesOf(count int32) string {
	if count == 1 {
		return "1 copy"
	}
	return fmt.Sprintf("%d copies", count)
}
