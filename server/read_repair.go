package server

import (
	"context"
	"errors"
	"fmt"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/store"
	"github.com/hoarddb/hoarddb-server/transport"
)

// Versions and quorum reads (item #4). Design: the read-repair-design record.
//
// A write is stamped with a version packed from the bucket's term and the
// origin's log sequence of the entry that produced it (packVersion), so a
// quorum read can tell which copy of a key is freshest and repair a stale
// replica, across owner changes too. The version lives in a count-neutral
// side-key beside the document, never inside the user data, so the read path
// keeps handing stored bytes through untouched.

type versionCtxKey struct{}

// withWriteVersion attaches a write's packed version to a context so the
// store stamping path can write the read-repair version side-key. It is set in
// applyLocal, after the WAL has assigned the sequence, and in replay — client
// and single-node dispatches carry no version and write without one.
func withWriteVersion(ctx context.Context, version uint64) context.Context {
	return context.WithValue(ctx, versionCtxKey{}, version)
}

// writeVersionFrom returns the version attached by withWriteVersion, or 0
// when the dispatch did not come from the replicated write path. Every
// replicating hash and btree writer stamps it: one that wrote 0 would leave
// the previous write's version in place.
func writeVersionFrom(ctx context.Context) uint64 {
	version, _ := ctx.Value(versionCtxKey{}).(uint64)
	return version
}

type applySeqCtxKey struct{}

type replayCtxKey struct{}

// withApplySeq attaches this node's own WAL sequence for the entry being
// applied: what the bucket's applied_seq, the create floor and the DDL gate
// compare against. On an owner it is the write's sequence; on a replica it is
// the sequence this node's own log gave the entry, which is not the owner's
// (build doc SA-17) — that one is the write version, withWriteVersion's.
func withApplySeq(ctx context.Context, seq uint64) context.Context {
	return context.WithValue(ctx, applySeqCtxKey{}, seq)
}

// applySeqFrom returns the apply sequence, or 0 when there is none: a
// standalone node has no WAL.
func applySeqFrom(ctx context.Context) uint64 {
	seq, _ := ctx.Value(applySeqCtxKey{}).(uint64)
	return seq
}

// withReplay marks a dispatch as WAL replay, where an entry at or below its
// bucket's applied_seq is skipped rather than refused (store.Gate).
func withReplay(ctx context.Context) context.Context {
	return context.WithValue(ctx, replayCtxKey{}, true)
}

// isReplay reports whether a dispatch is WAL replay.
func isReplay(ctx context.Context) bool {
	replay, _ := ctx.Value(replayCtxKey{}).(bool)
	return replay
}

type recordFailuresCtxKey struct{}

type commutesCtxKey struct{}

// recordsFailures reports whether withRecordFailures marked the apply.
func recordsFailures(ctx context.Context) bool {
	record, _ := ctx.Value(recordFailuresCtxKey{}).(bool)
	return record
}

type ownerCommittedCtxKey struct{}

// ownerCommitted reports whether withOwnerCommitted marked the apply.
func ownerCommitted(ctx context.Context) bool {
	committed, _ := ctx.Value(ownerCommittedCtxKey{}).(bool)
	return committed
}

type ownerDecidedCtxKey struct{}

// ownerDecidedFrom is the verdict withOwnerDecided attached, or none.
func ownerDecidedFrom(ctx context.Context) store.OwnerDecision {
	decided, _ := ctx.Value(ownerDecidedCtxKey{}).(store.OwnerDecision)
	return decided
}

type applyOutcomeCtxKey struct{}

// applyOutcome carries a store failure out of a handler, whose own failures
// travel inside its response frame and never as a Go error.
type applyOutcome struct {
	storeFailure error
	// tooLarge is the store's refusal of a batch over its atomic bound. The
	// bound follows each node's memtable, so a replica with a larger one
	// applies the entry this node refused.
	tooLarge bool
	// overBound is a batch put refused as too large, with what the client sent
	// (noteOverBoundBatch). It is read only where the answer to a client is
	// built (overBoundAnswer); an apply of a replica or a replay reads tooLarge.
	overBound *batchTooLargeRefusal
	// anotherIncarnation is a replica's refusal of a create of a bucket it
	// holds in another incarnation (10a.6): the held and the created one.
	anotherIncarnation *incarnationMismatch
	// lineage is the store's answer by the receiver's rule (10b.2): the copy
	// already holds the entry, or it is of another term.
	lineage error
	// committed is an apply of the request that the store carried out. An
	// error answered after it is not a refusal of a write that never
	// happened, so refusedBeforeApply leaves it as it is.
	committed bool
	// heldUnknownID is an insert the owner applied over an _id_ this copy
	// already held (store.ApplyInfo.NoteHeldID): the put went ahead, so the
	// copies agree, and the caller logs and counts that they did not.
	heldUnknownID bool
	// noted is set once noteApplyOutcome ran: the handler reached the store
	// (or settled the record itself), so a failure it answered is not a
	// refusal made before the store.
	noted bool
}

// incarnationMismatch is a held copy's incarnation and a create's.
type incarnationMismatch struct {
	held, created uint64
}

// withApplyOutcome attaches a sink noteApplyOutcome fills when the store
// failed the apply. The replica path reads it: spec §4.4 rule 5 has a replica
// answer the owner's push with Success false for a store failure, so that the
// owner re-sends the entry, and a failure reported only inside the handler's
// response frame would be acknowledged as applied.
func withApplyOutcome(ctx context.Context) (context.Context, *applyOutcome) {
	outcome := &applyOutcome{}
	return context.WithValue(ctx, applyOutcomeCtxKey{}, outcome), outcome
}

// applyOutcomeFrom returns the sink withApplyOutcome attached, or nil.
func applyOutcomeFrom(ctx context.Context) *applyOutcome {
	outcome, _ := ctx.Value(applyOutcomeCtxKey{}).(*applyOutcome)
	return outcome
}

// applyInfoFrom is what the store needs to know about the entry being
// applied: this node's sequence for it, whether it is replay, whether a store
// failure is recorded, whether its owner committed it and its owner's verdict
// on it, its origin's sequence and whether this node is the origin, the log's
// first sequence, and — on replay — whether it commutes with the bucket's
// later writes.
func applyInfoFrom(ctx context.Context, s *Server) store.ApplyInfo {
	applied := lineageFrom(ctx)
	info := store.ApplyInfo{
		Seq:            applySeqFrom(ctx),
		Replay:         isReplay(ctx),
		Record:         recordsFailures(ctx),
		OwnerCommitted: ownerCommitted(ctx),
		OwnerDecided:   ownerDecidedFrom(ctx),
		OriginSeq:      applied.originSeq,
		Origin:         applied.originated,
	}
	// Only an insert the owner applied can find a key its owner did not hold.
	if outcome := applyOutcomeFrom(ctx); outcome != nil && info.OwnerDecided == store.OwnerApplied {
		info.NoteHeldID = func() { outcome.heldUnknownID = true }
	}
	if judged, ok := entryTermFrom(ctx); ok {
		info.Term, info.CheckLineage, info.CheckPosition = judged.term, true, judged.checkPosition
	}
	if commutes, ok := ctx.Value(commutesCtxKey{}).(func(uint64) bool); ok {
		info.Commutes = commutes
	}
	if info.Record {
		info.NoteCommitAbove = largeCommitBytes
		info.NoteCommitAboveEntries = largeCommitEntries
	}
	return info
}

// versionedAnswer is the raw read of a key: the stored document and its
// version.
type versionedAnswer struct {
	found   bool
	data    bson.Raw
	version uint64
}

// versionedFind returns the stored document and its read-repair version for a
// key, without stripping anything, for the internal quorum path. A bucket this
// node does not have is an error, which the coordinator treats as "not a holder
// of the data yet" and skips without repairing (that is the sweep's job).
func (s *Server) versionedFind(database, bucket, key string) (bool, bson.Raw, uint64, error) {
	answer, err := s.versionedRead(database, bucket, key)
	return answer.found, answer.data, answer.version, err
}

// versionedRead reads a key, its version and the copy's lineage from one
// snapshot: a position read from another snapshot could cover a put applied
// between the two reads, and a consistent get would then read the put's key
// as absent at a position past it. On a cluster member the answer also
// carries this node's epoch, and on the bucket's owner whether it has taken
// the bucket over and whether its log is shorter than its position. A
// standalone node has no lineage to report.
func (s *Server) versionedRead(database, bucket, key string) (versionedAnswer, error) {
	b, snap, err := s.resolveForRead(database, bucket)
	if err != nil {
		return versionedAnswer{}, err
	}
	defer snap.Discard()
	return readStoredVersion(b, key)
}

// readStoredVersion reads a hash or btree document and its version side-key
// from a bucket view built over one snapshot.
func readStoredVersion(b *inMemoryBucket, key string) (versionedAnswer, error) {
	var (
		raw []byte
		err error
	)
	switch b.bucketType {
	case BucketTypeHash:
		raw, err = b.hashStore.Get(key)
	case BucketTypeBTree:
		raw, err = b.btreeStore.Get(key)
	default:
		return versionedAnswer{}, wrongTypeSentence(fmt.Sprintf("consistent get is not supported for bucket type %s.", b.bucketType), b.bucketType)
	}
	if err != nil || raw == nil {
		return versionedAnswer{}, err
	}
	var version uint64
	if b.bucketType == BucketTypeHash {
		version, err = b.hashStore.GetVersion(key)
	} else {
		version, err = b.btreeStore.GetVersion(key)
	}
	if err != nil {
		return versionedAnswer{}, err
	}
	return versionedAnswer{found: true, data: bson.Raw(raw), version: version}, nil
}

// handleConsistentGet is the opt-in quorum read (`consistent get`). It reads
// the key from every distinct holder in the bucket's replica set, the owner
// first, and compares only copies of the incarnation the owner serves. While a
// member runs an older build, or a holder answers at another membership epoch,
// it refuses; while the owner cannot be read, it answers only if every other
// holder answered and they agree. A settled owner's absence outranks every
// copy at or below its position, which a bounded delete then removes;
// otherwise it returns the freshest copy and repairs any holder that returned
// a stale or missing copy by propagating the fresh value through the owner.
func handleConsistentGet(ctx context.Context, frame *transport.Frame, s *Server) (*transport.Frame, error) {
	var req ConsistentGetRequest
	if err := bson.Unmarshal(frame.Payload, &req); err != nil {
		return errorFrame(frame, err), nil
	}
	if req.Key == "" {
		return nodeResponse(transport.OpConsistentGet, frame, ConsistentGetResponse{Message: "key required"}, nil)
	}

	// The legacy core has no quorum; answer the local raw read.
	found, data, version, err := s.versionedFind(req.Database, req.Bucket, req.Key)
	// A missing bucket or a wrong store type is the refusal every other
	// verb answers (BUG-0469), not a found:false a driver reads as a miss.
	if errors.Is(err, ErrWrongBucketType) || errors.Is(err, ErrBucketNotFound) || errors.Is(err, ErrDatabaseNotFound) {
		return errorResponse(frame, err)
	}
	if err != nil {
		s.logKeyReadFailure(err)
		return nodeResponse(transport.OpConsistentGet, frame, ConsistentGetResponse{Message: err.Error()}, nil)
	}
	return nodeResponse(transport.OpConsistentGet, frame, ConsistentGetResponse{Found: found, Data: data, Version: version}, nil)
}
