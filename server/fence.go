package server

import (
	"context"
	"sync"
	"sync/atomic"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/transport"
)

// The apply fence (shared-storage spec §5.2.2, "Where the fence is taken").
//
// One fence per bucket per node, owned by Server so a standalone node has
// one too. Writers hold it shared; a drop holds it exclusively, so it waits
// out every in-flight write to the bucket and no new write starts until the
// drop has returned. No handler takes a fence: handlers run inside one, taken
// at exactly these sites — Cluster.applyAsOwner and Cluster.applyAsReplica on
// a cluster, fencedDispatch for the three standalone entry points,
// Cluster.snapshotBucket (exclusive) and Cluster.materializeBucket (shared).
// Replay runs before the node serves and takes none.
//
// The map is reference-counted and an entry is deleted when its last holder
// or waiter leaves, so it is bounded by operations in flight, not by names
// ever written (N-12). Keyed by the bucket's placement key, as placement is
//: two same-named buckets in different databases have their own
// fences, so a snapshot or a drop of one no longer stalls writes to the other.
//
// Lock order: fence → data.mu → db.mu → bucket.mu; the allocator's mutex is a
// leaf below all four.

// dispatchApplyHook, when set, runs in fencedDispatch inside the fence, just
// before the frame is dispatched. Tests use it to hold a write mid-apply. Nil
// in production.
var dispatchApplyHook atomic.Pointer[func(*transport.Frame)]

// beforeOneMemberFenceHook, when set, runs in Server.dispatchInFence after the
// door's checks and the spread router's, just before the bucket's fence is
// taken, and may block: a test holds a write there while its bucket is dropped
// and created again spread. Nil in production.
var beforeOneMemberFenceHook atomic.Pointer[func(*transport.Frame)]

type fenceMode int

const (
	fenceShared fenceMode = iota
	fenceExclusive
)

// fenceEntry is one bucket's fence.
type fenceEntry struct {
	mu sync.RWMutex
	// refs counts holders and waiters, under Server.fenceMapMu. A waiter holds
	// a reference, so no entry is deleted under anyone.
	refs int
}

// fenceHold is one acquisition of a fence.
type fenceHold struct {
	s     *Server
	key   placementKey
	entry *fenceEntry
	mode  fenceMode
}

// fenceModeFor is the one place a fence's mode is chosen: exclusive for a
// bucket drop, a bucket create and a factor alter, shared for every other
// mutation. A create decides whether the name exists, and can drop a copy of
// it held from an earlier incarnation of its database (G-6 (d)), so nothing
// else of the bucket may run beside it. An alter changes who every later entry
// of the bucket is addressed to, so every write admitted before it has applied
// and routed, and none is admitted until its factor is in place
// (bucket-replication-rev8-spec §6.2 rule F2).
func fenceModeFor(op transport.Opcode) fenceMode {
	if op == transport.OpDeleteBucket || op == transport.OpCreateBucket || op == transport.OpAlterBucket {
		return fenceExclusive
	}
	return fenceShared
}

// acquireFence takes the fence of the bucket placed by key in mode and returns
// the hold, which the caller must release.
func (s *Server) acquireFence(key placementKey, mode fenceMode) *fenceHold {
	entry := s.referenceFence(key)
	if mode == fenceExclusive {
		entry.mu.Lock()
	} else {
		entry.mu.RLock()
	}
	return &fenceHold{s: s, key: key, entry: entry, mode: mode}
}

// referenceFence returns the fence of the bucket placed by key, created if
// nobody holds or waits for it, with one more reference counted.
func (s *Server) referenceFence(key placementKey) *fenceEntry {
	s.fenceMapMu.Lock()
	defer s.fenceMapMu.Unlock()
	if s.fences == nil {
		s.fences = make(map[placementKey]*fenceEntry)
	}
	entry, ok := s.fences[key]
	if !ok {
		entry = &fenceEntry{}
		s.fences[key] = entry
	}
	entry.refs++
	return entry
}

// dereferenceFence drops one reference to entry, deleting it when nobody else
// holds or waits for it.
func (s *Server) dereferenceFence(key placementKey, entry *fenceEntry) {
	s.fenceMapMu.Lock()
	defer s.fenceMapMu.Unlock()
	entry.refs--
	if entry.refs == 0 {
		delete(s.fences, key)
	}
}

// release unlocks the fence and drops the hold's reference, deleting the
// entry when nobody else holds or waits for it.
func (h *fenceHold) release() {
	if h.mode == fenceExclusive {
		h.entry.mu.Unlock()
	} else {
		h.entry.mu.RUnlock()
	}
	h.s.dereferenceFence(h.key, h.entry)
}

// fencedDispatch is Server.dispatch inside the fence, for the standalone entry
// points: NewHandler with clustering off, and restore's routeOrdinaryWrite and
// routeOrdinaryDDL. A mutation scoped to a bucket takes that bucket's fence in
// fenceModeFor's mode; database-level DDL, scoped to no bucket, takes the
// database's own (database, "") fence shared. Reads and unscoped frames pass straight through: readers do
// not take the fence (spec §5.2.2). Never call it from a path already inside a
// fence — Cluster.applyLocal is, and taking it again there is C-01.
//
// A data write's refusal leaves here with write_outcome not_applied when
// nothing of it reached the store (refusedBeforeApply): this is the one
// function every write on a node that does not route passes through, as
// Cluster.handlerRefusalWithOutcome is on a bucket's owner.
func (s *Server) fencedDispatch(ctx context.Context, frame *transport.Frame) (*transport.Frame, error) {
	return dispatchStampingRefusal(ctx, frame, s.dispatchInFence)
}

// dispatchStampingRefusal runs dispatch for frame and, for a data write, gives
// its refusal write_outcome not_applied when nothing of it reached the store:
// the request's applies report to a sink of their own, which refusedBeforeApply
// reads. Any other frame is dispatched as it is, and pays for no sink.
func dispatchStampingRefusal(ctx context.Context, frame *transport.Frame, dispatch func(context.Context, *transport.Frame) (*transport.Frame, error)) (*transport.Frame, error) {
	if !isDataWrite(frame.Opcode) {
		return dispatch(ctx, frame)
	}
	applyCtx, applied := withApplyOutcome(ctx)
	reply, err := dispatch(applyCtx, frame)
	if err != nil {
		return reply, err
	}
	return refusedBeforeApply(frame.Opcode, overBoundAnswer(frame, reply, applied), applied), nil
}

// dispatchInFence is fencedDispatch's dispatch: the request's own refusals,
// then Server.dispatch inside the bucket's fence.
func (s *Server) dispatchInFence(ctx context.Context, frame *transport.Frame) (*transport.Frame, error) {
	meta := decodeFrameMeta(frame.Payload)
	// A write concern means nothing to a node with no one to wait for, but a
	// word it does not know is refused as a cluster refuses it, so an
	// application tested on one node meets no new error on the cluster
	// (Cluster.handleClientFrame).
	if _, wcErr := meta.writeConcern(); wcErr != nil {
		if replicationRequired(frame.Opcode) {
			wcErr = withOutcome(outcomeNotApplied, wcErr)
		}
		return errorFrame(frame, wcErr), nil
	}
	if !replicationRequired(frame.Opcode) {
		// A node with no cluster (the ring, and zero config) is its spread
		// buckets' router: their reads are routed, never answered from a
		// template. Asking the old replicated mode's member door here went
		// with the mode (slice 6a).
		return s.dispatchRoutingSpread(ctx, frame, meta)
	}
	bucket, database := meta.scope(frame.Opcode)
	if bucket == "" && database == "" {
		return s.dispatch(ctx, frame)
	}
	// A filtered update of a spread bucket is refused at the client's door
	// (build step 12c); Cluster.prepareClientWrite asks the same on a node
	// that routes.
	if frame.Opcode == transport.OpUpdate && meta.scansBucket() {
		if refusal, _ := s.filteredUpdateRefusal(database, bucket); refusal != nil {
			return errorFrame(frame, withOutcome(outcomeNotApplied, refusal)), nil
		}
	}
	// A node that does not route is its own owner: it judges a create's shape
	// here (the name length and the replication factor), before anything is
	// dispatched, as Cluster.applyAsOwner does for a
	// node that does.
	if frame.Opcode == transport.OpCreateDB {
		if reason := clientNameRefusal(frame.Opcode, frame.Payload); reason != nil {
			return respond(frame, transport.OpCreateDB, &CreateDatabaseResponse{Success: false, Message: reason.Error()})
		}
	}
	if frame.Opcode == transport.OpDeclareStoreFields {
		if reason := clientNameRefusal(frame.Opcode, frame.Payload); reason != nil {
			return errorFrame(frame, withOutcome(outcomeNotApplied, reason)), nil
		}
	}
	if frame.Opcode == transport.OpCreateBucket {
		var req CreateBucketRequest
		if err := bson.Unmarshal(frame.Payload, &req); err == nil {
			if reason := s.createShapeRefusal(req); reason != nil {
				return respond(frame, transport.OpCreateBucket, &CreateBucketResponse{Success: false, Message: reason.Error()})
			}
		}
	}
	if frame.Opcode == transport.OpAlterBucket {
		if req, err := decodeAlter(frame.Payload); err == nil {
			if reason := s.alterShapeRefusal(req); reason != "" {
				return respond(frame, transport.OpAlterBucket, &AlterBucketResponse{Success: false, ReplicationFactor: req.ReplicationFactor, Message: reason})
			}
		}
	}
	// The door is where now() is fixed on a node that logs nothing, as
	// resolveDocumentIDs fixes it before the log on a node that does; the
	// handlers read no clock.
	stamped, err := resolveNowAtTheDoor(frame.Opcode, frame.Payload)
	if err != nil {
		return errorFrame(frame, withOutcome(outcomeNotApplied, err)), nil
	}
	if stamped != nil {
		stampedFrame := *frame
		stampedFrame.Payload = stamped
		frame = &stampedFrame
	}
	// The one-member door's router (spread MVP note, section 2.1, B2): a
	// client's write of a spread template goes to its part, here, after the
	// door's admission and before any fence, which the router does not hold
	// (spread_gate.go). The parts go through fencedDispatch, each under its
	// own fence.
	if answer, routed := s.routeSpreadAtOneMember(ctx, frame, database, bucket); routed {
		return answer, nil
	}
	if hook := beforeOneMemberFenceHook.Load(); hook != nil {
		(*hook)(frame)
	}
	// A node with no cluster takes the fence as the bucket's owner; taking it
	// through Cluster for a removal-left-alone node was the old replicated
	// mode's door (BUG-0630) and went with the mode (slice 6a).
	hold := s.acquireFence(placementOf(database, bucket), fenceModeFor(frame.Opcode))
	defer hold.release()
	// The router's check above ran before the fence; a drop and a spread
	// create of the name may have landed since (spreadTemplateUnderFence).
	if err := s.spreadTemplateUnderFence(ctx, frame.Opcode, database, bucket, hold.key); err != nil {
		return errorFrame(frame, err), nil
	}
	if hook := dispatchApplyHook.Load(); hook != nil {
		(*hook)(frame)
	}
	return s.dispatch(ctx, frame)
}
