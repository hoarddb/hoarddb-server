package wire

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"
	"github.com/hoarddb/hoarddb-bson/bson/bsontype"
	"github.com/hoarddb/hoarddb-bson/x/bsonx/bsoncore"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
	"github.com/hoarddb/hoarddb-server/store"
	"github.com/hoarddb/hoarddb-server/transport"
)

// This file is the single-node binding of the client wire: the dispatcher that takes an
// authenticated RING_KEYED, RING_LIST, RING_COUNT, RING_ADMIN or RING_TOPOLOGY frame and answers
// it from a Node. It lives in package wire, beside Node, because the dispatch needs Node's
// resolved buckets, and wire already imports transport (the server package dispatches the legacy
// opcodes with a switch of its own; the ring has no database name on its requests and so cannot
// pass that package's per-database gate). It starts no goroutine: the transport runs each frame
// on its own, with its own exit path, and a handler returns when its frame is answered.

// ringServer answers ring frames from one node, for the sessions its authorizer admits.
type ringServer struct {
	node  *Node
	authz RingAuthorizer
	// adminMu serializes create_database: Node.CreateDatabase reads the next database id
	// before it proposes, so two concurrent creates would both read the same id.
	adminMu sync.Mutex
	// facts are what describe_node reports that only the server process knows.
	facts RingNodeFacts
	// membership is the node-side behaviour of the membership commands; NoMembership unless WithMembership says otherwise.
	membership MembershipOps
	// upgrade is the node-side behaviour of upgrade_status and finalize; NoUpgrade unless WithUpgrade says otherwise.
	upgrade UpgradeOps
	// users is the node-side behaviour of the user commands; NoUserAdmin unless WithUserAdmin says otherwise.
	users UserAdmin
	// resultBudget is the bytes of answers one RING_BATCH reply keeps whole; see chargeBatchAnswers.
	resultBudget int64
	// elementCeiling is the most bytes one pop or take answer can add to a reply. The dedupe
	// window caps a stored answer at maxResultBytes (popFit trims a pop {n} to it), so that cap
	// plus the reply's own members is the whole bound; raising the cap raises this with it.
	elementCeiling int64
	// expandFetch and expandOwner replace the far read and the owner lookup of an expand; nil
	// means the node's own. Tests set them to count reads per owner or to fail one.
	expandFetch expandFetcher
	expandOwner func(ref bucketRef, slot uint16) string
	// expandBytes lowers the byte ceiling of an expanded page; 0 means the page ceiling.
	expandBytes int64
	// bucketLookup replaces Node.bucketByID in admission; nil means the node's own. Tests set it
	// to count the lookups of a frame.
	bucketLookup func(ctx context.Context, bucketID uint64, admit func(database, bucket string) error) (bucketRef, error)
	// manyFetch and manyOwner replace the read and the owner lookup of a get-many key; nil means
	// the node's own (Node.readDocumentFrom and the owner table). manyHeld, when set, is told the
	// bytes of answers a get-many frame holds each time a read lands. Tests set them.
	manyFetch expandFetcher
	manyOwner func(ref bucketRef, slot uint16) string
	manyHeld  func(bytes int64)
	// batchWorkers runs the operations of RING_BATCH frames on kept goroutines (runGroup).
	batchWorkers *batchWorkerPool
}

// ringReplyEnvelopeBytes is the room a reply's own members (outcome, epoch, lease, position and
// the answer's framing) take beside the elements it carries.
const ringReplyEnvelopeBytes = 4096

// NewRingHandler returns the transport.RequestHandler that serves the ring opcodes on
// node and hands every other frame, AUTH included, to next. The transport has already
// held an unauthenticated connection to AUTH and PING, so a ring frame reaches this
// handler only on an authenticated session. authz decides what that session may do
// (see RingAuthorizer); there is no default, so a nil authz is an error, not allow-all.
func NewRingHandler(node *Node, next transport.RequestHandler, authz RingAuthorizer, options ...RingOption) (transport.RequestHandler, error) {
	if authz == nil {
		return nil, errNoRingAuthorizer
	}
	server := &ringServer{node: node, authz: authz, facts: defaultNodeFacts(), membership: NoMembership{}, upgrade: NoUpgrade{}, users: NoUserAdmin{}, resultBudget: maxRingBatchBudget, elementCeiling: maxResultBytes + ringReplyEnvelopeBytes,
		batchWorkers: newBatchWorkerPool(batchWorkerIdle)}
	for _, option := range options {
		option(server)
	}
	return func(ctx context.Context, frame *transport.Frame) (*transport.Frame, error) {
		switch frame.Opcode {
		case transport.OpRingKeyed:
			return server.keyed(ctx, frame)
		case transport.OpRingBatch:
			return server.batch(ctx, frame)
		case transport.OpRingGetMany:
			return server.getMany(ctx, frame)
		case transport.OpRingList:
			return server.list(ctx, frame)
		case transport.OpRingCount:
			return server.count(ctx, frame)
		case transport.OpRingAdmin:
			return server.admin(ctx, frame)
		case transport.OpRingTopology:
			return server.topology(ctx, frame)
		}
		return next(ctx, frame)
	}, nil
}

// ringDetailed is an error that carries the structured detail of its code.
type ringDetailed struct {
	err    *cluster.Error
	detail cluster.Detail
}

func (e *ringDetailed) Error() string { return e.err.Error() }
func (e *ringDetailed) Unwrap() error { return e.err }

// failure turns err into the OpError frame answering frame: a BSON payload with the detail the code
// defines. An error that is not a ring refusal is UNAVAILABLE with its text. It never writes
// write_outcome: a read or list frame is not a write. A keyed write answers through writeFailure,
// and a state-changing admin verb through adminFailure, which gives it the boundary of its command.
// It returns an error only when even the short fallback text cannot be encoded, which the transport
// answers as an internal error. A refusal it answers is counted by its code, once, here: this is
// where a lone frame's answer is built, so the counter and the frame say the same code.
func (s *ringServer) failure(frame *transport.Frame, err error) (*transport.Frame, error) {
	return s.refusalFrame(frame, ringRefusalOf(err))
}

// writeFailure is failure for the error of a keyed write: an UNAVAILABLE carries write_outcome, the
// word the site that built the error tagged it with, unknown when no site did; without it the caller
// cannot know whether the write took effect.
func (s *ringServer) writeFailure(frame *transport.Frame, err error) (*transport.Frame, error) {
	return s.refusalFrame(frame, ringWriteRefusalOf(err))
}

func (s *ringServer) refusalFrame(frame *transport.Frame, refusal RingError) (*transport.Frame, error) {
	payload, encodeErr := EncodeRingError(refusal)
	if encodeErr != nil {
		// The text or the detail did not fit the wire form: keep the code, say so.
		payload, encodeErr = EncodeRingError(ringShortRefusal(refusal))
	}
	if encodeErr != nil {
		return nil, fmt.Errorf("encoding the error frame for opcode %s: %w", frame.Opcode, encodeErr)
	}
	s.node.observeRingRefusal(refusal.Code)
	return transport.NewFrameWithID(transport.OpError, frame.RequestID, payload), nil
}

// ringRefusalOf is the RingError an error is answered with: the ring refusal it is, with
// the detail its code defines, or UNAVAILABLE with its text.
func ringRefusalOf(err error) RingError {
	refusal := RingError{Code: cluster.CodeUnavailable, Message: err.Error()}
	var coded *cluster.Error
	if errors.As(err, &coded) && ringCodeRegistered(coded.Code) && coded.Message != "" {
		refusal = RingError{Code: coded.Code, Message: coded.Message}
	}
	var detailed *ringDetailed
	if errors.As(err, &detailed) && detailed.err.Code == refusal.Code {
		detail := detailed.detail
		refusal.Detail = &detail
	}
	return refusal
}

// ringWriteRefusalOf is ringRefusalOf for an error that answers a keyed write or a batch operation.
func ringWriteRefusalOf(err error) RingError {
	refusal := ringRefusalOf(err)
	if refusal.Code == cluster.CodeUnavailable {
		// Only UNAVAILABLE is ambiguous about a write; every other code is decided before it took effect.
		refusal.WriteOutcome, _ = outcomeOf(err)
	}
	return refusal
}

// ringShortRefusal is the answer for a refusal whose full text or detail does not fit the wire form. It
// keeps the write outcome, which the text no longer says.
func ringShortRefusal(refusal RingError) RingError {
	return RingError{Code: refusal.Code, WriteOutcome: refusal.WriteOutcome, Message: fmt.Sprintf(
		"%s: the full message does not fit an error frame. Retry the request; a retry with the same request id is safe", refusal.Code)}
}

func (s *ringServer) keyed(ctx context.Context, frame *transport.Frame) (*transport.Frame, error) {
	req, err := DecodeRingKeyed(frame.Payload)
	if err != nil {
		return s.failure(frame, err)
	}
	reply, err := s.serve(ctx, frame.RequestID, req)
	if err != nil {
		if req.Read == nil {
			return s.writeFailure(frame, err)
		}
		return s.failure(frame, err)
	}
	payload, err := EncodeRingReply(reply)
	if err != nil {
		return s.failure(frame, err)
	}
	return transport.NewFrameWithID(transport.OpRingReply, frame.RequestID, payload), nil
}

// ringBatchPos is where a keyed request sits in its client batch. The zero value is a lone
// request, which the owner keys as index 0 of a batch of 0, the same dedupe entry as index 0
// of a batch of one.
type ringBatchPos struct {
	index uint8
	size  int
}

// serve runs one decoded keyed request: it resolves the bucket by id, checks the client's
// epoch and calls the Node method of the class.
func (s *ringServer) serve(ctx context.Context, requestID [16]byte, req RingKeyedRequest) (RingReply, error) {
	ref, err := s.admit(ctx, req)
	if err != nil {
		if req.Read == nil {
			// Admission ends before any position is taken, so a write it refuses was not applied.
			err = notApplied(err)
		}
		return RingReply{}, err
	}
	return s.execute(ctx, ref, requestID, req, ringBatchPos{})
}

// admit is everything a keyed request must pass before it touches the bucket: the class-only
// authorization, the bucket by id with the per-bucket authorization, and the client's epoch.
// A batch runs it once per operation and never once per frame, so a frame cannot widen a grant.
func (s *ringServer) admit(ctx context.Context, req RingKeyedRequest) (bucketRef, error) {
	return s.admitIn(ctx, req, nil)
}

// admitMemo is what one frame already learned about the bucket ids its operations name.
type admitMemo struct {
	found map[uint64]bucketRef
	// refused holds the refusal of an id the lookup did not resolve (no bucket has it, it was
	// dropped, or a database could not be asked), so the frame pays that lookup once per id. It is
	// nil when refusals are not remembered. A refusal is per class: the lookup asks about the
	// operation's class, so a bucket refused for get_fields may still be read by get.
	refused map[admitRefusalKey]error
	// caughtUp marks a database this frame has caught the node up for (BUG-1186): one catch-up per
	// frame and database, so a frame of N operations under a header version no declaration has costs
	// one read-index round and not N. Every found entry of that database was resolved after it.
	caughtUp map[uint64]bool
	// behind holds the failure of this frame's catch-up, by database: one catch-up per frame and
	// database whether it succeeds or fails, so a frame over many buckets of a database the node
	// cannot catch up for waits the bound once, not once per bucket. The failure names no bucket; each
	// operation words it with its own (Node.wordCatchUp).
	behind map[uint64]error
}

// admitRefusalKey names a remembered refusal: the bucket id the lookup did not resolve for one
// class of operation.
type admitRefusalKey struct {
	bucketID uint64
	class    byte
}

// newAdmitMemo returns an empty memo; refusals says whether it remembers refused ids too.
func newAdmitMemo(refusals bool) *admitMemo {
	memo := &admitMemo{found: map[uint64]bucketRef{}, caughtUp: map[uint64]bool{}, behind: map[uint64]error{}}
	if refusals {
		memo.refused = map[admitRefusalKey]error{}
	}
	return memo
}

// admitIn is admit with a memo of the buckets this frame already resolved. A memo hit skips only
// the lookup of the bucket by id: the class-only ask, the ask about the bucket's database and
// bucket, and the epoch check are made again for every operation. A remembered refusal is the
// refusal the lookup gave, which names neither a database nor a bucket.
func (s *ringServer) admitIn(ctx context.Context, req RingKeyedRequest, memo *admitMemo) (bucketRef, error) {
	class, bucketID, encID := req.Op.Class, req.Op.BucketID, req.Op.EncID
	if req.Read != nil {
		class, bucketID, encID = req.Read.Class, req.Read.BucketID, req.Read.EncID
	}
	// Before authorization: an operation a refused grant answers is still an operation the
	// client attempted, and the count says what the node was asked to do.
	s.node.observeRingClass(class)
	// A session that holds this access nowhere learns nothing: it is refused before any
	// lookup, and the class refusals below are for sessions that may use the bucket.
	if err := s.authz.Authorize(ctx, RingAccess{Class: class}); err != nil {
		return bucketRef{}, ringDenied()
	}
	resolve := func() (bucketRef, error) {
		lookup := s.node.bucketByID
		if s.bucketLookup != nil {
			lookup = s.bucketLookup
		}
		ref, err := lookup(ctx, bucketID, func(database, bucket string) error {
			return s.authz.Authorize(ctx, RingAccess{Database: database, Bucket: bucket, Class: class})
		})
		if err != nil {
			if memo != nil && memo.refused != nil {
				memo.refused[admitRefusalKey{bucketID, class}] = err
			}
			return bucketRef{}, err
		}
		if memo != nil {
			memo.found[bucketID] = ref
		}
		return ref, nil
	}
	var ref bucketRef
	known := false
	if memo != nil {
		if refusal, refused := memo.refused[admitRefusalKey{bucketID, class}]; refused {
			return bucketRef{}, refusal
		}
		ref, known = memo.found[bucketID]
	}
	if known {
		if err := s.authz.Authorize(ctx, RingAccess{Database: ref.db, Bucket: ref.name, Class: class}); err != nil {
			return bucketRef{}, ringDenied()
		}
	} else {
		var err error
		if ref, err = resolve(); err != nil {
			return bucketRef{}, err
		}
	}
	if err := s.node.checkClientEpoch(req.Prologue.Epoch, ref, encID); err != nil {
		return bucketRef{}, err
	}
	if req.declVersion() > ref.version {
		return s.admitAhead(ctx, req, ref, memo, resolve)
	}
	return ref, nil
}

// declVersion is the declaration version the request's header carries: the version of the table its
// client built the field ids from.
func (req RingKeyedRequest) declVersion() int64 {
	if req.Read != nil {
		return req.Read.DeclVersion
	}
	return req.Op.DeclVersion
}

// admitAhead admits a request whose header carries a declaration version above this node's table for
// the bucket: the client has seen a declaration this node has not published, which is evidence the node
// is behind (BUG-1186). The node catches up with the cluster's committed schema, once per frame and
// database, resolves the bucket again and answers with the new bucket, so every later step of the
// request (the client's half of the schema fence, the field ids, the op's own header) is judged by the
// table the catch-up brought and never by the one before it. The epoch is checked again because the
// catch-up applies membership changes too.
//
// It admits nothing by itself: a write still passes checkDeclaredVersion against the bucket returned
// here, which requires the header to equal that table's version. A header still above the node's after
// the catch-up names a version no committed declaration has (a describe hands out published versions
// only, and the catch-up covers every change committed before the frame arrived), so the request is
// refused, with no further round for the rest of the frame.
func (s *ringServer) admitAhead(ctx context.Context, req RingKeyedRequest, ref bucketRef, memo *admitMemo, resolve func() (bucketRef, error)) (bucketRef, error) {
	ran, err := s.catchUpFrame(ctx, ref, req.Read == nil, memo)
	if err != nil {
		return bucketRef{}, err
	}
	if ran {
		if ref, err = resolve(); err != nil {
			return bucketRef{}, err
		}
		encID := req.Op.EncID
		if req.Read != nil {
			encID = req.Read.EncID
		}
		if err := s.node.checkClientEpoch(req.Prologue.Epoch, ref, encID); err != nil {
			return bucketRef{}, err
		}
	}
	if sent := req.declVersion(); sent > ref.version {
		return bucketRef{}, &cluster.Error{Code: cluster.CodeSchemaNotCurrent, Message: cluster.CodeSchemaNotCurrent.Text(cluster.CondClientDeclarationAhead, map[string]string{
			"db": ref.db, "bucket": ref.name, "d": strconv.FormatInt(sent, 10), "s": strconv.FormatInt(ref.version, 10),
		})}
	}
	return ref, nil
}

// catchUpFrame catches the node up with the cluster's committed schema for ref's database, once per frame
// and database: ran is false when this frame already did (the memo says so) and true when this call did,
// in which case the frame's earlier entries of the database are dropped, because they are the table the
// node was behind with. A failed catch-up is remembered for the frame too, so a frame over many buckets
// of a database the node cannot catch up for waits the bound once; each operation words the failure with
// its own bucket.
func (s *ringServer) catchUpFrame(ctx context.Context, ref bucketRef, forWrite bool, memo *admitMemo) (ran bool, err error) {
	if memo != nil && memo.caughtUp[ref.dbID] {
		return false, nil
	}
	target := catchUpTarget{db: ref.db, bucket: ref.name, forWrite: forWrite}
	var failure error
	failed := false
	if memo != nil {
		failure, failed = memo.behind[ref.dbID]
	}
	if !failed {
		if failure = s.node.catchUp(ctx, s.node.pacedRound, ref.dbID, ref.db); failure != nil && memo != nil {
			memo.behind[ref.dbID] = failure
		}
	}
	if failure != nil {
		return false, s.node.wordCatchUp(failure, target)
	}
	if memo != nil {
		memo.caughtUp[ref.dbID] = true
		for id, found := range memo.found {
			if found.dbID == ref.dbID {
				delete(memo.found, id)
			}
		}
	}
	return true, nil
}

// execute runs an admitted request against its bucket and stamps the reply with the node's view.
func (s *ringServer) execute(ctx context.Context, ref bucketRef, requestID [16]byte, req RingKeyedRequest, pos ringBatchPos) (RingReply, error) {
	var reply RingReply
	var err error
	if req.Read != nil {
		reply, err = s.read(ctx, ref, *req.Read)
	} else {
		reply, err = s.write(ctx, ref, requestID, req, pos)
	}
	if err != nil {
		return RingReply{}, err
	}
	if reply.WriteOutcome != "" && reply.ServedBy == "" {
		// A forwarded write's reply already names the owner that ordered it; this node ordered
		// the rest (BUG-1001: stamping every reply named the entry node as the holder of a
		// write it never held).
		reply.ServedBy = s.node.cfg.NodeID
	}
	epoch, stateSeq := int64(s.node.topology.Committed()), s.node.topology.seq.Load()
	reply.Epoch, reply.StateSeq = &epoch, &stateSeq
	return reply, nil
}

// bucketByID finds the bucket a RING_KEYED header names. The request carries a bucket id
// and no database. A bucket the node served lately is remembered (bucketIDCache) and the
// remembered place is trusted only after the bucket's current declaration still has this id;
// otherwise each database's reverse index is asked until one has the id. A database that cannot
// answer is skipped, because an existing bucket must not become unreadable for the sake of an
// unrelated database, and that case is UNAVAILABLE, since the node cannot say the bucket does
// not exist. The same id can be committed in a database this node has not applied yet, so an id
// no database it holds has is UNAVAILABLE while the node is behind the committed position
// (BUG-1040); only a node that has applied every committed command may refuse the id as
// unknown. That check runs on a miss only and reads the node's own position (the commit index,
// the last committed command's log index and the applied floor); a hit reads none of it.
//
// admit is asked about the database and bucket the id names before anything else reads
// that bucket, and a refusal from it, like an id no database has, is ringDenied: the one
// answer that does not say which of the two it was. Nothing in a refusal returned before admit
// passes names a database or a bucket.
func (n *Node) bucketByID(ctx context.Context, bucketID uint64, admit func(database, bucket string) error) (bucketRef, error) {
	if db, name, ok := n.bucketIDs.get(bucketID); ok {
		if err := admit(db, name); err != nil {
			return bucketRef{}, ringDenied()
		}
		if ref, err := n.bucket(ctx, db, name); err == nil && ref.entry.Decl.BucketID == bucketID {
			return ref, nil
		}
		n.bucketIDs.forget(bucketID)
	}
	unanswered := 0
	var lastErr error
	// current(), not the last built view: a follower never rebuilds the view itself, so the stale
	// one lacks a database row this node has applied, and mayBeBehind (which reads the applied
	// sequence) would call the miss final (BUG-1087).
	for dbID, row := range n.topology.current().byID {
		name, ok, err := n.fetcher.readName(ctx, dbID, bucketID)
		if err != nil {
			unanswered, lastErr = unanswered+1, err
			continue
		}
		if !ok {
			continue
		}
		if err := admit(row.name, name); err != nil {
			return bucketRef{}, ringDenied()
		}
		ref, err := n.bucket(ctx, row.name, name)
		if err != nil {
			return bucketRef{}, err
		}
		if ref.entry.Decl.BucketID != bucketID {
			// A reverse-index document that outlived its bucket: the name now belongs to a
			// bucket with another id, and a request for the old id must not reach it.
			continue
		}
		n.bucketIDs.put(bucketID, row.name, name)
		return ref, nil
	}
	if lastErr != nil {
		// The cause names a node and a database, which the session may not hold: it is
		// logged here and the reply is one fixed text.
		slog.Warn("a ring request named a bucket id no reachable database has, and a database could not be asked",
			"bucket_id", bucketID, "databases_unanswered", unanswered, "error", lastErr)
		return bucketRef{}, &cluster.Error{Code: cluster.CodeUnavailable, Message: fmt.Sprintf(
			"the bucket for id %d was not found, but a database could not be asked and it may be in that one. Nothing was done. Retry in a moment; a retry with the same request id is safe",
			bucketID)}
	}
	if n.mayBeBehind(ctx) {
		// A database row that holds this id may be committed and not applied here, so the miss
		// says nothing about the id. The answer must be one the driver retries; the cause names
		// no database or bucket either.
		slog.Warn("a ring request named a bucket id no database this node holds has, and this node cannot prove its state is the cluster's, so the id may be in a database it has not applied",
			"bucket_id", bucketID)
		return bucketRef{}, &cluster.Error{Code: cluster.CodeUnavailable, Message: fmt.Sprintf(
			"this node has not applied every committed change yet, so it cannot say whether bucket id %d exists. Nothing was done. Retry in a moment; a retry with the same request id is safe",
			bucketID)}
	}
	return bucketRef{}, ringDenied()
}

// bucketMissProofBound bounds how long a keyed miss may wait to prove this node's state is the
// cluster's. A read-index round takes a few milliseconds; a node that cannot prove it in this
// time answers the transient refusal, which costs the caller one retry and never a wrong final
// answer.
const bucketMissProofBound = time.Second

// mayBeBehind reports whether this node cannot prove its committed state is the cluster's, so a
// bucket id it cannot find may be held by a database row committed elsewhere and not applied
// here. The cheap checks come first: no Raft means no cluster position to be behind; a node that
// has not applied every command at or below its commit index is behind at once. A node with no
// cluster parts knows the cluster's commit position itself. Every other node, the leader
// included, asks for the cluster's read index (one shared internal round trip, the login's own
// mechanism) and is behind unless that position is one it has applied: a follower's commit index
// can be a heartbeat behind, and a leader's Raft state is local and outlives a lost quorum by up to
// its lease, so only the leader's own quorum round proves it still leads (BUG-1136). Any doubt
// answers behind: the answer it produces is transient, and the retry is what the caller would have
// had to do anyway.
func (n *Node) mayBeBehind(ctx context.Context) bool {
	if n.raft == nil {
		return false
	}
	if !n.raft.AppliedCommitted() {
		return true
	}
	if n.cl == nil {
		return false
	}
	ask, cancel := context.WithTimeout(ctx, bucketMissProofBound)
	defer cancel()
	seq, err := n.clusterReadIndex(ask)
	if err != nil {
		slog.Warn("a keyed bucket id was not found and this node could not read the cluster's position", "error", err)
		return true
	}
	return seq > n.raft.StateSeq()
}

// ringDenied is the PERMISSION_DENIED answer for a bucket id the session may not use. It
// is the answer for a bucket that exists in a database the session has no grant on and
// for an id no database has, in one text that names neither a database nor a bucket, so a
// session cannot learn what exists by asking.
func ringDenied() error {
	return &cluster.Error{Code: cluster.CodePermissionDenied, Message: "this session cannot use that bucket: no bucket has the id " +
		"the request carried on this node, or the user holds no role on the bucket's database that allows this operation. " +
		"Nothing was done. Check the bucket's id with 'describe bucket <bucket> in <database>', and ask an administrator to run " +
		"'grant role <reader or writer>@<database> to <user>' if the user should have access"}
}

// checkClientEpoch refuses a request whose client epoch is neither 0 (route it) nor the
// node's committed epoch, with the STALE_EPOCH detail a driver refreshes its table
// from.
func (n *Node) checkClientEpoch(clientEpoch uint64, ref bucketRef, encID []byte) error {
	committed := n.topology.Committed()
	if clientEpoch == 0 || clientEpoch == committed {
		return nil
	}
	if clientEpoch > committed {
		// A client that knows a later epoch than this node does is evidence the cluster
		// moved: this node stops serving until it catches up.
		markBehind(n.lease, clientEpoch, true)
	}
	slot := ref.slot(encID)
	owner := n.topology.Self()
	ownerAddr := ""
	if row, ok := n.topology.Database(ref.dbID); ok {
		if member, found := n.topology.Table().Owner(slot, row.RF); found {
			owner, ownerAddr = member.ID, member.DriverAddr()
		}
	}
	return &ringDetailed{
		err: &cluster.Error{Code: cluster.CodeStaleEpoch, Message: cluster.CodeStaleEpoch.Text(cluster.CondStaleEpoch, map[string]string{
			"slot": fmt.Sprint(slot), "db": ref.db, "owner": owner, "e": fmt.Sprint(committed), "e_seen": fmt.Sprint(clientEpoch),
			"bucket": ref.name,
		})},
		detail: cluster.Detail{Epoch: committed, Owner: owner, OwnerAddr: ownerAddr},
	}
}

func ringTrue() *bool  { found := true; return &found }
func ringFalse() *bool { found := false; return &found }

// servedMember is the reply's served_from for a plain get: said when the call asked for local,
// and when a copy answered because cluster.stale_reads allowed it, so the developer can tell a
// lagging answer; an ordinary owner get says nothing and its reply is unchanged.
func servedMember(asked bool, doc Document) string {
	if asked || doc.Served == servedLocal {
		return doc.Served
	}
	return ""
}

// read answers a get, a peek, a store list, count or get, or a lease_get. A document that is not there is found=false, not an
// error: the reply table lists get under found, and a driver turns the miss into its typed not-found.
func (s *ringServer) read(ctx context.Context, ref bucketRef, read RingRead) (RingReply, error) {
	if err := s.requireSnapshot(read.Options); err != nil {
		return RingReply{}, err
	}
	switch read.Class {
	case RingClassGet, RingClassGetFields:
		var project []uint16
		ref, err := s.currentByName(ctx, ref, nil, func(current bucketRef) error {
			project = nil
			if read.Class == RingClassGetFields {
				var err error
				if project, err = current.projection(read.Fields); err != nil {
					return err
				}
			}
			return checkExpandNearFields(current, read.Fields, read.Options.Expand)
		})
		if err != nil {
			return RingReply{}, err
		}
		var doc Document
		if read.Options.Pinned() {
			doc, err = s.node.readDocumentPinned(ctx, ref, read.EncID, project, pinReadOf(ctx, read.Options))
		} else {
			doc, err = s.node.readDocumentFrom(ctx, ref, read.EncID, project, read.Options.Local)
		}
		var coded *cluster.Error
		if errors.As(err, &coded) && coded.Code == cluster.CodeNotFound {
			return RingReply{Found: ringFalse()}, nil
		}
		if err != nil {
			return RingReply{}, fmt.Errorf("reading from %s.%s: %w", ref.db, ref.name, err)
		}
		if len(read.Options.Expand) > 0 {
			return s.expandGet(ctx, ref, read.Options, doc.Body, doc.Served)
		}
		return RingReply{Found: ringTrue(), Elements: [][]byte{doc.Body}, Served: servedMember(read.Options.Local, doc)}, nil
	case RingClassPeek:
		if err := checkPeekCount(int(read.Limit), ref.db, ref.name, fmt.Sprintf("field %d", read.FieldID)); err != nil {
			return RingReply{}, err
		}
		call, err := s.fieldOf(ref, read.EncID, read.FieldID, "peek", true)
		if err != nil {
			return RingReply{}, err
		}
		peeked, err := s.node.peekField(ctx, call, "", int(read.Limit))
		if err != nil {
			return RingReply{}, err
		}
		found := len(peeked.Elements) > 0
		return RingReply{Found: &found, Elements: peeked.Elements, Keys: peeked.Keys, Priorities: peeked.Priorities}, nil
	case RingClassStoreList:
		if err := refuseLocalWithoutExpand(read.Options, "a store list"); err != nil {
			return RingReply{}, err
		}
		call, err := s.fieldOf(ref, read.EncID, read.FieldID, "list", true)
		if err != nil {
			return RingReply{}, err
		}
		if len(read.Options.Expand) > 0 && call.engine != store.FieldHash && call.engine != store.FieldBTree {
			return RingReply{}, &cluster.Error{Code: cluster.CodeInvalidArgument, Message: cluster.CodeInvalidArgument.Text(cluster.CondExpandStoreType, map[string]string{"type": call.engineType()})}
		}
		call.pin = pinReadOf(ctx, read.Options)
		page, err := s.node.listFieldOf(ctx, call, "", read.After, int(read.Limit))
		if err != nil {
			return RingReply{}, err
		}
		if len(read.Options.Expand) > 0 {
			return s.expandStoreList(ctx, ref, call, read.Options, page)
		}
		found := len(page.Elements) > 0
		return RingReply{Found: &found, Elements: page.Elements, Keys: page.Keys, Priorities: page.Priorities, More: page.More, Cursor: page.Cursor}, nil
	case RingClassNearest:
		call, err := s.fieldOf(ref, read.EncID, read.FieldID, "nearest", true)
		if err != nil {
			return RingReply{}, err
		}
		result, err := s.node.nearestFieldOf(ctx, call, "", NearestRequest{Metric: read.Nearest.Metric, K: int(read.Nearest.K), VectorField: read.Nearest.Field, Vector: read.Nearest.Vector})
		if err != nil {
			return RingReply{}, err
		}
		found, scanned, skipped := len(result.Elements) > 0, int32(result.Scanned), int32(result.Skipped)
		return RingReply{Found: &found, Elements: result.Elements, Keys: result.Keys, Scores: result.Scores, Scanned: &scanned, Skipped: &skipped}, nil
	case RingClassAggregate:
		call, err := s.fieldOf(ref, read.EncID, read.FieldID, "aggregate", true)
		if err != nil {
			return RingReply{}, err
		}
		answer, err := s.node.aggregateOfRead(ctx, call, *read.Aggregate, int(read.Limit), read.After)
		if err != nil {
			return RingReply{}, err
		}
		found := true
		return RingReply{Found: &found, Aggregate: answer.Document, More: answer.More, Cursor: answer.Cursor}, nil
	case RingClassStoreGet:
		call, err := s.fieldOf(ref, read.EncID, read.FieldID, "get", true)
		if err != nil {
			return RingReply{}, err
		}
		got, err := s.node.getFieldOf(ctx, call, "", read.Key)
		if err != nil {
			return RingReply{}, err
		}
		if !got.Found {
			return RingReply{Found: ringFalse()}, nil
		}
		return RingReply{Found: ringTrue(), Elements: [][]byte{got.Element}}, nil
	case RingClassLeaseGet:
		call, err := s.fieldOf(ref, read.EncID, read.FieldID, "lease_get", true)
		if err != nil {
			return RingReply{}, err
		}
		held, err := s.node.leaseElementsOf(ctx, call, "", read.Lease)
		if err != nil {
			return RingReply{}, err
		}
		if !held.Found {
			return RingReply{Found: ringFalse()}, nil
		}
		return RingReply{Found: ringTrue(), Elements: held.Elements, Lease: read.Lease[:]}, nil
	case RingClassStoreCount:
		call, err := s.fieldOf(ref, read.EncID, read.FieldID, "count", true)
		if err != nil {
			return RingReply{}, err
		}
		call.pin = pinReadOf(ctx, read.Options)
		total, err := s.node.countFieldOf(ctx, call, "")
		if err != nil {
			return RingReply{}, err
		}
		return RingReply{Count: &total}, nil
	}
	return RingReply{}, ringClassRefusal(read.Class)
}

// requireSnapshot refuses a read through a dump snapshot below the cluster version that has
// it: nothing is read.
func (s *ringServer) requireSnapshot(options RingReadOptions) error {
	if !options.Pinned() {
		return nil
	}
	return cluster.RequireFeature(s.node.raft.ClusterVersion(), cluster.FeatureDumpSnapshot)
}

// fieldOf resolves a store field by id and checks that its store type takes verb. read
// picks the refusal wording for an undeclared id.
func (s *ringServer) fieldOf(ref bucketRef, encID []byte, fieldID uint16, verb string, read bool) (fieldCall, error) {
	entry, ok := entryByID(ref.table, fieldID)
	if !ok || !isStoreType(entry.Type) {
		return fieldCall{}, fieldIDNotDeclared(ref.db, ref.name, ref.table, fieldID, nil, read)
	}
	return storeCall{ref: ref, encID: encID, fieldID: fieldID}.takes(verb)
}

// ringVerbNames maps a wire store verb to the name verbStoreTypes and takesVerb use.
var ringVerbNames = map[byte]string{
	cluster.VerbPush: "push", cluster.VerbPop: "pop", cluster.VerbTake: "take", cluster.VerbPut: "put", cluster.VerbInc: "inc",
	cluster.VerbPushMany: "push many", cluster.VerbPutMany: "put many",
}

// write runs one write class. The op sent to the writer is built here from the parts of the
// client's request that are the client's (the id, the fields, the lease and the arg) over
// the owner's own header: the declaration version and schema version are the node's, and
// now, nonce and deadline are stamped by the writer, never taken from the wire.
func (s *ringServer) write(ctx context.Context, ref bucketRef, requestID [16]byte, req RingKeyedRequest, pos ringBatchPos) (RingReply, error) {
	reply, err := s.writeClass(ctx, ref, requestID, req, pos)
	return reply, atWriteBoundary(err)
}

// writeClass runs the write of its class. Every error it returns is unknown unless the site that built it
// tagged it (see atWriteBoundary).
func (s *ringServer) writeClass(ctx context.Context, ref bucketRef, requestID [16]byte, req RingKeyedRequest, pos ringBatchPos) (RingReply, error) {
	opts, err := newWriteOptions([]WriteOption{WithRequestID(requestID)})
	if err != nil {
		return RingReply{}, err
	}
	opts.opIndex, opts.batchSize = pos.index, pos.size
	opts.deadline = time.Duration(req.Prologue.DeadlineMs) * time.Millisecond
	if err := checkDeclaredVersion(ref, req.Op); err != nil {
		return RingReply{}, err
	}
	op := ref.template()
	op.Class, op.EncID = req.Op.Class, req.Op.EncID
	switch req.Op.Class {
	case cluster.OpInsert, cluster.OpUpsert:
		return s.writeDocument(ctx, ref, op, req.Op, opts)
	case cluster.OpDelete:
		if err := ringCheckGuard(ref, req.Op); err != nil {
			return RingReply{}, err
		}
		op.Guard, op.Return = req.Op.Guard, req.Op.Return
		answer, err := s.node.send(ctx, ref, op.EncID, op, opts)
		return ringGuardedReply(ref, req.Op, answer, err)
	case cluster.OpStoreVerb:
		return s.writeVerb(ctx, ref, req.Op, opts)
	case cluster.OpClaim:
		return s.writeClaim(ctx, ref, req.Op, opts)
	case cluster.OpAck:
		call, err := s.fieldOf(ref, op.EncID, req.Op.Fields[0].FieldID, "ack", false)
		if err != nil {
			return RingReply{}, err
		}
		op.LeaseID, op.Fields = req.Op.LeaseID, []cluster.FieldOp{{FieldID: call.fieldID}}
		answer, err := s.node.send(ctx, ref, op.EncID, op, opts)
		return ringWriteReply(answer, namedNotFound(ref, req.Op, err))
	case cluster.OpRelease, cluster.OpExtend:
		return s.writeLeaseChange(ctx, ref, op, req.Op, opts)
	case cluster.OpUpdate:
		return s.writeUpdate(ctx, ref, op, req.Op, opts)
	}
	return RingReply{}, ringClassRefusal(req.Op.Class)
}

// checkDeclaredVersion is the client's half of the schema fence. A write carries the
// declaration version its client built the field ids from; when the bucket's table in force has
// moved on (an alter published since the client described the bucket), the ids may mean other
// things now, so the write is refused SCHEMA_NOT_CURRENT before any position is taken and the
// client learns the header again and sends it once more (ringclient keyed). The owner's own
// fence, which sees only the node's header, cannot tell, because this handler stamps that
// header itself.
//
// A header above the node's never reaches this check as "ahead": admitAhead has caught the node
// up and resolved ref again, or refused the request (BUG-1186). What is refused here is a client
// below the node, which is what the text says.
func checkDeclaredVersion(ref bucketRef, sent cluster.Op) error {
	if sent.DeclVersion == ref.version {
		return nil
	}
	return &cluster.Error{Code: cluster.CodeSchemaNotCurrent, Message: cluster.CodeSchemaNotCurrent.Text(cluster.CondClientDeclarationStale, map[string]string{
		"db": ref.db, "bucket": ref.name, "d": strconv.FormatInt(sent.DeclVersion, 10), "s": strconv.FormatInt(ref.version, 10),
	})}
}

// ringWriteReply is the reply of a write with no result of its own.
func ringWriteReply(answer WriteAnswer, err error) (RingReply, error) {
	if err != nil {
		return RingReply{}, err
	}
	copies := int32(answer.CopiesConfirmed)
	outcome := answer.Outcome.String()
	if outcome == "" {
		outcome = outcomeApplied
	}
	return RingReply{WriteOutcome: outcome, CopiesConfirmed: &copies, Position: &answer.Pos, Deduped: answer.Deduped, ServedBy: answer.ServedBy}, nil
}

func (s *ringServer) writeDocument(ctx context.Context, ref bucketRef, op cluster.Op, sent cluster.Op, opts writeOptions) (RingReply, error) {
	if err := ringCheckDocument(ref, sent, s.referenceNamer(ctx, ref)); err != nil {
		return RingReply{}, err
	}
	op.Fields = sent.Fields
	op.EncID, op.IDValue = sent.EncID, sent.IDValue
	id := bson.RawValue{Type: bsontype.Type(sent.IDValue[0]), Value: sent.IDValue[1:]}
	if sent.Class == cluster.OpUpsert {
		op.Class = cluster.OpUpsert
		answer, err := s.node.send(ctx, ref, op.EncID, op, opts)
		if err != nil {
			err = namedNotFound(ref, sent, err)
		}
		reply, err := ringWriteReply(answer, err)
		reply.ID = id
		return reply, err
	}
	inserted, err := s.node.coord.Insert(ctx, InsertRequest{
		Database: ref.db, Bucket: ref.name, DBID: ref.dbID, Template: op, RequestID: opts.requestID, OpIndex: opts.opIndex, BatchSize: opts.batchSize, Deadline: opts.deadline,
	})
	if err != nil {
		return RingReply{}, namedNotFound(ref, sent, ringNameDuplicate(ref, id, err))
	}
	if inserted.Held {
		// The owner ordered nothing: answering applied here acknowledged a write that was never made (BUG-0918).
		return RingReply{}, heldInsertRefusal(ref.db, ref.name, inserted.HoldCause)
	}
	if inserted.Forward {
		return RingReply{}, fmt.Errorf("inserting into %s.%s: %w", ref.db, ref.name, ErrNoPeers)
	}
	// The owner's outcome, as every other class sends it: a degraded or unvouched insert is not "applied" (BUG-0919).
	reply, err := ringWriteReply(WriteAnswer{Outcome: inserted.Outcome, CopiesConfirmed: inserted.CopiesConfirmed, Pos: inserted.Pos, Deduped: inserted.Deduped, ServedBy: inserted.ServedBy}, nil)
	reply.ID = id
	return reply, err
}

// ringNameDuplicate rewrites the owner's duplicate-_id_ refusal with the names this handler
// resolved. The owner holds ids, so its text still carries the placeholders; any other error
// passes through unchanged.
func ringNameDuplicate(ref bucketRef, id bson.RawValue, err error) error {
	var refusal *cluster.Error
	if !errors.As(err, &refusal) || refusal.Code != cluster.CodeDocumentExists {
		return err
	}
	text, readErr := storedString(append([]byte{byte(id.Type)}, id.Value...))
	if readErr != nil {
		return err
	}
	return &cluster.Error{Code: cluster.CodeDocumentExists, Message: cluster.CodeDocumentExists.Text(cluster.CondDocumentExists, map[string]string{
		"id": text, "db": ref.db, "bucket": ref.name,
	})}
}

// ringCheckDocument refuses an insert or upsert whose id, or whose fields, this build
// would store wrongly: a non-string _id_, an encoding that is not the _id_'s own, a field
// the bucket does not declare as a scalar, or a value that is not a BSON value.
func ringCheckDocument(ref bucketRef, op cluster.Op, targets referenceNamer) error {
	id, err := storedString(op.IDValue)
	if err != nil {
		return &cluster.Error{Code: cluster.CodeInvalidArgument, Message: fmt.Sprintf(
			"the _id_ of a document in %s.%s is not a string; this build takes a string _id_. Nothing was written. Send _id_ as a string", ref.db, ref.name)}
	}
	if encoded, err := store.EncodeComponent(id); err != nil || string(encoded) != string(op.EncID) {
		return &cluster.Error{Code: cluster.CodeInvalidArgument, Message: fmt.Sprintf(
			"the id encoding of a document in %s.%s is not the encoding of its _id_ %q. Nothing was written. Encode the key from the same _id_ you send", ref.db, ref.name, id)}
	}
	// A document travels to its owner and to every copy in one message, and a member sends at
	// most peer.DefaultMaxMessageBytes, so a document over that bound could reach no copy but
	// the node the client sent it to. Refuse it before a position is taken (BUG-0946).
	if size := documentBytes(op); size > maxDocumentBytes {
		return documentTooLarge(ref.db, ref.name, id, size)
	}
	for _, field := range op.Fields {
		entry, ok := entryByID(ref.table, field.FieldID)
		if !ok || isStoreType(entry.Type) {
			return fieldIDNotDeclared(ref.db, ref.name, ref.table, field.FieldID, field.Value, false)
		}
		if err := ringCheckTypedValue(field.Value); err != nil {
			return &cluster.Error{Code: cluster.CodeInvalidArgument, Message: fmt.Sprintf(
				"the value of field %s in %s.%s is not a BSON value: %v. Nothing was written. Send the type byte then the BSON bytes", entry.Name, ref.db, ref.name, err)}
		}
		if err := ringCheckReferenceValue(ref, entry, field.Value, targets); err != nil {
			return err
		}
		if err := ref.scalarRefusal(entry, field.Value, false); err != nil {
			return err
		}
		// After the declared type's own check, so a value of the wrong type keeps its FIELD_TYPE text.
		if err := ringCheckOneValue(field.Value); err != nil {
			return bytesAfterValue(ref, "the value of field "+entry.Name, err)
		}
	}
	return nil
}

// ringCheckOneValue refuses a value that passed ringCheckTypedValue but is not the whole of
// typed: further elements parse too, and would be stored as a second value of the field. It
// is for the door only. The owner and the replicas read what was stored or logged and must
// not start refusing it.
func ringCheckOneValue(typed []byte) error {
	// Read as an element with an empty key, so the reader says where the value ends.
	element := append([]byte{typed[0], 0}, typed[1:]...)
	_, rest, ok := bsoncore.ReadElement(element)
	if !ok {
		return errors.New("its value cannot be read")
	}
	if len(rest) > 0 {
		return fmt.Errorf("it is followed by %d bytes that are not part of it", len(rest))
	}
	return nil
}

// bytesAfterValue is the door's refusal of a value that ringCheckOneValue did not take.
func bytesAfterValue(ref bucketRef, what string, reason error) error {
	return &cluster.Error{Code: cluster.CodeInvalidArgument, Message: fmt.Sprintf(
		"%s in %s.%s is not one BSON value: %v. Nothing was written. Send the type byte then the BSON bytes of one value", what, ref.db, ref.name, reason)}
}

// referenceNamer names the bucket a reference field is declared of, for a refusal text.
type referenceNamer func(fieldID uint16) string

// ringCheckReferenceValue is W-F1: a field declared 'of' a bucket holds that bucket's _id_,
// which is text, so its value is a string or null (no reference). Whether the document exists
// is not asked: that would be a cross-owner read inside a write.
func ringCheckReferenceValue(ref bucketRef, entry machine.FieldEntry, typed []byte, targets referenceNamer) error {
	_, declared := ref.entry.Decl.ReferenceOf(entry.ID)
	if !declared || typed[0] == byte(bsontype.String) || typed[0] == byte(bsontype.Null) {
		return nil
	}
	return &cluster.Error{Code: cluster.CodeInvalidArgument, Message: cluster.CodeInvalidArgument.Text(cluster.CondRefIDType, map[string]string{
		"field": entry.Name, "db": ref.db, "bucket": ref.name, "target": targets(entry.ID),
	})}
}

// ringCheckTypedValue validates a type byte then BSON bytes by wrapping them in a
// one-element document and running the library's bounded validator, which refuses a
// length that lies or a nesting past the ceiling; RawValue.Validate panics on both.
func ringCheckTypedValue(typed []byte) error {
	if len(typed) == 0 {
		return errors.New("it has no type byte")
	}
	doc := make([]byte, 0, len(typed)+7)
	doc = binary.LittleEndian.AppendUint32(doc, uint32(len(typed)+7))
	doc = append(doc, typed[0], 'v', 0)
	doc = append(doc, typed[1:]...)
	doc = append(doc, 0)
	_, err := bson.Validate(doc, bson.Limits{Depth: bson.MaxNestingCeiling})
	return err
}

func (s *ringServer) writeVerb(ctx context.Context, ref bucketRef, sent cluster.Op, opts writeOptions) (RingReply, error) {
	field := sent.Fields[0]
	call, err := s.fieldOf(ref, sent.EncID, field.FieldID, ringVerbNames[field.Verb], false)
	if err != nil {
		return RingReply{}, err
	}
	answer, err := s.node.sendVerb(ctx, call, field.Verb, field.Value, opts)
	if err != nil {
		err = namedNotFound(ref, sent, err)
	}
	reply, err := ringWriteReply(answer, err)
	if err == nil && field.Verb == cluster.VerbInc && len(answer.Result) > 0 {
		// An inc that asked for the element back (r) recorded it as its result.
		found := true
		reply.Found, reply.Elements = &found, [][]byte{answer.Result}
		return reply, nil
	}
	if err != nil || (field.Verb != cluster.VerbPop && field.Verb != cluster.VerbTake) {
		return reply, err
	}
	found := len(answer.Result) > 0
	reply.Found = &found
	switch {
	case !found:
	case field.Verb == cluster.VerbPop && len(field.Value) > 0:
		// A pop {n} recorded all its elements in one result.
		reply.Elements, err = unpackPopped(answer.Result)
		if err != nil {
			return RingReply{}, fmt.Errorf("reading the elements popped from %s.%s: %w", ref.db, ref.name, err)
		}
	default:
		reply.Elements = [][]byte{answer.Result}
	}
	return reply, nil
}

func (s *ringServer) writeClaim(ctx context.Context, ref bucketRef, sent cluster.Op, opts writeOptions) (RingReply, error) {
	field := sent.Fields[0]
	if err := checkClaimCount(int(sent.Count), ref.db, ref.name, fmt.Sprintf("field %d", field.FieldID)); err != nil {
		return RingReply{}, err
	}
	call, err := s.fieldOf(ref, sent.EncID, field.FieldID, "claim", false)
	if err != nil {
		return RingReply{}, err
	}
	lease, answer, err := s.node.claimField(ctx, call, int(sent.Count), opts)
	if err != nil {
		err = namedNotFound(ref, sent, err)
	}
	reply, err := ringWriteReply(answer, err)
	if err != nil {
		return RingReply{}, err
	}
	reply.Elements = lease.Elements
	if lease.ID != ([16]byte{}) {
		reply.Lease = lease.ID[:]
	}
	return reply, nil
}

// writeLeaseChange runs a release or an extend. The reply has no member for the state the
// lease was left in, so found says whether the lease was live: false is an expired or
// unknown lease, which is an answer and not an error.
func (s *ringServer) writeLeaseChange(ctx context.Context, ref bucketRef, op cluster.Op, sent cluster.Op, opts writeOptions) (RingReply, error) {
	verb := leaseClassName(sent.Class)
	call, err := s.fieldOf(ref, op.EncID, sent.Fields[0].FieldID, verb, false)
	if err != nil {
		return RingReply{}, err
	}
	op.LeaseID, op.Until, op.Fields = sent.LeaseID, sent.Until, []cluster.FieldOp{{FieldID: call.fieldID}}
	change, answer, err := s.node.leaseChange(ctx, call, op, opts)
	if err != nil {
		err = namedNotFound(ref, sent, err)
	}
	reply, err := ringWriteReply(answer, err)
	if err != nil {
		return RingReply{}, err
	}
	live := change.State == store.LeaseReleased || change.State == store.LeaseExtended
	reply.Found = &live
	return reply, err
}

// writeUpdate runs an update. The ring names fields by id, so the checks that can name a
// field by its declared name are made here, before the owner's own: a store field or an
// undeclared id is FIELD_TYPE, and an operation this build does not take is refused by name.
func (s *ringServer) writeUpdate(ctx context.Context, ref bucketRef, op cluster.Op, sent cluster.Op, opts writeOptions) (RingReply, error) {
	for _, field := range sent.Fields {
		entry, ok := entryByID(ref.table, field.FieldID)
		if !ok || isStoreType(entry.Type) {
			value := field.Value
			if field.OpCode == cluster.UpdateUnset || field.OpCode == cluster.UpdateRenameTo {
				value = nil
			}
			return RingReply{}, fieldIDNotDeclared(ref.db, ref.name, ref.table, field.FieldID, value, false)
		}
	}
	if reason := updateOpsRefusal(sent.Fields, ref.fieldWord); reason != "" {
		return RingReply{}, &cluster.Error{Code: cluster.CodeInvalidArgument, Message: fmt.Sprintf("update of %s.%s: %s", ref.db, ref.name, reason)}
	}
	if err := ref.renameRefusal(sent.Fields); err != nil {
		return RingReply{}, err
	}
	if err := ringCheckGuard(ref, sent); err != nil {
		return RingReply{}, err
	}
	if err := ref.referenceRefusal(sent.Fields, s.referenceNamer(ctx, ref)); err != nil {
		return RingReply{}, err
	}
	if err := ref.scalarRefusals(sent.Fields); err != nil {
		return RingReply{}, err
	}
	// Every operator's operand: push and add to set would copy the extra bytes into the array.
	for _, field := range sent.Fields {
		if field.OpCode == cluster.UpdateUnset || field.OpCode == cluster.UpdateRenameTo {
			continue
		}
		if err := ringCheckOneValue(field.Value); err != nil {
			entry, _ := entryByID(ref.table, field.FieldID)
			return RingReply{}, bytesAfterValue(ref, "the value of field "+entry.Name, err)
		}
	}
	op.Fields = sent.Fields
	op.Guard, op.Return = sent.Guard, sent.Return
	answer, err := s.node.send(ctx, ref, op.EncID, op, opts)
	return ringGuardedReply(ref, sent, answer, err)
}

// ringCheckGuard is the static check of an update's or delete's guard, made where the
// declaration's names are known: a term on a store field or an undeclared id is FIELD_TYPE,
// and a value that is not a BSON value is refused before the owner reads anything.
func ringCheckGuard(ref bucketRef, sent cluster.Op) error {
	for _, term := range sent.Guard {
		entry, ok := entryByID(ref.table, term.FieldID)
		if !ok || isStoreType(entry.Type) {
			err := fieldIDNotDeclared(ref.db, ref.name, ref.table, term.FieldID, term.Value, false)
			err.Message += " A guard compares scalar fields; to act on a store, claim or ack its elements"
			return err
		}
		if err := ringCheckTypedValue(term.Value); err != nil {
			return &cluster.Error{Code: cluster.CodeInvalidArgument, Message: fmt.Sprintf(
				"the guard on field %s in %s.%s is not a BSON value: %v. Nothing was written. Send the type byte then the BSON bytes", entry.Name, ref.db, ref.name, err)}
		}
		if err := ringCheckOneValue(term.Value); err != nil {
			return bytesAfterValue(ref, "the guard on field "+entry.Name, err)
		}
	}
	return nil
}

// ringGuardedReply is ringWriteReply for an update or delete that may carry a guard or a
// return: a guard that did not hold is a successful reply with no position and the current
// document, and an applied write or a deduped retry carries the document it was asked for.
func ringGuardedReply(ref bucketRef, sent cluster.Op, answer WriteAnswer, err error) (RingReply, error) {
	if err != nil {
		return RingReply{}, namedNotFound(ref, sent, err)
	}
	if answer.NotApplied {
		document, err := ringScalarsBSON(ref, answer.Result)
		if err != nil {
			return RingReply{}, err
		}
		field := fmt.Sprintf("#%d", answer.GuardField)
		if entry, ok := entryByID(ref.table, answer.GuardField); ok {
			field = entry.Name
		}
		return RingReply{WriteOutcome: outcomeNotApplied, Reason: reasonGuard, GuardField: field, Document: document, ServedBy: answer.ServedBy}, nil
	}
	reply, err := ringWriteReply(answer, nil)
	if err != nil || sent.Return == cluster.ReturnNone {
		return reply, err
	}
	reply.DocumentTruncated = answer.DocumentTruncated
	scalars, _ := splitGuardResult(answer.Result)
	if len(scalars) == 0 {
		return reply, nil
	}
	if reply.Document, err = ringScalarsBSON(ref, scalars); err != nil {
		return RingReply{}, err
	}
	return reply, nil
}

// ringScalarsBSON builds the BSON document of an encoded scalar set: _id_ first from the
// header, then the declared scalars by name in field-id order. A key of a retired id or a
// store marker is left out, as a get leaves it out of its scalars.
func ringScalarsBSON(ref bucketRef, encoded []byte) ([]byte, error) {
	scalars, err := DecodeScalarSet(encoded)
	if err != nil {
		return nil, fmt.Errorf("reading the document of a %s.%s write: %w", ref.db, ref.name, err)
	}
	var elements []byte
	if header := scalars[headerScalarID]; len(header) > 0 {
		elements = appendElement(elements, "_id_", header)
	}
	ids := make([]uint16, 0, len(scalars))
	for id := range scalars {
		if id >= 2 {
			ids = append(ids, id)
		}
	}
	slices.Sort(ids)
	for _, id := range ids {
		entry, live := entryWithID(ref.table, id)
		if !live || isStoreType(entry.Type) || len(scalars[id]) == 0 {
			continue
		}
		elements = appendElement(elements, entry.Name, scalars[id])
	}
	out := binary.LittleEndian.AppendUint32(make([]byte, 0, len(elements)+5), uint32(len(elements)+5))
	return append(append(out, elements...), 0x00), nil
}

// namedNotFound rewrites the owner's refusal of an insert, upsert, update, delete or
// store write, which can only name ids, in the words the developer used: their database,
// bucket and document id, and a fix command they can paste. It names the document
// whatever its id type, and replaces the placeholders and ids in NOT_FOUND, expired and
// sibling refusals alike. Any other error comes back as it was.
func namedNotFound(ref bucketRef, sent cluster.Op, err error) error {
	var coded *cluster.Error
	if !errors.As(err, &coded) {
		return err
	}
	storeClass := sent.Class == cluster.OpStoreVerb || sent.Class == cluster.OpClaim || sent.Class == cluster.OpAck ||
		sent.Class == cluster.OpRelease || sent.Class == cluster.OpExtend
	if sent.Class != cluster.OpInsert && sent.Class != cluster.OpUpsert && sent.Class != cluster.OpUpdate && sent.Class != cluster.OpDelete && !storeClass {
		return err
	}
	id, hasID := documentIDText(sent.EncID)
	if !hasID {
		return err
	}
	if coded.Code == cluster.CodeNotFound && strings.HasPrefix(coded.Message, missingDocumentWhere(sent)+" does not exist, so ") {
		where := fmt.Sprintf("document %s does not exist in bucket %q of database %q", id, ref.name, ref.db)
		switch sent.Class {
		case cluster.OpDelete:
			return &cluster.Error{Code: cluster.CodeNotFound, Message: fmt.Sprintf(
				"%s, so there is nothing to delete under the guard. Nothing was changed. Check the id with db.%s.list({limit: 10}), or delete without 'if'", where, ref.name)}
		case cluster.OpUpdate:
			return &cluster.Error{Code: cluster.CodeNotFound, Message: fmt.Sprintf(
				"%s, so it cannot be updated. Nothing was changed. Insert it with db.%s.insert({_id_: %s, …}), or write it with db.%s.upsert({_id_: %s, …})", where, ref.name, id, ref.name, id)}
		default:
			return &cluster.Error{Code: cluster.CodeNotFound, Message: fmt.Sprintf(
				"%s, so its store field cannot be changed. Nothing was written. Insert the document first with db.%s.insert({_id_: %s, …})", where, ref.name, id)}
		}
	}
	internalWhere := documentWhere(sent)
	hasWhere := strings.Contains(coded.Message, internalWhere)
	hasPlaceholder := strings.Contains(coded.Message, "<bucket>") || strings.Contains(coded.Message, "<database>") || strings.Contains(coded.Message, "<id>")
	if !hasWhere && !hasPlaceholder {
		return err
	}
	message := coded.Message
	if hasWhere {
		message = strings.ReplaceAll(message, internalWhere,
			fmt.Sprintf("document %s in bucket %q of database %q", id, ref.name, ref.db))
	}
	message = strings.ReplaceAll(message, "<bucket>", ref.name)
	message = strings.ReplaceAll(message, "<database>", ref.db)
	message = strings.ReplaceAll(message, `"<id>"`, id)
	message = strings.ReplaceAll(message, "<id>", id)
	return &cluster.Error{Code: coded.Code, Message: message}
}
