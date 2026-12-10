package server

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"sync/atomic"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/transport"
	"github.com/hoarddb/hoarddb-server/version"
)

// NewHandler creates a transport.RequestHandler that dispatches frames to
// the core Server methods.
func NewHandler(s *Server) transport.RequestHandler {
	return func(ctx context.Context, frame *transport.Frame) (*transport.Frame, error) {
		// The raw payload is validated first, before anything below reads it:
		// the authorization gate decodes it to find the bucket and database
		// it names, and the write path and every handler decode it again
		// (server/nesting_depth.go). Bytes Validate
		// refuses are answered without being decoded by any of them. The
		// handlers below take the frame, so they read the validated bytes as
		// frame.Payload, not as the Document.
		if _, err := validateRequest(frame.Opcode, frame.Payload); err != nil {
			if frame.Opcode == transport.OpBatch {
				return s.refuseBatch(frame, batchDepthRefusal(frame.Payload, err)), nil
			}
			return refusedBeforeApply(frame.Opcode, errorFrame(frame, err), nil), nil
		}

		// DEAD_RESTORE is a restore's own write, routed by Server.routeWrite,
		// which never passes this handler. A client that sends it, whatever
		// its role, is refused before routing (claim-ack-spec 7.3).
		if frame.Opcode == transport.OpDeadRestore {
			return errorResponse(frame, withOutcome(outcomeNotApplied, ErrDeadRestoreOnly))
		}

		// Authorization gate: one check, before dispatch, and nothing is
		// dispatched above it
		// (TestNoOpcodeIsDispatchedBeforeAuthorizeWithoutARecordedGate). It
		// must NOT live in s.dispatch: a restore's own writes and the spread
		// router's parts funnel through there by design, already authorized
		// at this door.
		// A data write it refuses was never routed or applied: not_applied
		// (BUG-0514).
		if err := s.authorize(ctx, frame); err != nil {
			return refusedBeforeApply(frame.Opcode, errorFrame(frame, err), nil), nil
		}

		// The opcodes of the earlier cluster mode have no handler: each is
		// answered with the same refusal, after the gate (an operator's
		// opcode from a user without the cluster role is a permission
		// refusal first, as it was) and before anything reads the payload.
		if oldClusterOpcodes[frame.Opcode] {
			return errorResponse(frame, fmt.Errorf("opcode %s: %w", frame.Opcode, ErrOldClusterOpcode))
		}

		// No client frame may name a part: a part name holds the separator no
		// client can create (B7). It is answered as NOT FOUND of the displayed
		// name, before routing, whatever the frame carries. Router-built
		// frames never pass here, and a node-to-node frame was answered above.
		if err := refuseClientPartName(frame); err != nil {
			return refusedBeforeApply(frame.Opcode, errorFrame(frame, err), nil), nil
		}

		// The blob cap and the document limit are client-write rules: they sit
		// here, ahead of cluster routing and the WAL, so a replica or a replay
		// never meets them (server/blob_limit.go, server/document_limit.go).
		// A put whose bucket this node cannot resolve is marked so the owner
		// applies the bucket's real limit (BUG-0582).
		deferred, err := s.refuseOversizedWrite(frame)
		if err != nil {
			return refusedBeforeApply(frame.Opcode, errorFrame(frame, err), nil), nil
		}
		if deferred {
			ctx = withTypeLimitDeferred(ctx)
		}
		// The admitted flag is read repair's own (typed-fields spec §5.6): a
		// client that sets it is refused here, at the client door, and never
		// inside dispatch, which replay, replication and read repair all
		// funnel through and which must keep it.
		if err := refuseClientAdmitted(frame); err != nil {
			return errorResponse(frame, withOutcome(outcomeNotApplied, err))
		}
		if err := refuseClientRepairBound(frame); err != nil {
			return errorResponse(frame, withOutcome(outcomeNotApplied, err))
		}

		// A batch is answered by its own handler, below every gate above: the
		// envelope has passed them under its unscoped row, and the handler runs
		// each of them again on every item before any item runs
		// (batch-request spec §4.2). It is never a localHandlers entry.
		if frame.Opcode == transport.OpBatch {
			return s.handleBatch(ctx, frame)
		}

		// User management is not bucket-scoped. User mutations enforce
		// master-only themselves (spec 5.4), and list and get are served by
		// any node.
		switch frame.Opcode {
		case transport.OpUserCreate:
			return handleUserCreate(ctx, frame, s)
		case transport.OpUserAlter:
			return handleUserAlter(ctx, frame, s)
		case transport.OpUserDrop:
			return handleUserDrop(ctx, frame, s)
		case transport.OpUserList:
			return handleUserList(ctx, frame, s)
		case transport.OpUserGet:
			return handleUserGet(ctx, frame, s)
		case transport.OpUserGrant:
			return handleUserGrant(ctx, frame, s)
		case transport.OpUserRevoke:
			return handleUserRevoke(ctx, frame, s)
		}

		// A read commits nothing, and is kept out of the writes a sync
		// waits to gather (ackSyncGroup).
		if frame.Opcode.IsReadOnly() {
			return s.fencedDispatch(ctx, frame)
		}
		// acknowledgeDurably drops the answer of a write whose sync fails; a
		// pop's is kept here, because it is the only copy of the entry.
		var dispatched *transport.Frame
		reply, err := acknowledgeDurably(ctx, s, func(ctx context.Context) (*transport.Frame, error) {
			answer, dispatchErr := s.fencedDispatch(ctx, frame)
			dispatched = answer
			return answer, dispatchErr
		})
		var notDurable *writeNotDurableError
		if !errors.As(err, &notDurable) {
			return reply, err
		}
		// Whether the answer holds taken entries is answersWithTakenEntries';
		// whether the words are pop's or claim's is isPopOpcode's
		// (claim-ack-spec 5.4). Both decide here.
		if answersWithTakenEntries(frame.Opcode) {
			target := popTargetOf(frame)
			unanswered, answerTaken := notDurable.forPop(target), notDurable.answerPop
			warning := "a pop is answered with its entry although its removal could not be synced; the entry may be served again after a restart"
			if !isPopOpcode(frame.Opcode) {
				unanswered, answerTaken = notDurable.forClaim(target), notDurable.answerClaim
				warning = "a claim is answered with its lease although it could not be synced; after a restart the lease may be unknown and its entries delivered again"
			}
			err = withOutcome(outcomeUnknown, unanswered)
			if dispatched != nil && answerHoldsPoppedEntry(frame.Opcode, dispatched.Opcode, dispatched.Payload) {
				taken, stampErr := answerTaken(dispatched, target)
				if stampErr == nil {
					s.logger.Warn(warning, "op", frame.Opcode, "target", target, "error", notDurable.syncErr)
					return taken, nil
				}
				err = withOutcome(outcomeUnknown, errors.Join(err, stampErr))
			}
		}
		return errorResponse(frame, err)
	}
}

// localHandler executes one frame against local storage.
type localHandler func(ctx context.Context, frame *transport.Frame, s *Server) (*transport.Frame, error)

// localHandlers is every opcode this build executes against local storage,
// and the one place that says so. Server.dispatch answers from it, and
// implementsOpcode reads it, so an owner refuses a forwarded write it cannot
// run before the write reaches its log (BUG-0561): the two cannot disagree
// about an opcode, because there is no second list to add it to. It is filled
// in init because the handlers reach Server.dispatch, which reads it.
var localHandlers map[transport.Opcode]localHandler

func init() {
	localHandlers = map[transport.Opcode]localHandler{
		transport.OpAuth: func(ctx context.Context, frame *transport.Frame, s *Server) (*transport.Frame, error) {
			return handleAuth(ctx, frame, s.auth, s, s.logger)
		},
		transport.OpAuthProof:     handleAuthProof,
		transport.OpGet:           handleGet,
		transport.OpGetFast:       handleGetFast,
		transport.OpConsistentGet: handleConsistentGet,
		transport.OpPut:           handlePut,
		transport.OpUpsert:        handleUpsert,
		transport.OpBatchUpsert:   handleBatchUpsert,
		transport.OpDelete:        handleDelete,
		transport.OpExists:        handleExists,
		transport.OpBatchPut:      handleBatchPut,
		transport.OpFIFOPush:      handleFIFOPush,
		transport.OpFIFOPop:       handleFIFOPop,
		transport.OpFIFOPeek:      handleFIFOPeek,
		transport.OpQueueClaim:    handleQueueClaim,
		transport.OpQueueAck:      handleQueueAck,
		transport.OpQueueRelease:  handleQueueRelease,
		transport.OpQueueExtend:   handleQueueExtend,
		transport.OpDeadList:      handleDeadList,
		transport.OpDeadRequeue:   handleDeadRequeue,
		transport.OpDeadDiscard:   handleDeadDiscard,
		transport.OpDeadRestore:   handleDeadRestore,
		transport.OpLIFOPush:      handleLIFOPush,
		transport.OpLIFOPop:       handleLIFOPop,
		transport.OpLIFOPeek:      handleLIFOPeek,
		transport.OpBTreeInsert:   handleBTreeInsert,
		transport.OpBTreeLookup:   handleBTreeLookup,
		transport.OpHeapPush:      handleHeapPush,
		transport.OpHeapPop:       handleHeapPop,
		transport.OpCreateDB:      handleCreateDB,
		transport.OpCreateBucket:  handleCreateBucket,
		transport.OpDeleteDB:      handleDeleteDB,
		transport.OpDeleteBucket:  handleDeleteBucket,
		transport.OpListBuckets:   handleListBuckets,
		transport.OpListDBs:       handleListDatabases,
		transport.OpBucketStats:   handleBucketStats,
		transport.OpBucketInfo:    handleBucketInfo,
		transport.OpUpdate:        handleUpdate,
		transport.OpBTreeFirst: func(ctx context.Context, frame *transport.Frame, s *Server) (*transport.Frame, error) {
			return handleEdge(ctx, frame, s, false)
		},
		transport.OpBTreeLast: func(ctx context.Context, frame *transport.Frame, s *Server) (*transport.Frame, error) {
			return handleEdge(ctx, frame, s, true)
		},
		transport.OpBlobWrite: handleBlobWrite,
		transport.OpBlobRead:  handleBlobRead,
		transport.OpPing: func(_ context.Context, frame *transport.Frame, _ *Server) (*transport.Frame, error) {
			return respond(frame, transport.OpPong, &PingResponse{OK: true})
		},
		transport.OpHealthCheck:        handleHealth,
		transport.OpListNodes:          handleListNodes,
		transport.OpAlterBucket:        handleAlterBucket,
		transport.OpDeclareStoreFields: handleDeclareStoreFields,
		transport.OpFieldPush:          handleFieldPush,
		transport.OpFieldPop:           handleFieldPop,
		transport.OpFieldPeek:          withoutContext(handleFieldPeek),
		transport.OpFieldPut:           handleFieldPut,
		transport.OpFieldGet:           withoutContext(handleFieldGet),
		transport.OpFieldDelete:        handleFieldDelete,
		transport.OpFieldLen:           withoutContext(handleFieldLen),
		transport.OpFieldList:          withoutContext(handleFieldList),
		transport.OpDumpStart:          handleDumpStart,
		transport.OpDumpChunk:          handleDumpChunk,
		transport.OpDumpDone:           handleDumpDone,
		transport.OpRestoreStart:       handleRestoreStart,
		transport.OpRestoreChunk:       handleRestoreChunk,
		transport.OpRestoreDone:        handleRestoreDone,
		transport.OpScan:               handleScan,
		transport.OpSearch:             handleSearch,
		transport.OpBTreeRange:         handleBTreeRange,
		transport.OpCount:              handleCount,
		transport.OpDistinct:           handleDistinct,
	}
}

// withoutContext adapts a handler that reads nothing from the context.
func withoutContext(handle func(frame *transport.Frame, s *Server) (*transport.Frame, error)) localHandler {
	return func(_ context.Context, frame *transport.Frame, s *Server) (*transport.Frame, error) {
		return handle(frame, s)
	}
}

// implementsOpcode reports whether this build executes op (localHandlers).
func implementsOpcode(op transport.Opcode) bool {
	if withheld := withheldOpcodeForTesting.Load(); withheld != nil && *withheld == op {
		return false
	}
	_, ok := localHandlers[op]
	return ok
}

// withheldOpcodeForTesting makes implementsOpcode answer false for one opcode,
// so a test can stand in for an owner whose build lacks it. It is an atomic
// and not a delete from localHandlers because every running server goroutine
// reads that map, and a write from the test goroutine races them.
var withheldOpcodeForTesting atomic.Pointer[transport.Opcode]

// dispatch executes one frame against local storage. Client requests,
// replicated entries and WAL replay all funnel through here, so every
// mutation has exactly one implementation rather than a second one that can
// drift out of agreement with the first.
//
// A query runs under an execution slot (admitQuery). Admission is taken here
// and not in NewHandler: a coordinator that only forwards must not be charged
// a slot for work it does not execute, and the owner's execution of a
// forwarded query arrives here through handleReplPush, never through
// NewHandler. WAL replay also enters here, but never with a query: no read is
// ever appended to the WAL.
func (s *Server) dispatch(ctx context.Context, frame *transport.Frame) (*transport.Frame, error) {
	handle, ok := localHandlers[frame.Opcode]
	if !ok {
		s.logger.Warn("unsupported opcode", "opcode", frame.Opcode)
		return errorResponse(frame, &sentencedError{cause: ErrOpcodeNotImplemented, message: fmt.Sprintf(
			"unsupported opcode 0x%02X (request id %s): this server does not implement it. "+
				"This node's build is %s, which is older than the request: upgrade this node to a build that implements opcode 0x%02X, then retry. "+
				"'hoarddb-server -v' prints a node's build",
			uint8(frame.Opcode), frame.RequestIDString(), version.String(), uint8(frame.Opcode))})
	}
	if isQueryOpcode(frame.Opcode) {
		return s.admitQuery(ctx, frame, func(ctx context.Context) (*transport.Frame, error) {
			return handle(ctx, frame, s)
		})
	}
	return handle(ctx, frame, s)
}

// handleAuth processes an AUTH request: the login exchange's client-first, or,
// on the internode listener only, the node identity with the cluster token.
// The transport layer owns session
// state; this checks the request, sets the session identity through the
// context, and returns a reason code on every failure path.
func handleAuth(ctx context.Context, frame *transport.Frame, authMgr *AuthManager, s *Server, logger *slog.Logger) (*transport.Frame, error) {
	var req AuthRequest
	if err := bson.Unmarshal(frame.Payload, &req); err != nil {
		return authFailFrame(frame, transport.AuthFailInternal,
			fmt.Sprintf("could not decode AUTH request: %v", err)), nil
	}
	// Until a credential has checked out, the username is only what the
	// client sent: logs and audit entries repeat a bounded part of it.
	loggedUser := boundedIdentifier(req.Username)

	// Protocol version assertion (spec 3.1): a driver that believes it
	// speaks a different major gets a named failure at AUTH instead of a
	// decode failure later, and the log records which fleet version is
	// actually connecting. Unknown capability strings are ignored, never an
	// error.
	if req.ProtocolVersion != 0 && uint8(req.ProtocolVersion) != transport.ProtocolMajor {
		logger.Warn("client protocol version mismatch",
			"username", loggedUser,
			"client_protocol_version", req.ProtocolVersion,
			"server_protocol_version", transport.ProtocolMajor,
		)
		return authFailFrame(frame, transport.AuthFailProtocolMismatch,
			fmt.Sprintf("server speaks protocol %d, client sent %d", transport.ProtocolMajor, req.ProtocolVersion)), nil
	}
	if req.Client != "" || len(req.Capabilities) > 0 {
		logger.Info("client connect", "username", loggedUser, "client", boundedIdentifier(req.Client),
			"capabilities", boundedCapabilities(req.Capabilities))
	}

	// The session travels in the context; it is where identity is recorded so
	// transport never imports server (spec 3.7).
	sess, _ := transport.SessionFromContext(ctx)

	// Resumption tokens are gone: an AUTH that still carries one is refused
	// as EXCHANGE, before anything is checked, and whatever else it carries is
	// not looked at.
	if carriesToken(frame.Payload) {
		logger.Warn("AUTH with a resumption token refused", "addr", remoteAddr(sess))
		s.audit.Log(AuditEntry{Event: EventAuthFailure, User: loggedUser, Result: "token sent", AuthMethod: "token"})
		return uncheckedAuthFail(frame, transport.AuthFailExchange, exchangeRefusal("the AUTH frame carries a token")), nil
	}

	// A frame naming a mechanism or carrying a message is the login
	// exchange's client-first.
	if req.Mechanism != "" || req.Message != "" {
		return s.handleClientFirst(ctx, frame, req, authMgr, sess), nil
	}

	// Anything else is the username and password AUTH, which only the node
	// identity sent, on the internode listener. A user's password on the
	// driver port is refused before it is looked at, and not counted: the
	// client is one of an earlier version, not a guesser.
	if sess == nil || !sess.Peer {
		logger.Warn("plaintext password AUTH refused on the driver port", "addr", remoteAddr(sess))
		s.audit.Log(AuditEntry{Event: EventAuthFailure, User: loggedUser, Result: "password sent", AuthMethod: "password"})
		return uncheckedAuthFail(frame, transport.AuthFailExchange, exchangeRefusal("the AUTH frame carries a password")), nil
	}

	// The internode listener was for the earlier cluster mode's members,
	// which presented the node identity. A user's password is refused here
	// before anything is checked: a user account must never become a session
	// of this port.
	if req.Username != NodeUser {
		logger.Warn("user credentials on internode listener", "addr", remoteAddr(sess))
		s.audit.Log(AuditEntry{Event: EventAuthFailure, User: loggedUser, Result: "user credentials on internode port", AuthMethod: "password"})
		return authFailFrame(frame, transport.AuthFailCredentials,
			"user accounts are not accepted on the internode listener; connect to the driver port (HOARDDB_TCP_LISTEN, 7433 by default)"), nil
	}

	// The node identity is accepted once per connection, like a login
	// exchange (spec 3.8).
	if !sess.BeginExchange() {
		logger.Warn("node AUTH on an already-claimed connection", "addr", sess.RemoteAddr)
		s.audit.Log(AuditEntry{Event: EventAuthFailure, User: loggedUser, Result: "already authenticated", AuthMethod: "password"})
		return authFailFrame(frame, transport.AuthFailAlreadyAuthed,
			"connection is already authenticated; reuse the session instead of sending a password again"), nil
	}
	// No node of this build accepts the node identity: the cluster token that
	// proved it went with the earlier cluster mode, and a ring member is
	// authenticated by its key in the ring's own handshake, not here. The
	// frame is refused whatever password it carries, and the session is given
	// no identity (TestRingNodeRefusesNodeAuth).
	logger.Warn("node auth failed", "reason", "invalid cluster token")
	s.audit.Log(AuditEntry{Event: EventAuthFailure, User: req.Username, Result: "invalid cluster token", AuthMethod: "password"})
	return authFailFrame(frame, transport.AuthFailCredentials, "invalid cluster token"), nil
}

// carriesToken reports whether an AUTH payload holds a token field, in any letter case: the
// request codec matches field names case-insensitively, so "Token" is a token as much as "token".
func carriesToken(payload []byte) bool {
	elements, err := bson.Raw(payload).Elements()
	if err != nil {
		return false
	}
	for _, element := range elements {
		if strings.EqualFold(element.Key(), "token") {
			return true
		}
	}
	return false
}

// remoteAddr names a session's peer for logs, tolerating a nil session (the
// direct handler calls in tests).
func remoteAddr(sess *transport.Session) string {
	if sess == nil {
		return ""
	}
	return sess.RemoteAddr
}

// authFailFrame builds an OpAuthFail with an explicit non-zero reason. Every
// failure path uses it so `Reason` is never left at the zero value.
func authFailFrame(frame *transport.Frame, reason transport.AuthFailReason, message string) *transport.Frame {
	payload, err := bson.Marshal(&AuthFailResponse{Reason: uint8(reason), Message: message})
	if err != nil {
		return errorFrame(frame, fmt.Errorf("encoding the AUTH_FAIL response: %w", err))
	}
	return transport.NewFrameWithID(transport.OpAuthFail, frame.RequestID, payload)
}

// uncheckedAuthFail builds an AUTH_FAIL for a refusal made before any
// credential was looked at, and marks it so the per-IP ledger does not count
// it as a failed login. The mark is not on the wire.
func uncheckedAuthFail(frame *transport.Frame, reason transport.AuthFailReason, message string) *transport.Frame {
	refusal := authFailFrame(frame, reason, message)
	refusal.MarkCredentialUnchecked()
	return refusal
}

// handleScan processes a bounded bucket scan request. It is a single
// request/response pair like handlePut, so the response carries OpScan itself.
func handleScan(ctx context.Context, frame *transport.Frame, s *Server) (*transport.Frame, error) {
	var req ScanRequest
	if err := bson.Unmarshal(frame.Payload, &req); err != nil {
		return errorResponse(frame, fmt.Errorf("unmarshal scan request: %w", err))
	}
	resp, err := s.ScanCtx(ctx, req)
	if err != nil {
		return errorResponse(frame, err)
	}
	return respond(frame, transport.OpScan, resp)
}

// handleGet processes a hash store GET request.
func handleGet(ctx context.Context, frame *transport.Frame, s *Server) (*transport.Frame, error) {
	var req FindRequest
	if err := bson.Unmarshal(frame.Payload, &req); err != nil {
		return errorResponse(frame, fmt.Errorf("unmarshal get request: %w", err))
	}
	resp, err := s.Find(req)
	if err != nil {
		return errorResponse(frame, err)
	}
	return respond(frame, transport.OpGetResponse, resp)
}

// handlePut processes a hash store PUT request.
func handlePut(ctx context.Context, frame *transport.Frame, s *Server) (*transport.Frame, error) {
	var req InsertRequest
	if err := bson.Unmarshal(frame.Payload, &req); err != nil {
		return errorResponse(frame, fmt.Errorf("unmarshal put request: %w", err))
	}
	req.verb = verbInsert
	resp, err := s.InsertCtx(ctx, req)
	if err != nil {
		return errorResponse(frame, err)
	}
	return respond(frame, transport.OpPut, resp)
}

// handleUpsert processes a hash or btree UPSERT: the document replaces the
// scalar fields of the one stored under its _id_ and the document's stores are
// kept. The answer is UPSERT_OK.
func handleUpsert(ctx context.Context, frame *transport.Frame, s *Server) (*transport.Frame, error) {
	var req InsertRequest
	if err := bson.Unmarshal(frame.Payload, &req); err != nil {
		return errorResponse(frame, fmt.Errorf("unmarshal upsert request: %w", err))
	}
	req.verb = verbUpsert
	resp, err := s.InsertCtx(ctx, req)
	if err != nil {
		return errorResponse(frame, err)
	}
	return respond(frame, transport.OpUpsertOK, resp)
}

// handleDelete processes a hash store DELETE request.
func handleDelete(ctx context.Context, frame *transport.Frame, s *Server) (*transport.Frame, error) {
	var req DeleteRequest
	if err := bson.Unmarshal(frame.Payload, &req); err != nil {
		return errorResponse(frame, fmt.Errorf("unmarshal delete request: %w", err))
	}
	resp, err := s.DeleteCtx(ctx, req)
	if err != nil {
		return errorResponse(frame, err)
	}
	return respond(frame, transport.OpDelete, resp)
}

// handleExists processes a hash store EXISTS request.
func handleExists(ctx context.Context, frame *transport.Frame, s *Server) (*transport.Frame, error) {
	var req FindRequest
	if err := bson.Unmarshal(frame.Payload, &req); err != nil {
		return errorResponse(frame, fmt.Errorf("unmarshal exists request: %w", err))
	}
	exists, err := s.Exists(req)
	if err != nil {
		return errorResponse(frame, err)
	}
	return respond(frame, transport.OpExistsResponse, map[string]bool{"exists": exists})
}

// handleBatchPut processes a batch insert request.
func handleBatchPut(ctx context.Context, frame *transport.Frame, s *Server) (*transport.Frame, error) {
	var req BatchInsertRequest
	if err := bson.Unmarshal(frame.Payload, &req); err != nil {
		return errorResponse(frame, fmt.Errorf("unmarshal batch put request: %w", err))
	}
	req.verb = verbInsert
	resp, err := s.BatchInsertCtx(ctx, req)
	if err != nil {
		return errorResponse(frame, err)
	}
	return respond(frame, transport.OpBatchPutOK, resp)
}

// handleBatchUpsert processes a BATCH_UPSERT: each document is an UPSERT of its
// own _id_. The answer is BATCH_UPSERT_OK.
func handleBatchUpsert(ctx context.Context, frame *transport.Frame, s *Server) (*transport.Frame, error) {
	var req BatchInsertRequest
	if err := bson.Unmarshal(frame.Payload, &req); err != nil {
		return errorResponse(frame, fmt.Errorf("unmarshal batch upsert request: %w", err))
	}
	req.verb = verbUpsert
	resp, err := s.BatchInsertCtx(ctx, req)
	if err != nil {
		return errorResponse(frame, err)
	}
	return respond(frame, transport.OpBatchUpsertOK, resp)
}

// handleFIFOPush processes a FIFO push request.
func handleFIFOPush(ctx context.Context, frame *transport.Frame, s *Server) (*transport.Frame, error) {
	var req PushRequest
	if err := bson.Unmarshal(frame.Payload, &req); err != nil {
		return errorResponse(frame, fmt.Errorf("unmarshal FIFO push request: %w", err))
	}
	req.verb = verbInsert
	resp, err := s.PushCtx(ctx, req)
	if err != nil {
		return errorResponse(frame, err)
	}
	return respond(frame, transport.OpFIFOPush, resp)
}

// handleFIFOPop processes a FIFO pop request.
func handleFIFOPop(ctx context.Context, frame *transport.Frame, s *Server) (*transport.Frame, error) {
	var req PopRequest
	if err := bson.Unmarshal(frame.Payload, &req); err != nil {
		return errorResponse(frame, fmt.Errorf("unmarshal FIFO pop request: %w", err))
	}
	resp, err := s.PopCtx(ctx, req)
	if err != nil {
		return errorResponse(frame, err)
	}
	return respond(frame, transport.OpFIFOPopResponse, resp)
}

// handleFIFOPeek processes a FIFO peek request.
func handleFIFOPeek(ctx context.Context, frame *transport.Frame, s *Server) (*transport.Frame, error) {
	var req PeekRequest
	if err := bson.Unmarshal(frame.Payload, &req); err != nil {
		return errorResponse(frame, fmt.Errorf("unmarshal FIFO peek request: %w", err))
	}
	resp, err := s.Peek(req)
	if err != nil {
		return errorResponse(frame, err)
	}
	return respond(frame, transport.OpFIFOPeek, resp)
}

// handleQueueClaim processes a claim of a fifo, lifo or heap bucket.
func handleQueueClaim(ctx context.Context, frame *transport.Frame, s *Server) (*transport.Frame, error) {
	var req ClaimRequest
	if err := bson.Unmarshal(frame.Payload, &req); err != nil {
		return errorResponse(frame, fmt.Errorf("unmarshal queue claim request: %w", err))
	}
	resp, err := s.ClaimCtx(ctx, req)
	if err != nil {
		return errorResponse(frame, err)
	}
	return respond(frame, transport.OpQueueClaim, resp)
}

// handleQueueAck processes an ack of a lease.
func handleQueueAck(ctx context.Context, frame *transport.Frame, s *Server) (*transport.Frame, error) {
	var req LeaseRequest
	if err := bson.Unmarshal(frame.Payload, &req); err != nil {
		return errorResponse(frame, fmt.Errorf("unmarshal queue ack request: %w", err))
	}
	resp, err := s.AckCtx(ctx, req)
	if err != nil {
		return errorResponse(frame, err)
	}
	return respond(frame, transport.OpQueueAck, resp)
}

// handleQueueRelease processes a release of a lease.
func handleQueueRelease(ctx context.Context, frame *transport.Frame, s *Server) (*transport.Frame, error) {
	var req LeaseRequest
	if err := bson.Unmarshal(frame.Payload, &req); err != nil {
		return errorResponse(frame, fmt.Errorf("unmarshal queue release request: %w", err))
	}
	resp, err := s.ReleaseCtx(ctx, req)
	if err != nil {
		return errorResponse(frame, err)
	}
	return respond(frame, transport.OpQueueRelease, resp)
}

// handleQueueExtend processes an extend of a lease.
func handleQueueExtend(ctx context.Context, frame *transport.Frame, s *Server) (*transport.Frame, error) {
	var req LeaseRequest
	if err := bson.Unmarshal(frame.Payload, &req); err != nil {
		return errorResponse(frame, fmt.Errorf("unmarshal queue extend request: %w", err))
	}
	resp, err := s.ExtendCtx(ctx, req)
	if err != nil {
		return errorResponse(frame, err)
	}
	return respond(frame, transport.OpQueueExtend, resp)
}

// handleDeadList processes a list of a bucket's dead entries.
func handleDeadList(_ context.Context, frame *transport.Frame, s *Server) (*transport.Frame, error) {
	var req DeadListRequest
	if err := bson.Unmarshal(frame.Payload, &req); err != nil {
		return errorResponse(frame, fmt.Errorf("unmarshal dead list request: %w", err))
	}
	resp, err := s.DeadList(req)
	if err != nil {
		return errorResponse(frame, err)
	}
	return respond(frame, transport.OpDeadList, resp)
}

// handleDeadRequeue processes a requeue of dead entries.
func handleDeadRequeue(ctx context.Context, frame *transport.Frame, s *Server) (*transport.Frame, error) {
	var req DeadMoveRequest
	if err := bson.Unmarshal(frame.Payload, &req); err != nil {
		return errorResponse(frame, fmt.Errorf("unmarshal dead requeue request: %w", err))
	}
	resp, err := s.DeadRequeueCtx(ctx, req)
	if err != nil {
		return errorResponse(frame, err)
	}
	return respond(frame, transport.OpDeadRequeue, resp)
}

// handleDeadDiscard processes a discard of dead entries.
func handleDeadDiscard(ctx context.Context, frame *transport.Frame, s *Server) (*transport.Frame, error) {
	var req DeadMoveRequest
	if err := bson.Unmarshal(frame.Payload, &req); err != nil {
		return errorResponse(frame, fmt.Errorf("unmarshal dead discard request: %w", err))
	}
	resp, err := s.DeadDiscardCtx(ctx, req)
	if err != nil {
		return errorResponse(frame, err)
	}
	return respond(frame, transport.OpDeadDiscard, resp)
}

// handleDeadRestore processes the write of one dead entry from a dump. A client
// frame never gets here: NewHandler refuses it.
func handleDeadRestore(ctx context.Context, frame *transport.Frame, s *Server) (*transport.Frame, error) {
	var req DeadRestoreRequest
	if err := bson.Unmarshal(frame.Payload, &req); err != nil {
		return errorResponse(frame, fmt.Errorf("unmarshal dead restore request: %w", err))
	}
	resp, err := s.DeadRestoreCtx(ctx, req)
	if err != nil {
		return errorResponse(frame, err)
	}
	return respond(frame, transport.OpDeadRestore, resp)
}

// handleLIFOPush processes a LIFO push request.
func handleLIFOPush(ctx context.Context, frame *transport.Frame, s *Server) (*transport.Frame, error) {
	var req PushRequest
	if err := bson.Unmarshal(frame.Payload, &req); err != nil {
		return errorResponse(frame, fmt.Errorf("unmarshal LIFO push request: %w", err))
	}
	req.verb = verbInsert
	resp, err := s.PushCtx(ctx, req)
	if err != nil {
		return errorResponse(frame, err)
	}
	return respond(frame, transport.OpLIFOPush, resp)
}

// handleLIFOPop processes a LIFO pop request.
func handleLIFOPop(ctx context.Context, frame *transport.Frame, s *Server) (*transport.Frame, error) {
	var req PopRequest
	if err := bson.Unmarshal(frame.Payload, &req); err != nil {
		return errorResponse(frame, fmt.Errorf("unmarshal LIFO pop request: %w", err))
	}
	resp, err := s.PopCtx(ctx, req)
	if err != nil {
		return errorResponse(frame, err)
	}
	return respond(frame, transport.OpLIFOPopResponse, resp)
}

// handleLIFOPeek processes a LIFO peek request.
func handleLIFOPeek(ctx context.Context, frame *transport.Frame, s *Server) (*transport.Frame, error) {
	var req PeekRequest
	if err := bson.Unmarshal(frame.Payload, &req); err != nil {
		return errorResponse(frame, fmt.Errorf("unmarshal LIFO peek request: %w", err))
	}
	resp, err := s.Peek(req)
	if err != nil {
		return errorResponse(frame, err)
	}
	return respond(frame, transport.OpLIFOPeek, resp)
}

// handleBTreeInsert processes a B+tree insert request.
func handleBTreeInsert(ctx context.Context, frame *transport.Frame, s *Server) (*transport.Frame, error) {
	var req InsertRequest
	if err := bson.Unmarshal(frame.Payload, &req); err != nil {
		return errorResponse(frame, fmt.Errorf("unmarshal btree insert request: %w", err))
	}
	req.verb = verbInsert
	resp, err := s.InsertCtx(ctx, req)
	if err != nil {
		return errorResponse(frame, err)
	}
	return respond(frame, transport.OpBTreeInsert, resp)
}

// handleBTreeLookup processes a B+tree lookup request.
func handleBTreeLookup(ctx context.Context, frame *transport.Frame, s *Server) (*transport.Frame, error) {
	var req FindRequest
	if err := bson.Unmarshal(frame.Payload, &req); err != nil {
		return errorResponse(frame, fmt.Errorf("unmarshal btree lookup request: %w", err))
	}
	resp, err := s.Find(req)
	if err != nil {
		return errorResponse(frame, err)
	}
	return respond(frame, transport.OpBTreeResponse, resp)
}

// handleBTreeRange processes a B+tree range scan request.
func handleBTreeRange(ctx context.Context, frame *transport.Frame, s *Server) (*transport.Frame, error) {
	var req BTreeRangeRequest
	if err := bson.Unmarshal(frame.Payload, &req); err != nil {
		return errorResponse(frame, fmt.Errorf("unmarshal btree range request: %w", err))
	}
	resp, err := s.RangeQueryCtx(ctx, req)
	if err != nil {
		return errorResponse(frame, err)
	}
	return respond(frame, transport.OpBTreeResponse, resp)
}

// handleSearch processes a secondary-index query.
func handleSearch(ctx context.Context, frame *transport.Frame, s *Server) (*transport.Frame, error) {
	var req SearchRequest
	if err := bson.Unmarshal(frame.Payload, &req); err != nil {
		return errorResponse(frame, fmt.Errorf("unmarshal search request: %w", err))
	}
	resp, err := s.SearchCtx(ctx, req)
	if err != nil {
		return errorResponse(frame, err)
	}
	return respond(frame, transport.OpSearch, resp)
}

// handleHeapPush processes a heap push request.
func handleHeapPush(ctx context.Context, frame *transport.Frame, s *Server) (*transport.Frame, error) {
	var req PushRequest
	if err := bson.Unmarshal(frame.Payload, &req); err != nil {
		return errorResponse(frame, fmt.Errorf("unmarshal heap push request: %w", err))
	}
	req.verb = verbInsert
	resp, err := s.PushCtx(ctx, req)
	if err != nil {
		return errorResponse(frame, err)
	}
	return respond(frame, transport.OpHeapPush, resp)
}

// handleHeapPop processes a heap pop request.
func handleHeapPop(ctx context.Context, frame *transport.Frame, s *Server) (*transport.Frame, error) {
	var req PopRequest
	if err := bson.Unmarshal(frame.Payload, &req); err != nil {
		return errorResponse(frame, fmt.Errorf("unmarshal heap pop request: %w", err))
	}
	resp, err := s.PopCtx(ctx, req)
	if err != nil {
		return errorResponse(frame, err)
	}
	return respond(frame, transport.OpHeapPopResponse, resp)
}

// handleCreateDB processes a create database request.
func handleCreateDB(ctx context.Context, frame *transport.Frame, s *Server) (*transport.Frame, error) {
	var req CreateDatabaseRequest
	if err := bson.Unmarshal(frame.Payload, &req); err != nil {
		return errorResponse(frame, fmt.Errorf("unmarshal create db request: %w", err))
	}
	resp, err := s.createDatabaseCtx(ctx, req)
	if err != nil {
		return errorResponse(frame, err)
	}
	s.audit.Log(AuditEntry{Event: EventSchemaCreate, Target: "database:" + req.Name, Result: "ok"})
	return respond(frame, transport.OpCreateDB, resp)
}

// handleCreateBucket processes a create bucket request.
func handleCreateBucket(ctx context.Context, frame *transport.Frame, s *Server) (*transport.Frame, error) {
	var req CreateBucketRequest
	if err := bson.Unmarshal(frame.Payload, &req); err != nil {
		return errorResponse(frame, fmt.Errorf("unmarshal create bucket request: %w", err))
	}
	resp, err := s.createBucketLocked(ctx, req)
	if err != nil {
		return errorResponse(frame, err)
	}
	s.audit.Log(AuditEntry{Event: EventSchemaCreate, Target: "bucket:" + req.Database + "." + req.Name, Result: "ok"})
	return respond(frame, transport.OpCreateBucket, resp)
}

// handleHealth processes a health check request. It exposes the same
// health payload the gRPC HealthCheck RPC returned.
func handleHealth(ctx context.Context, frame *transport.Frame, s *Server) (*transport.Frame, error) {
	resp, err := s.HealthCheck()
	if err != nil {
		return errorResponse(frame, err)
	}
	return respond(frame, transport.OpGetResponse, resp)
}

// handleListNodes processes a cluster node listing request. Nodes are
// ordered by node ID so the response is deterministic. An empty payload asks
// for the nodes alone: a BSON decode of nothing fails, and the clients that
// send nothing are the ones that never asked for more.
func handleListNodes(ctx context.Context, frame *transport.Frame, s *Server) (*transport.Frame, error) {
	var req NodeListRequest
	if len(frame.Payload) > 0 {
		if err := bson.Unmarshal(frame.Payload, &req); err != nil {
			return errorResponse(frame, fmt.Errorf("decode list nodes request: %w", err))
		}
	}
	known := s.KnownNodes()
	nodes := make([]*NodeInfo, 0, len(known))
	for _, n := range known {
		nodes = append(nodes, &n)
	}
	sort.Slice(nodes, func(i, j int) bool { return nodes[i].NodeID < nodes[j].NodeID })

	// A node with no cluster is standalone: it holds no membership, so the
	// member count, epoch, schema-change report and epoch history the old
	// replicated mode answered here went with the mode (slice 6a).
	resp := &NodeListResponse{Nodes: nodes, Standalone: true}
	if req.History {
		resp.HistoryReported = true
	}
	return respond(frame, transport.OpGetResponse, resp)
}

// refuseClientAdmitted is E-12: a client request carrying the admitted flag
// (spec §5.6). It covers every client opcode whose payload decodes into
// InsertRequest — OpPut (handlePut), OpUpsert (handleUpsert) and
// OpBTreeInsert (handleBTreeInsert) —
// because each reaches InsertCtx, which skips the name scan when the flag is
// set, and OpUpdate, whose admitted flag is a spread router's own write of its
// born set and skips the typed-field check (UpdateRequest.Admitted). The flag is read with the handler's own struct codec, never by an
// exact key: the codec falls back to a case-insensitive match, so "Admitted"
// sets the field as well as "admitted". The decode skips data's value by its
// length. A payload that does not decode is left to the handler to refuse.
func refuseClientAdmitted(frame *transport.Frame) error {
	if frame.Opcode != transport.OpPut && frame.Opcode != transport.OpUpsert && frame.Opcode != transport.OpBTreeInsert && frame.Opcode != transport.OpUpdate {
		return nil
	}
	var flag struct {
		Admitted bool `bson:"admitted"`
	}
	if err := bson.Unmarshal(frame.Payload, &flag); err != nil || !flag.Admitted {
		return nil
	}
	return &sentencedError{
		message: `The field "admitted" is internal to hoardDB's own repair path and cannot be set by a client. Remove it from the request.`,
		cause:   ErrAdmittedSetByClient,
	}
}

// refuseClientRepairBound refuses a client delete, put or btree insert that
// carries repair_bound, the bound only a consistent get's own repairs set: a
// client that set it could make a delete skip a document, or a write be
// dropped while reported a success. It is read with the handler's struct
// codec, as refuseClientAdmitted reads admitted. A node's repair is not a
// client frame: it reaches the owner through the cluster's write path.
func refuseClientRepairBound(frame *transport.Frame) error {
	if frame.Opcode != transport.OpDelete && frame.Opcode != transport.OpPut && frame.Opcode != transport.OpUpsert && frame.Opcode != transport.OpBTreeInsert {
		return nil
	}
	var bound struct {
		RepairBound uint64 `bson:"repair_bound"`
	}
	if err := bson.Unmarshal(frame.Payload, &bound); err != nil || bound.RepairBound == 0 {
		return nil
	}
	return &sentencedError{
		message: `The field "repair_bound" is internal to hoardDB's own repair path and cannot be set by a client. Remove it from the request.`,
		cause:   ErrRepairBoundSetByClient,
	}
}
