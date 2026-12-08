package transport

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"sync/atomic"

	"github.com/hoarddb/hoarddb-bson/bson"
)

// oversizedResponses counts handler responses the frame-length guard in
// ServeFrame replaced with RESULT_TOO_LARGE. Every one is a server bug: the
// query accounting that should have refused the result missed a retention.
var oversizedResponses atomic.Uint64

// OversizedResponses reports how many handler responses this process has
// replaced with RESULT_TOO_LARGE because their frame would have exceeded
// MaxFrameLength. Any non-zero value is a server bug.
func OversizedResponses() uint64 {
	return oversizedResponses.Load()
}

// ErrResponseWrite is a response the connection could not take: its write
// failed or missed its deadline. After one, a TLS connection fails every later
// write too, so the client is treated as gone (query-pipelining spec §3.4):
// the caller cancels the connection's work and closes it, and writes nothing
// more to it.
var ErrResponseWrite = errors.New("writing the response failed; the connection cannot be answered on")

// responseWriteFailed wraps a failed response write in ErrResponseWrite.
func responseWriteFailed(what string, op Opcode, err error) error {
	return fmt.Errorf("%w: %s %s: %w", ErrResponseWrite, what, op, err)
}

// ErrLoginRevoked ends a connection whose login the server revoked: its
// account was dropped, disabled or given new credentials after it logged in.
// ServeFrame has already answered the frame with NOT_AUTHENTICATED; the
// caller closes the connection without writing anything more.
var ErrLoginRevoked = errors.New("the login behind this connection was revoked")

// LoginStanding is shared by the sessions one account opened under one set of
// credentials. The server revokes it when that account is dropped, disabled
// or given new credentials, on every node that applies the change, and the
// frame gate ends those sessions at their next frame. A role change does not
// revoke it: roles reach an open connection at its next login.
type LoginStanding struct {
	revoked atomic.Bool
}

// Revoke marks the standing revoked; every session holding it is ended.
func (s *LoginStanding) Revoke() {
	s.revoked.Store(true)
}

// Revoked reports whether the standing was revoked. A nil standing, which the
// node identity has, is never revoked.
func (s *LoginStanding) Revoked() bool {
	return s != nil && s.revoked.Load()
}

// RequestHandler processes a decoded frame and returns a response.
type RequestHandler func(ctx context.Context, frame *Frame) (*Frame, error)

// Session is the per-connection state the frame gate needs, with no
// transport type in it — the TCP listener is the only transport left, but
// this stays transport-agnostic on purpose: before this extraction there
// was a QUIC gate and a second copy on the TCP path, and two gates drift
// apart (the failure mode that already produced a dead duplicate dispatcher
// in this repo).
type Session struct {
	// Authenticated is true after a successful login.
	Authenticated bool
	// RemoteAddr is the peer address for logging and per-IP limiting. Fixed
	// at construction.
	RemoteAddr string
	// Peer is true when the connection arrived on the internode listener
	// (PeerMode); alone it means only that, not that the session is a cluster
	// member. It is one of the two conditions in
	// server/authz.go:clusterMemberSession, which also requires the NodeUser
	// identity, and server/dispatch.go:handleAuth grants that identity to no
	// connection; user credentials are refused here. Carried on Session, it
	// costs handleAuth no sixth parameter.
	Peer bool

	mu sync.Mutex // protects Authenticated and the AUTH claim
	// identity is the authenticated user, set by the server's AUTH handler
	// through the context (transport cannot import server). It is published as
	// a whole immutable snapshot: SetIdentity stores a new value and never
	// mutates one a reader may hold, so a read needs no mutex and no copy
	// (spec 3.7, BUG-0098).
	identity atomic.Pointer[Identity]
	// exchangeClaimed records that this connection's one login exchange has
	// been begun. It is claimed before anything is looked up so concurrent
	// pipelined AUTH frames cannot each begin one (spec 3.8; the exchange takes
	// one proof per connection).
	exchangeClaimed bool
	// pending is the exchange waiting for its client-final, set by the server
	// at client-first and taken (and cleared) by the first OpAuthProof. Guarded
	// by mu. One per connection, freed at the proof or when the connection ends.
	pending *LoginExchange
	// endAfterReply is set by a change the session made to its own account
	// (password, disable, drop): the reply is written first and the connection
	// is closed after it, so the requester learns the outcome and the session
	// still ends (BUG-1007). Read only by the connection's own dispatch.
	endAfterReply atomic.Bool
	// peerNode is the member node id this internode connection speaks for:
	// the sender named by its first request that names one (BindPeerNode).
	// Guarded by mu. One string per connection, nothing per bucket.
	peerNode      string
	peerNodeBound bool
}

// BindPeerNode ties the connection to the member node id its requests name
// as their sender. The first call binds claimed; every later call reports
// whether claimed is the bound id, and returns the bound id. The cluster
// token every member holds says only that the caller is a member, so without
// this one connection could speak for several members in turn, moving what
// the receiver records for each of them.
func (s *Session) BindPeerNode(claimed string) (bound string, ok bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.peerNodeBound {
		s.peerNode, s.peerNodeBound = claimed, true
	}
	return s.peerNode, s.peerNode == claimed
}

// ScopedGrant is one {role, db} pair carried on a session identity. The wire
// claims stay flat for driver compatibility (auth-token-spec.md 3.7), but the
// authorization gate needs the pairing the record actually holds, so it is
// reconstructed at AUTH and frozen on the session for that connection.
type ScopedGrant struct {
	Role string
	DB   string
}

// Identity is who a connection is. It is written once, by the login, and read
// for audit attribution, per-frame logging, and the authorization gate. The
// value a session publishes is immutable: SetIdentity copies its argument and
// installs a whole new value, so a reader may hold the slices without copying
// them and must not modify them.
type Identity struct {
	Username string
	// Roles and Databases are the flat role and database lists, kept for
	// audit. Authorization reads Grants, not these: matching the two lists
	// independently lets a role in one database satisfy another.
	Roles     []string
	Databases []string
	// Grants is the typed, database-scoped grant set frozen at AUTH. An empty
	// set fails closed for every non-ActionNone rule.
	Grants []ScopedGrant
	// Standing is the account's login standing, taken at AUTH together with
	// the credentials checked. One atomic load per frame tells the gate the
	// account is still as it was; it costs nothing per bucket.
	Standing *LoginStanding
	// Incarnation is the account's created_seq in a cluster's user table (the
	// commit that created it), so a user command names the account the
	// session logged in as and not a later one of the same name (ring user
	// store spec 4.2 B17). Zero on a node without a cluster.
	Incarnation int64
}

// LoginExchange is what the server keeps between a login exchange's
// client-first and its client-final. It is opaque to this
// package: the session holds it so a pipelined proof finds it under the
// session's own lock, and only the server reads it.
type LoginExchange struct {
	// Username is the name client-first carried, decoded.
	Username string
	// Prefix is client-first-bare "," server-first, as received and sent: the
	// first two parts of AuthMessage, never re-encoded.
	Prefix []byte
	// Nonce is the combined nonce sent in server-first.
	Nonce string
	// Salt is the salt challenged; a record whose salt differs at the proof
	// changed since the challenge.
	Salt []byte
	// Known is false for a name with no enabled account, whose challenge
	// carried a fabricated or unusable salt.
	Known bool
}

// BeginExchange claims this connection's single login exchange. It returns
// false when the connection already authenticated or already claimed its
// exchange, including when a concurrent pipelined AUTH frame raced it.
//
// Pipelined password guessing has two bounds, and neither may be weakened on
// the strength of the other. This claim is the per-connection bound: one
// checked credential per connection (BUG-0236, pinned by
// TestPipelinedPasswordAuthChecksOnePasswordPerConnection and
// TestSecondExchangeOnAuthenticatedConnectionRefused). The per-IP ledger's
// in-flight reservation is the per-address bound across connections (pinned
// by TestTCPAuthLimitHoldsForParallelAttempts).
func (s *Session) BeginExchange() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.Authenticated || s.exchangeClaimed {
		return false
	}
	s.exchangeClaimed = true
	return true
}

// SetExchange records the exchange waiting for its client-final. The server
// calls it once, after BeginExchange succeeded and before it answers with
// server-first.
func (s *Session) SetExchange(exchange LoginExchange) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.pending = &exchange
}

// TakeExchange returns the exchange waiting for its client-final and clears
// it, so of two pipelined proofs only the first is checked. ok is false when
// none is waiting.
func (s *Session) TakeExchange() (exchange LoginExchange, ok bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.pending == nil {
		return LoginExchange{}, false
	}
	exchange, s.pending = *s.pending, nil
	return exchange, true
}

// SetIdentity records the authenticated user. The slices are copied so the
// caller cannot mutate the session's identity afterwards, and the whole
// identity is published in one atomic store, so a concurrent read sees either
// all of the old identity or all of the new one (spec 3.7, BUG-0098).
func (s *Session) SetIdentity(id Identity) {
	s.identity.Store(&Identity{
		Username:    id.Username,
		Roles:       append([]string(nil), id.Roles...),
		Databases:   append([]string(nil), id.Databases...),
		Grants:      append([]ScopedGrant(nil), id.Grants...),
		Standing:    id.Standing,
		Incarnation: id.Incarnation,
	})
}

// Identity returns the session identity. Its Roles, Databases and Grants are
// the published snapshot's own slices, which must not be modified: SetIdentity
// replaces the snapshot and never writes one a reader may hold, so a reader
// may keep them across the whole session without a race (spec 3.7). That
// immutability is what makes a copy-free read safe, and a copy of three short
// slices on every authorized frame was the per-call cost BUG-0098 removed;
// PipelineFrames dispatches admitted frames concurrently, so the publication
// has to stay atomic.
func (s *Session) Identity() (Identity, bool) {
	snapshot := s.identity.Load()
	if snapshot == nil {
		return Identity{}, false
	}
	return *snapshot, true
}

// sessionContextKey is a private context key so no other package can collide
// with it.
type sessionContextKey struct{}

// WithSession attaches the connection's Session to its context. The server's
// AUTH handler reads it to set identity without transport importing server.
func WithSession(ctx context.Context, sess *Session) context.Context {
	return context.WithValue(ctx, sessionContextKey{}, sess)
}

// SessionFromContext returns the Session attached by WithSession.
func SessionFromContext(ctx context.Context) (*Session, bool) {
	sess, ok := ctx.Value(sessionContextKey{}).(*Session)
	return sess, ok
}

// servedBeforeLogin reports whether a connection that has not logged in may
// send op. The two login frames and PING are the only requests a client makes
// before login; AUTH_CHALLENGE, AUTH_OK, AUTH_FAIL and PONG are what the
// server sends back, so a client that sends one is refused like any other
// request.
func servedBeforeLogin(op Opcode) bool {
	return isLoginFrame(op) || op == OpPing
}

// isLoginFrame reports whether op is one of the two frames a client sends in
// the login exchange: AUTH (client-first, or the plaintext password the
// exchange is replacing) and AUTH_PROOF (client-final). Both pass through the per-IP
// ledger and serveAuthFrame.
func isLoginFrame(op Opcode) bool {
	return op == OpAuth || op == OpAuthProof
}

// MarkAuthenticated records a successful AUTH. Authenticated is written by
// the AUTH path and read by the gate for every other frame, so the write
// and the reads must not race.
func (s *Session) MarkAuthenticated() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.Authenticated = true
}

// loginRevoked reports whether the login this session holds was revoked
// since it authenticated.
func (s *Session) loginRevoked() bool {
	snapshot := s.identity.Load()
	return snapshot != nil && snapshot.Standing.Revoked()
}

// IsAuthenticated reports whether AUTH has succeeded on this session.
func (s *Session) IsAuthenticated() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.Authenticated
}

// EndAfterReply asks the connection to write its current reply and then close:
// the session changed its own account, so it must learn the outcome before the
// server ends it (BUG-1007). The session registry leaves such a session out of
// the close pass, because that pass runs before the reply is written.
func (s *Session) EndAfterReply() {
	s.endAfterReply.Store(true)
}

// UndoEndAfterReply clears a request to end after the reply, for a change that
// was refused: nothing happened, so the session goes on.
func (s *Session) UndoEndAfterReply() {
	s.endAfterReply.Store(false)
}

// EndsAfterReply reports whether the session is waiting for its reply before
// it is closed. The registry reads it; the connection's dispatch consumes it.
func (s *Session) EndsAfterReply() bool {
	return s.endAfterReply.Load()
}

// TakeEndAfterReply reports whether the session is waiting for its reply and
// clears the mark, so one reply ends the connection once.
func (s *Session) TakeEndAfterReply() bool {
	return s.endAfterReply.Swap(false)
}

// ServeFrame applies the per-connection auth gate to one decoded frame and
// writes its response. It returns the handler's error, if any; a fatal
// handler error is answered by the caller (TCP: an OpError frame, and the
// connection closed once the requests already in flight on it have answered
// or the frame timeout has passed). A handler that holds an answer, a
// refusal included, returns it with a nil error: the frame returned with an
// error is not written. A write that fails returns ErrResponseWrite,
// after the response's written hook has run.
func ServeFrame(ctx context.Context, sess *Session, frame *Frame, w io.Writer,
	handler RequestHandler, log *slog.Logger) error {

	// Auth gate: block non-AUTH frames until authenticated. Option B
	// (token-based) requires this; Option A (client certs) would already be
	// authenticated at the TLS layer.
	if !sess.IsAuthenticated() && !servedBeforeLogin(frame.Opcode) {
		log.Warn("unauthenticated stream rejected",
			"addr", sess.RemoteAddr,
			"opcode", frame.Opcode,
		)
		if err := WriteErrorResponse(w, ErrNotAuthenticated,
			"connection not authenticated; send AUTH first",
			frame.RequestID); err != nil {
			return responseWriteFailed("refusing an unauthenticated", frame.Opcode, err)
		}
		return nil
	}

	if sess.loginRevoked() {
		log.Info("ending a connection whose login was revoked", "addr", sess.RemoteAddr, "opcode", frame.Opcode)
		if err := WriteErrorResponse(w, ErrNotAuthenticated,
			"this connection's login is no longer valid: the account was dropped, disabled or given a new password; connect and log in again",
			frame.RequestID); err != nil {
			return responseWriteFailed("refusing a revoked login's", frame.Opcode, err)
		}
		return ErrLoginRevoked
	}

	// Handle PING directly without going through the handler.
	if frame.Opcode == OpPing {
		pong := NewFrameWithID(OpPong, frame.RequestID, nil)
		if err := WriteFrame(w, pong); err != nil {
			return responseWriteFailed("answering", frame.Opcode, err)
		}
		return nil
	}

	if isLoginFrame(frame.Opcode) {
		return serveAuthFrame(ctx, authFrameRequest{Session: sess, Frame: frame, Writer: w, Handler: handler, Log: log})
	}

	// Dispatch to the handler. A handler that returns an error has released
	// whatever its response would have held, so nothing is written and no
	// written hook fires.
	resp, err := handler(ctx, frame)
	if err != nil {
		log.Error("handler error",
			"addr", sess.RemoteAddr,
			"opcode", frame.Opcode,
			"error", err,
		)
		return err
	}
	// The response's written hook fires exactly once, after the last write
	// below has returned, whether it succeeded or failed (spec §3.1).
	if hook := resp.TakeWrittenHook(); hook != nil {
		defer hook()
	}

	// The frame-length guard (query-pipelining spec §3.3). The peer's
	// DecodeFrame refuses a body over MaxFrameLength and cannot find the next
	// frame after it, so writing one would lose the connection and every
	// request in flight on it. The body is measured as DecodeFrame measures
	// it: opcode, request ID and payload, not the header.
	if bodyLen := 1 + RequestIDLen + len(resp.Payload); bodyLen > MaxFrameLength {
		oversizedResponses.Add(1)
		message := fmt.Sprintf("the %s response is %d bytes, over the %d MiB frame limit, so it was not sent. "+
			"This is a server bug: the result should have been refused before it grew this large. "+
			"Report it with the request that caused it; a smaller request (a lower limit, or a narrower filter) "+
			"avoids it meanwhile", frame.Opcode, bodyLen, MaxFrameLength>>20)
		log.Error("response over the frame limit replaced by RESULT_TOO_LARGE; this is a server bug",
			"addr", sess.RemoteAddr,
			"opcode", frame.Opcode,
			"bytes", bodyLen,
			"limit", MaxFrameLength,
		)
		if err := WriteErrorResponse(w, ErrResultTooLarge, message, frame.RequestID); err != nil {
			return responseWriteFailed("refusing the oversized response to", frame.Opcode, err)
		}
		return nil
	}

	if err := WriteFrame(w, resp); err != nil {
		return responseWriteFailed("answering", frame.Opcode, err)
	}
	return nil
}

// authLedgerEffect is what one AUTH frame does to the per-IP failed-login
// ledger (spec 5.5).
type authLedgerEffect uint8

const (
	// authLedgerCount records a failed login. It is the zero value so an
	// outcome nobody classified fails closed.
	authLedgerCount authLedgerEffect = iota
	// authLedgerUntouched is a frame that did not fail a credential check:
	// a login, or a refusal that checked nothing. A success is deliberately
	// not a clear, because an address could otherwise reset its count by
	// logging in to an account of its own between guesses (BUG-1020).
	authLedgerUntouched
)

// authFrameRequest is one AUTH frame and everything serveAuthFrame needs to
// answer it.
type authFrameRequest struct {
	Session *Session
	Frame   *Frame
	Writer  io.Writer
	Handler RequestHandler
	Log     *slog.Logger
	// Record, when set, receives the frame's effect on the per-IP ledger. It
	// runs before the reply is written, so a client that sends its next AUTH
	// the instant it reads the reply is judged against a ledger that already
	// holds this outcome.
	Record func(authLedgerEffect)
}

// serveAuthFrame runs one AUTH frame through the handler, marks the session
// authenticated on AUTH_OK, reports the frame's effect on the per-IP ledger,
// and then writes the response.
//
// No login clears the ledger: failures decay with time only (BUG-1020). A
// challenge, which answers client-first, and a refusal that checked no
// credential (RATE_LIMITED: spec §4 item 3e; ALREADY_AUTHED: the connection's
// one exchange was already claimed; or any refusal the handler marked with
// MarkCredentialUnchecked) are not counted. Every refused client-final is.
func serveAuthFrame(ctx context.Context, req authFrameRequest) error {
	sess, frame, log := req.Session, req.Frame, req.Log
	record := func(effect authLedgerEffect) {
		if req.Record != nil {
			req.Record(effect)
		}
	}

	wasAuthenticated := sess.IsAuthenticated()
	resp, err := req.Handler(ctx, frame)
	if err != nil {
		log.Error("auth handler error", "addr", sess.RemoteAddr, "error", err)
		return err
	}
	effect := authLedgerCount
	if resp.Opcode == OpAuthOK {
		if _, ok := sess.Identity(); !ok {
			// An authenticated-but-anonymous session is worse than a failed
			// auth: audit would record nobody. Refuse loudly and do not mark
			// the session authenticated (spec 3.7).
			log.Error("AUTH_OK without a session identity; refusing to authenticate",
				"addr", sess.RemoteAddr)
			if wasAuthenticated {
				record(authLedgerUntouched)
			} else {
				record(authLedgerCount)
			}
			if err := WriteErrorResponse(req.Writer, ErrInternal,
				"server bug: authenticated session has no identity",
				frame.RequestID); err != nil {
				return responseWriteFailed("refusing an identity-less AUTH_OK to", frame.Opcode, err)
			}
			return nil
		}
		sess.MarkAuthenticated()
		method := "password"
		if frame.Opcode == OpAuthProof {
			method = "scram"
		}
		effect = authLedgerUntouched
		log.Info("client authenticated", "addr", sess.RemoteAddr, "auth_method", method)
	}
	switch reason := authFailReasonOf(resp); {
	case wasAuthenticated:
		effect = authLedgerUntouched
	case frame.Opcode == OpAuth && resp.Opcode == OpAuthChallenge:
		// Client-first checks no credential: a challenge is no failure, and a
		// locked-out address was refused before it got one. The explicit case
		// matters, because the default counts.
		effect = authLedgerUntouched
	case reason == AuthFailRateLimited || reason == AuthFailAlreadyAuthed:
		effect = authLedgerUntouched
	case resp.CredentialUnchecked():
		// INTERNAL covers server errors after a check as well, so the reason
		// code cannot say "not checked"; the handler's marker does (BUG-0237).
		effect = authLedgerUntouched
	}
	record(effect)
	if err := WriteFrame(req.Writer, resp); err != nil {
		return responseWriteFailed("answering", frame.Opcode, err)
	}
	return nil
}

// authFailReasonOf returns the reason code of an AUTH_FAIL response, or the
// zero value (never a valid reason) for any other response or an AUTH_FAIL
// whose payload carries none. Unknown means "count it": the ledger fails
// closed.
func authFailReasonOf(resp *Frame) AuthFailReason {
	if resp.Opcode != OpAuthFail || len(resp.Payload) == 0 {
		return 0
	}
	var fail struct {
		Reason uint8 `bson:"reason"`
	}
	if err := bson.Unmarshal(resp.Payload, &fail); err != nil {
		return 0
	}
	return AuthFailReason(fail.Reason)
}
