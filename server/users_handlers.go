package server

import (
	"context"
	"fmt"
	"github.com/hoarddb/hoarddb-server/namepolicy"
	"strings"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/transport"
)

// authRequestDedupWindow bounds how long a client mutation request_id is
// remembered, so a retry after a timeout is a no-op but the table cannot grow
// without limit (spec 6.1).
const authRequestDedupWindow = 10 * time.Minute

// IsReservedDatabaseName reports whether name is reserved for internal use.
// The check lives here so dump/restore can call the same function rather than
// growing a second definition of a legal name (user-store-build.md 15, item 5).
func IsReservedDatabaseName(name string) bool {
	return namepolicy.IsReservedDatabase(name)
}

// sessionUser returns the authenticated username behind a frame, or "" when
// there is none (the transport has already refused anonymous frames).
func sessionUser(ctx context.Context) string {
	if sess, ok := transport.SessionFromContext(ctx); ok {
		if identity, ok := sess.Identity(); ok {
			return identity.Username
		}
	}
	return ""
}

// authRequestAlreadyApplied reports whether this request_id was successfully
// applied inside the dedup window.
func (s *Server) authRequestAlreadyApplied(id string) bool {
	if id == "" {
		return false
	}
	s.authReqMu.Lock()
	defer s.authReqMu.Unlock()
	now := time.Now()
	for key, at := range s.authReqSeen {
		if now.Sub(at) > authRequestDedupWindow {
			delete(s.authReqSeen, key)
		}
	}
	_, ok := s.authReqSeen[id]
	return ok
}

// markAuthRequest records a successfully applied request_id.
func (s *Server) markAuthRequest(id string) {
	if id == "" {
		return
	}
	s.authReqMu.Lock()
	defer s.authReqMu.Unlock()
	s.authReqSeen[id] = time.Now()
}

// requestGrantor is the account behind a user-change frame, with its
// session's grants, for the ceiling the change is checked against. A call
// with no session is the server's own and has none.
func requestGrantor(ctx context.Context) *Grantor {
	sess, ok := transport.SessionFromContext(ctx)
	if !ok || sess == nil {
		return nil
	}
	identity, ok := sess.Identity()
	if !ok {
		return &Grantor{}
	}
	return &Grantor{Username: identity.Username, Grants: identity.Grants}
}

// grantsFromWire converts wire roles to the stored grant type.
func grantsFromWire(roles []UserRole) []Grant {
	grants := make([]Grant, 0, len(roles))
	for _, role := range roles {
		grants = append(grants, Grant(role))
	}
	return grants
}

// userMutationFrame marshals a mutation response.
func userMutationFrame(frame *transport.Frame, opcode transport.Opcode, resp UserMutationResponse) *transport.Frame {
	return respondFrame(frame, opcode, resp)
}

// malformedUserRequest is the refusal of a user-administration payload that does
// not decode. It carries ErrMalformedPayload so it answers INVALID_ARGUMENT: the
// client sent the bytes, and INTERNAL would tell it to report a server fault.
func malformedUserRequest(request string, cause error) error {
	return fmt.Errorf("%s request: %w (%v); nothing was changed. Build the request with the 'hoarddb' CLI or a current driver, which send the documented fields",
		request, ErrMalformedPayload, cause)
}

// handleUserCreate processes OpUserCreate. The frame carries a
// client-derived credential, never a plaintext password.
func handleUserCreate(ctx context.Context, frame *transport.Frame, s *Server) (*transport.Frame, error) {
	var req UserCreateRequest
	if err := bson.Unmarshal(frame.Payload, &req); err != nil {
		return errorResponse(frame, malformedUserRequest("user create", err))
	}
	if s.authRequestAlreadyApplied(req.RequestID) {
		return userMutationFrame(frame, transport.OpUserCreate, UserMutationResponse{
			Success: true, Message: "duplicate request ignored (already applied)", Version: s.auth.Version(),
		}), nil
	}

	enabled := true
	if req.Enabled != nil {
		enabled = *req.Enabled
	}
	if err := s.auth.CreateUserAs(requestGrantor(ctx), req.Username, legacyCredentialMaterial(req.Credential), grantsFromWire(req.Roles), enabled); err != nil {
		return errorResponse(frame, err)
	}
	s.markAuthRequest(req.RequestID)
	s.audit.Log(AuditEntry{Event: EventUserCreate, User: sessionUser(ctx), Target: "user:" + req.Username, Result: "ok"})
	return userMutationFrame(frame, transport.OpUserCreate, UserMutationResponse{
		Success: true, Message: fmt.Sprintf("user %q created", req.Username), Version: s.auth.Version(),
	}), nil
}

// handleUserAlter processes OpUserAlter.
func handleUserAlter(ctx context.Context, frame *transport.Frame, s *Server) (*transport.Frame, error) {
	var req UserAlterRequest
	if err := bson.Unmarshal(frame.Payload, &req); err != nil {
		return errorResponse(frame, malformedUserRequest("user alter", err))
	}
	if s.authRequestAlreadyApplied(req.RequestID) {
		return userMutationFrame(frame, transport.OpUserAlter, UserMutationResponse{
			Success: true, Message: "duplicate request ignored (already applied)", Version: s.auth.Version(),
		}), nil
	}

	// Every field is optional-with-presence (spec 12.4): absent means
	// unchanged, so a credentials-only alter must not touch the role set. The
	// changed list is computed once and serves both the audit Result and the
	// response echo the client checks (spec 6.1 item 3).
	changed := make([]string, 0, 3)
	spec := AlterSpec{Grantor: requestGrantor(ctx), Username: req.Username, Version: req.Version, Enabled: req.Enabled}
	if req.Roles != nil {
		r := grantsFromWire(*req.Roles)
		spec.Grants = &r
		changed = append(changed, "roles")
	}
	if req.Enabled != nil {
		changed = append(changed, "enabled")
	}
	if req.Credentials != nil {
		material := legacyCredentialMaterial(*req.Credentials)
		spec.Credential = &material
		changed = append(changed, "credentials")
	}
	version, err := s.auth.AlterUser(spec)
	if err != nil {
		return errorResponse(frame, err)
	}
	s.markAuthRequest(req.RequestID)
	// A disable or a new password closes that user's live sessions here, and
	// every other member closes its own when the change reaches it. A role
	// change does not: it takes effect at the next AUTH/refresh (spec 8.8).
	if (req.Enabled != nil && !*req.Enabled) || req.Credentials != nil {
		if closed := s.closeUserSessions(req.Username); closed > 0 {
			s.logger.Info("closed sessions for a user whose access was revoked", "username", req.Username, "closed", closed)
		}
	}
	// The audit line names the changed fields, so a password reset is
	// distinguishable from a role edit (spec 12.4).
	result := "no changes"
	if len(changed) > 0 {
		result = "changed: " + strings.Join(changed, ",")
	}
	s.audit.Log(AuditEntry{Event: EventUserAlter, User: sessionUser(ctx), Target: "user:" + req.Username, Result: result})
	return userMutationFrame(frame, transport.OpUserAlter, UserMutationResponse{
		Success: true, Message: fmt.Sprintf("user %q altered", req.Username), Version: version, Changed: changed,
	}), nil
}

// handleUserDrop processes OpUserDrop.
func handleUserDrop(ctx context.Context, frame *transport.Frame, s *Server) (*transport.Frame, error) {
	var req UserDropRequest
	if err := bson.Unmarshal(frame.Payload, &req); err != nil {
		return errorResponse(frame, malformedUserRequest("user drop", err))
	}
	if s.authRequestAlreadyApplied(req.RequestID) {
		return userMutationFrame(frame, transport.OpUserDrop, UserMutationResponse{
			Success: true, Message: "duplicate request ignored (already applied)", Version: s.auth.Version(),
		}), nil
	}
	if err := s.auth.DropUserAs(requestGrantor(ctx), req.Username); err != nil {
		return errorResponse(frame, err)
	}
	s.markAuthRequest(req.RequestID)
	// A drop closes that user's live sessions (spec 8.8); the close happens
	// after DropUser released the user-store lock.
	if closed := s.closeUserSessions(req.Username); closed > 0 {
		s.logger.Info("closed sessions for dropped user", "username", req.Username, "closed", closed)
	}
	s.audit.Log(AuditEntry{Event: EventUserDrop, User: sessionUser(ctx), Target: "user:" + req.Username, Result: "ok"})
	return userMutationFrame(frame, transport.OpUserDrop, UserMutationResponse{
		Success: true, Message: fmt.Sprintf("user %q dropped", req.Username), Version: s.auth.Version(),
	}), nil
}

// handleUserGrant processes OpUserGrant.
func handleUserGrant(ctx context.Context, frame *transport.Frame, s *Server) (*transport.Frame, error) {
	var req UserGrantRequest
	if err := bson.Unmarshal(frame.Payload, &req); err != nil {
		return errorResponse(frame, malformedUserRequest("user grant", err))
	}
	if s.authRequestAlreadyApplied(req.RequestID) {
		return userMutationFrame(frame, transport.OpUserGrant, UserMutationResponse{
			Success: true, Message: "duplicate request ignored (already applied)", Version: s.auth.Version(),
		}), nil
	}
	version, err := s.auth.GrantRoleAs(requestGrantor(ctx), req.Username, Grant{Role: req.Role.Role, DB: req.Role.DB})
	if err != nil {
		return errorResponse(frame, err)
	}
	s.markAuthRequest(req.RequestID)
	s.audit.Log(AuditEntry{Event: EventUserAlter, User: sessionUser(ctx), Target: "user:" + req.Username, Result: "grant " + req.Role.Role + "@" + req.Role.DB})
	return userMutationFrame(frame, transport.OpUserGrant, UserMutationResponse{
		Success: true, Message: fmt.Sprintf("granted %s@%s to %q", req.Role.Role, req.Role.DB, req.Username), Version: version,
	}), nil
}

// handleUserRevoke processes OpUserRevoke.
func handleUserRevoke(ctx context.Context, frame *transport.Frame, s *Server) (*transport.Frame, error) {
	var req UserRevokeRequest
	if err := bson.Unmarshal(frame.Payload, &req); err != nil {
		return errorResponse(frame, malformedUserRequest("user revoke", err))
	}
	if s.authRequestAlreadyApplied(req.RequestID) {
		return userMutationFrame(frame, transport.OpUserRevoke, UserMutationResponse{
			Success: true, Message: "duplicate request ignored (already applied)", Version: s.auth.Version(),
		}), nil
	}
	version, err := s.auth.RevokeRoleAs(requestGrantor(ctx), req.Username, Grant{Role: req.Role.Role, DB: req.Role.DB})
	if err != nil {
		return errorResponse(frame, err)
	}
	s.markAuthRequest(req.RequestID)
	s.audit.Log(AuditEntry{Event: EventUserAlter, User: sessionUser(ctx), Target: "user:" + req.Username, Result: "revoke " + req.Role.Role + "@" + req.Role.DB})
	return userMutationFrame(frame, transport.OpUserRevoke, UserMutationResponse{
		Success: true, Message: fmt.Sprintf("revoked %s@%s from %q", req.Role.Role, req.Role.DB, req.Username), Version: version,
	}), nil
}

// handleUserList processes OpUserList. Any authenticated node serves it, and it names this node as
// the one that serves user changes: a node that is not in a cluster holds its own users, and a
// cluster member's users are the cluster's table, changed by any member.
func handleUserList(ctx context.Context, frame *transport.Frame, s *Server) (*transport.Frame, error) {
	address, note := s.ownDriverAddress(), ""
	if address == "" {
		note = "tcp.listen is unset or malformed on this node; set it to host:port, for example 0.0.0.0:7433"
	}
	return respond(frame, transport.OpUserList, UserListResponse{
		Users:          s.auth.UserInfos(),
		Version:        s.auth.Version(),
		Master:         s.config.Server.NodeID,
		MasterAddr:     address,
		MasterAddrNote: note,
	})
}

// handleUserGet processes OpUserGet. Any authenticated node serves it.
func handleUserGet(ctx context.Context, frame *transport.Frame, s *Server) (*transport.Frame, error) {
	var req UserGetRequest
	if err := bson.Unmarshal(frame.Payload, &req); err != nil {
		return errorResponse(frame, malformedUserRequest("user get", err))
	}
	info, ok := s.auth.UserInfo(req.Username)
	if !ok {
		// An unknown user is a successful answer, as a miss is on every read
		// (errors.md section 2); the CLI reads found for its own sentence.
		return respond(frame, transport.OpUserGet, UserGetResponse{
			Found:   false,
			Version: s.auth.Version(),
			Message: fmt.Sprintf("user %q not found; %s", req.Username, userListHint),
		})
	}
	return respond(frame, transport.OpUserGet, UserGetResponse{Found: true, User: info, Version: s.auth.Version()})
}

// legacyCredentialMaterial is the client material of the legacy UserCredential: its salt and the
// two keys it carries, which validateCredentialMaterial then checks for base64 and length. The wire
// carries the keys the client made, so the node derives nothing here.
func legacyCredentialMaterial(c UserCredential) CredentialMaterial {
	return CredentialMaterial{Algo: c.Algo, Salt: c.Salt, StoredKey: c.StoredKey, ServerKey: c.ServerKey, Params: c.Params}
}
