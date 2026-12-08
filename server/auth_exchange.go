package server

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"fmt"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/authscram"
	"github.com/hoarddb/hoarddb-server/clusterpepper"
	"github.com/hoarddb/hoarddb-server/transport"
)

// The server half of the login exchange, scram-argon2id: client-first
// on OpAuth is answered with server-first on OpAuthChallenge, client-final on OpAuthProof with
// OpAuthOK carrying server-final, or OpAuthFail. The server runs no Argon2: a challenge costs one
// HMAC (the unknown-name salt, computed for every name), a proof two HMACs to unmask the keys, one
// HMAC and one SHA-256 to check it and one HMAC to sign. Rule 11: one LoginExchange per connection
// between its two frames; nothing per bucket.

// unknownUserSaltHook, when set, is called each time a client-first computes the salt an unknown
// name is challenged with. Tests count it.
var unknownUserSaltHook func()

// errCredentialsRefused is every proof refused for its credential: a wrong proof, an unknown or
// disabled account, or a record whose salt changed since the challenge. The client is told the
// same for each, so the reply names no account.
var errCredentialsRefused = errors.New("the proof does not check against a usable credential")

// credentialsRefusalMessage is the CREDENTIALS text (§4.5).
const credentialsRefusalMessage = "invalid username or password. Check both; if the password was changed, connect with the new one; " +
	"an administrator can set a new one with 'alter user <name> password'"

// errNoNodePasswordKey refuses a client-first on a one-voter node whose keyring holds no key: it
// can neither unmask a credential nor fabricate an unknown name's salt.
var errNoNodePasswordKey = errors.New("logins are not available on this node: it holds no password key (its keyring auth.token.key is empty or could not be read). " +
	"Check the node's start-up log for the keyring error, restore the file from a backup, and restart the node")

// exchangeRefusal is the EXCHANGE text (§4.5): rule is the rule broken.
func exchangeRefusal(rule string) string {
	return "the login exchange was refused: " + rule + ". hoardDB logs in with a challenge-response exchange (scram-argon2id) " +
		"and never takes a password or token at login; use hoarddb-go or the hoarddb CLI of this version"
}

// loginPepper is the key a node checks logins under: the cluster's password key on a member, the
// pepper of the keyring's current key on a one-voter node. It unmasks credentials and fabricates
// unknown names' salts.
type loginPepper struct {
	member     bool
	clusterKey clusterpepper.Key
	clusterKID string
	nodePepper []byte
}

// loginPepper is this node's password key, or the refusal of every login now: a node without it
// cannot answer an unknown name the way it answers a known one, so it answers neither (M24).
func (am *AuthManager) loginPepper() (loginPepper, error) {
	if am.clusterMember {
		key, kid, err := am.passwordKey()
		if err != nil {
			return loginPepper{}, err
		}
		return loginPepper{member: true, clusterKey: key, clusterKID: kid}, nil
	}
	key := am.keyring.Current()
	if len(key.Bytes) == 0 {
		return loginPepper{}, errNoNodePasswordKey
	}
	return loginPepper{nodePepper: PepperForKey(key, am.deploymentID)}, nil
}

// unknownUserSalt is the salt name is challenged with when no enabled account holds it.
func (p loginPepper) unknownUserSalt(name string, saltLen int) ([]byte, error) {
	if unknownUserSaltHook != nil {
		unknownUserSaltHook()
	}
	if p.member {
		return p.clusterKey.UnknownUserSalt(name, saltLen)
	}
	salt, err := authscram.UnknownUserSalt(p.nodePepper, name, saltLen)
	if err != nil {
		return nil, fmt.Errorf("an unknown name's salt under this node's password key: %w", err)
	}
	return salt, nil
}

// recordMask is the masker a record's keys were masked with, chosen by where the record came from
// (ring user store spec 5.5): a row of the cluster's table under the cluster's key, a users.json
// record under the pepper for the kid it names, which is what makes a pepper-key rotation a
// window rather than a fleet-wide re-auth. A miss means the key material changed and the operator
// has to restore it or reset the password: say so, because "invalid password" would send them
// looking in the wrong place.
func (am *AuthManager) recordMask(username string, material CredentialMaterial, fromCluster bool, clusterKey clusterpepper.Key, clusterKID string) (credentialMasker, error) {
	if fromCluster {
		if !am.clusterMember || material.PepperKID != clusterKID {
			return nil, fmt.Errorf("%w: user %q: its password was peppered with the cluster key %q and this node holds %q",
				ErrPepperKeyMissing, username, material.PepperKID, clusterKID)
		}
		return clusterKey.Mask, nil
	}
	key, ok := am.keyring.KeyByID(material.PepperKID)
	if !ok {
		return nil, fmt.Errorf("%w: user %q: the key material changed — the pepper key %q this password was written under is not in the keyring; restore the key material (auth.token.key and HOARDDB_AUTH_DEPLOYMENT_ID) or reset the password with --reset-password",
			ErrPepperKeyMissing, username, material.PepperKID)
	}
	return pepperMasker(PepperForKey(key, am.deploymentID)), nil
}

// loginChallenge is what server-first carries for one name.
type loginChallenge struct {
	salt   []byte
	params Argon2Params
	// known is true for an enabled account; a disabled one is challenged with its real salt and an
	// unknown name with a fabricated one, and both are refused at the proof.
	known bool
}

// challengeFor is the challenge for name. The unknown-name salt is computed for every name, known
// or not, so the two cost the same HMAC (§4.3, review F5).
func (am *AuthManager) challengeFor(name string, pepper loginPepper) (loginChallenge, error) {
	// The clients' constants, not anything this node chose: every account a client creates
	// carries them, and so does every account the server derives (final review F2).
	shape := defaultArgon2Params()
	fabricated, err := pepper.unknownUserSalt(name, shape.SaltLen)
	if err != nil {
		return loginChallenge{}, err
	}
	am.mu.RLock()
	record, exists := am.users[name]
	var material CredentialMaterial
	var enabled bool
	if exists {
		material, enabled = record.Credentials, record.Enabled
	}
	am.mu.RUnlock()
	if !exists {
		return loginChallenge{salt: fabricated, params: shape}, nil
	}
	salt, err := base64.StdEncoding.DecodeString(material.Salt)
	if err != nil {
		return loginChallenge{}, fmt.Errorf("user %q has a stored salt that is not base64; reset its password with 'alter user <name> password': %w", name, err)
	}
	return loginChallenge{salt: salt, params: material.Params, known: enabled}, nil
}

// provenLogin is a login the proof checked: the record it was checked against, with the standing
// taken under the same read, and the ServerSignature server-final carries.
type provenLogin struct {
	record          *UserRecord
	serverSignature [authscram.KeyLen]byte
}

// checkProof checks a client-final's proof against the record of exchange's name. A record that is
// gone, disabled, or holds another salt than the one challenged is refused after the same HMAC
// work as a wrong proof (§4.4).
func (am *AuthManager) checkProof(exchange transport.LoginExchange, pepper loginPepper, authMessage []byte, proof [authscram.KeyLen]byte) (provenLogin, error) {
	am.mu.RLock()
	record, exists := am.users[exchange.Username]
	usable := exists && exchange.Known && record.Enabled && bytes.Equal(storedSalt(record.Credentials), exchange.Salt)
	var copied *UserRecord
	if usable {
		copied = copyRecordLocked(record)
		copied.standing = am.standingLocked(exchange.Username)
	}
	am.mu.RUnlock()
	if !usable {
		imitateProofCheck(authMessage, proof)
		return provenLogin{}, errCredentialsRefused
	}

	mask, err := am.recordMask(copied.Username, copied.Credentials, copied.createdSeq > 0, pepper.clusterKey, pepper.clusterKID)
	if err != nil {
		return provenLogin{}, err
	}
	storedKey, serverKey, err := unmaskedKeys(mask, copied.Credentials)
	defer func() {
		clear(storedKey[:])
		clear(serverKey[:])
	}()
	if err != nil {
		return provenLogin{}, fmt.Errorf("unmasking the credential of user %q: %w", copied.Username, err)
	}
	if !authscram.Verify(storedKey, authMessage, proof[:]) {
		return provenLogin{}, errCredentialsRefused
	}
	return provenLogin{record: copied, serverSignature: authscram.ServerSignature(serverKey, authMessage)}, nil
}

// storedSalt is a record's salt, or nil when it does not decode (such a record never logs in).
func storedSalt(material CredentialMaterial) []byte {
	salt, err := base64.StdEncoding.DecodeString(material.Salt)
	if err != nil {
		return nil
	}
	return salt
}

// imitateProofCheck does a proof check's HMAC work over a zero key and discards it: the two unmask
// HMACs, the ClientSignature HMAC and the SHA-256, so a refusal for a name with no usable account
// costs what a wrong proof for an enabled one does.
func imitateProofCheck(authMessage []byte, proof [authscram.KeyLen]byte) {
	var zeroKey [authscram.KeyLen]byte
	var zeroNonce [authscram.MaskNonceLen]byte
	for _, label := range []string{authscram.LabelStoredKey, authscram.LabelServerKey} {
		// A non-empty key and a known label: Mask cannot fail here.
		_, _ = authscram.Mask(zeroKey[:], label, zeroNonce, authMessage)
	}
	authscram.Verify(zeroKey, authMessage, proof[:])
}

// handleClientFirst answers an OpAuth that carries client-first (§4.3). Every refusal is marked
// unchecked: client-first checks no credential, so it never counts in the per-IP ledger (owner
// ruling Q5), and a locked-out address was refused before it reached here.
func (s *Server) handleClientFirst(ctx context.Context, frame *transport.Frame, req AuthRequest, authMgr *AuthManager, sess *transport.Session) *transport.Frame {
	refuse := func(reason transport.AuthFailReason, logged, message string) *transport.Frame {
		s.logger.Warn("login exchange refused at client-first", "addr", remoteAddr(sess), "reason", reason, "why", logged)
		s.audit.Log(AuditEntry{Event: EventAuthFailure, Result: logged, AuthMethod: "scram"})
		return uncheckedAuthFail(frame, reason, message)
	}
	if sess == nil {
		return refuse(transport.AuthFailInternal, "no session", "the login exchange needs a connection; this request came without one")
	}
	if sess.Peer {
		return refuse(transport.AuthFailCredentials, "user login on internode port",
			"user accounts are not accepted on the internode listener; connect to the driver port (HOARDDB_TCP_LISTEN, 7433 by default)")
	}
	if req.Password != "" {
		return refuse(transport.AuthFailExchange, "password sent", exchangeRefusal("the AUTH frame carries a password"))
	}
	if req.Mechanism != authscram.Mechanism {
		return refuse(transport.AuthFailExchange, "unknown mechanism",
			exchangeRefusal(fmt.Sprintf("the mechanism is %q and this server takes only %q", boundedIdentifier(req.Mechanism), authscram.Mechanism)))
	}
	clientFirst, err := authscram.ParseClientFirst([]byte(req.Message))
	if err != nil {
		return refuse(transport.AuthFailExchange, "client-first grammar", exchangeRefusal(err.Error()))
	}
	// NodeUser is the name a node presents, never an account's, but a users file written
	// before the name was reserved can still hold one (BUG-1053). LoadUsers promises such
	// an account cannot log in, so refuse its name here, before any exchange state is
	// created, with the refusal an unknown name gets at its proof.
	if clientFirst.Username == NodeUser {
		return refuse(transport.AuthFailCredentials, "node identity name", credentialsRefusalMessage)
	}
	pepper, err := authMgr.loginPepper()
	if err != nil {
		return refuse(transport.AuthFailInternal, "no password key", err.Error())
	}
	serverNonce, err := authscram.NewNonce()
	if err != nil {
		return refuse(transport.AuthFailInternal, "server nonce", "the server could not draw a login nonce; retry, and if it persists check the host's random source")
	}
	if !sess.BeginExchange() {
		if identity, ok := sess.Identity(); ok {
			return refuse(transport.AuthFailAlreadyAuthed, "already logged in", fmt.Sprintf(
				"this connection is already logged in as %s; reuse it, or open a new connection to log in as someone else", boundedIdentifier(identity.Username)))
		}
		return refuse(transport.AuthFailAlreadyAuthed, "exchange already used",
			"this connection already used its one login exchange; open a new connection to try again")
	}
	// The table must hold every user change the cluster acknowledged before this node challenges
	// from it (§17 item 1); a node cut off from the majority hands out no salt.
	if err := s.awaitUsersCurrent(ctx); err != nil {
		s.logger.Warn("login refused: this node could not confirm its user table is current", "addr", remoteAddr(sess), "error", err)
		return refuse(transport.AuthFailInternal, "user table not current", usersCurrentRefusal(err))
	}
	challenge, err := authMgr.challengeFor(clientFirst.Username, pepper)
	if err != nil {
		return refuse(transport.AuthFailInternal, "challenge", err.Error())
	}
	combinedNonce := clientFirst.Nonce + serverNonce
	serverFirst := authscram.EncodeServerFirst(combinedNonce, challenge.salt, scramParams(challenge.params))
	prefix := make([]byte, 0, len(clientFirst.Bare)+1+len(serverFirst))
	prefix = append(append(append(prefix, clientFirst.Bare...), ','), serverFirst...)
	sess.SetExchange(transport.LoginExchange{Username: clientFirst.Username, Prefix: prefix, Nonce: combinedNonce,
		Salt: challenge.salt, Known: challenge.known})
	payload, err := bson.Marshal(AuthChallenge{Message: serverFirst})
	if err != nil {
		return refuse(transport.AuthFailInternal, "encode challenge", fmt.Sprintf("could not encode the AUTH_CHALLENGE response: %v", err))
	}
	return transport.NewFrameWithID(transport.OpAuthChallenge, frame.RequestID, payload)
}

// handleAuthProof answers an OpAuthProof carrying client-final (§4.4). The pending exchange is
// taken first, so a refusal of any kind consumes the challenge; every refusal counts in the
// per-IP ledger (§4.6).
func handleAuthProof(ctx context.Context, frame *transport.Frame, s *Server) (*transport.Frame, error) {
	sess, _ := transport.SessionFromContext(ctx)
	refuse := func(reason transport.AuthFailReason, user, logged, message string) (*transport.Frame, error) {
		s.logger.Warn("login exchange refused at client-final", "addr", remoteAddr(sess), "username", boundedIdentifier(user), "reason", reason, "why", logged)
		s.audit.Log(AuditEntry{Event: EventAuthFailure, User: boundedIdentifier(user), Result: logged, AuthMethod: "scram"})
		return authFailFrame(frame, reason, message), nil
	}
	if sess == nil {
		return refuse(transport.AuthFailInternal, "", "no session", "the login exchange needs a connection; this request came without one")
	}
	exchange, ok := sess.TakeExchange()
	if !ok {
		return refuse(transport.AuthFailExchange, "", "no challenge", exchangeRefusal("no challenge is waiting on this connection"))
	}
	var proofMessage AuthProof
	if err := bson.Unmarshal(frame.Payload, &proofMessage); err != nil {
		return refuse(transport.AuthFailExchange, exchange.Username, "undecodable proof", exchangeRefusal("the AUTH_PROOF payload is not a document with a message"))
	}
	clientFinal, err := authscram.ParseClientFinal([]byte(proofMessage.Message))
	if err != nil {
		return refuse(transport.AuthFailExchange, exchange.Username, "client-final grammar", exchangeRefusal(err.Error()))
	}
	if clientFinal.Nonce != exchange.Nonce {
		return refuse(transport.AuthFailExchange, exchange.Username, "foreign nonce", exchangeRefusal("the client-final nonce is not the one this server sent"))
	}
	pepper, err := s.auth.loginPepper()
	if err != nil {
		return refuse(transport.AuthFailInternal, exchange.Username, "no password key", err.Error())
	}
	finalWithoutProof := authscram.ClientFinalWithoutProof(exchange.Nonce)
	authMessage := make([]byte, 0, len(exchange.Prefix)+1+len(finalWithoutProof))
	authMessage = append(append(append(authMessage, exchange.Prefix...), ','), finalWithoutProof...)
	proven, err := s.auth.checkProof(exchange, pepper, authMessage, clientFinal.Proof)
	switch {
	case errors.Is(err, errCredentialsRefused):
		return refuse(transport.AuthFailCredentials, exchange.Username, "bad proof", credentialsRefusalMessage)
	case err != nil:
		return refuse(transport.AuthFailInternal, exchange.Username, "proof check", err.Error())
	}
	sess.SetIdentity(loginIdentity(proven.record))
	s.audit.Log(AuditEntry{Event: EventAuthLogin, User: proven.record.Username, Result: "ok", AuthMethod: "scram"})
	return authOKFrame(frame, s.auth, authscram.EncodeServerFinal(proven.serverSignature)), nil
}

// loginIdentity is the session identity a login as record gives: its roles and databases, the
// scoped grant set frozen for the connection, the standing taken with the credential checked and
// the account's incarnation.
func loginIdentity(record *UserRecord) transport.Identity {
	roles, databases := record.RoleNames(), record.DatabaseNames()
	return transport.Identity{
		Username:    record.Username,
		Roles:       roles,
		Databases:   databases,
		Grants:      sessionGrants(record, roles, databases),
		Standing:    record.standing,
		Incarnation: record.createdSeq,
	}
}

// authOKFrame is the OpAuthOK answering frame, carrying serverFinal ("" for the node identity).
func authOKFrame(frame *transport.Frame, authMgr *AuthManager, serverFinal string) *transport.Frame {
	payload, err := bson.Marshal(AuthResponse{
		Success:         true,
		ProtocolVersion: uint32(transport.ProtocolMajor),
		ServerVersion:   Version,
		Capabilities:    serverCapabilities(),
		// The client that derives a new credential applies the minimum,
		// because this server never sees the plaintext (BUG-0493).
		PasswordMinLength: authMgr.passwordMinLength,
		ServerFinal:       serverFinal,
	})
	if err != nil {
		return authFailFrame(frame, transport.AuthFailInternal, fmt.Sprintf("could not encode the AUTH_OK response: %v", err))
	}
	return transport.NewFrameWithID(transport.OpAuthOK, frame.RequestID, payload)
}

// featureBucketRF is advertised by a build that honours a per-bucket
// replication factor: it reads CreateBucketRequest.ReplicationFactor, stores it,
// and places the bucket at it.
const featureBucketRF = "bucket_rf"

// featureBatch is advertised by a build that runs a BATCH request: to drivers
// at AUTH, and to members on gossip, where it says the member runs a
// REPL_PUSH with Batch set as one sub-batch of independent entries
// (batch-request spec §5.2 step 7). A coordinator sends an owner that does not
// advertise it one forward per item instead.
const featureBatch = "batch"

// serverCapabilities is what this server tells a driver at AUTH. Its entries
// name read-path and durability features a driver may rely on. `bucket_rf`
// says it honours CreateBucketRequest.ReplicationFactor, so a driver that
// intends to set one learns by name rather than sending a field an older
// server drops in silence.
// `query_pipelining` promises (query-pipelining spec §3.7, W-1) that queries in
// flight on one connection run independently, that each request gets one
// answer while the connection lives, that an oversized result leaves the
// connection up, that a query is abandoned when its client goes away, and
// that a connection with a request in flight is not closed for idleness.
func serverCapabilities() []string {
	return []string{"pipelining", "get_fast", "write_concern", "consistent_get", featureBucketRF, "query_pipelining", featureBatch}
}
