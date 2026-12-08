package ringclient

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/authscram"
	"github.com/hoarddb/hoarddb-server/transport"
)

// The client half of the login exchange, scram-argon2id. A Login
// derives the account's keys once, at the first challenge, and wipes the password; every later
// connection, to any node, proves itself with the kept keys. A connection is usable only after
// the node's server-final proves it holds the account's credential.

// ErrPasswordChanged is matched (errors.Is) by the error that ends a Login whose keys no longer
// fit the account: the same foreign salt seen again after the grace, or from a second node.
var ErrPasswordChanged = errors.New("the password changed")

// ErrServerProofFailed is matched by the error that ends a Login when a node's AUTH_OK does not
// prove the node holds the account's credential.
var ErrServerProofFailed = errors.New("the server could not prove it holds the credential")

// ErrLoginEnded is matched by every error that ended a Login. Every later Dial with that Login
// returns the same error at once, without a connection.
var ErrLoginEnded = errors.New("the login ended")

// lagGrace is how long a node may challenge with another salt than the one the Login derived at
// before the Login concludes the password changed: a follower applying a
// committed USER_ALTER or USER_CREATE a moment late fails one dial, not the session.
const lagGrace = 5 * time.Second

// deriveLoginKeys is the one derivation of a Login. Tests count it.
var deriveLoginKeys = authscram.Derive

// Login is one account's credential, made once per process with [NewLogin] and shared by every
// [Dial] that logs in as that account (Options.Login). It derives the account's keys at the first
// challenge and then drops the password, so a pool of any size, to any number of nodes, runs
// Argon2id once. It cannot wipe the string NewLogin was given, only its own copy.
//
// A Login ends, and every later Dial with it fails at once with the same error, when a node
// refuses its credentials (a wrong password, or an account dropped and created again), refuses the
// exchange, speaks another protocol, fails to prove it holds the credential (ErrServerProofFailed),
// or when the password changed (ErrPasswordChanged). Make a new Login to log in again.
type Login struct {
	user string
	// now is the clock of the lag grace.
	now func() time.Time
	// slot is the one derivation: a dial takes it to derive, the others wait on it.
	slot chan struct{}

	mu       sync.Mutex
	password []byte
	keys     *loginKeys
	sighting *foreignSighting
	ended    error
}

// loginKeys is what the derivation leaves: the challenge it was made at and the client's keys.
type loginKeys struct {
	salt   []byte
	params authscram.Params
	keys   authscram.Keys
}

// fits reports whether a challenge names the salt and work factor the keys were derived at.
func (k *loginKeys) fits(challenge authscram.ServerFirst) bool {
	return bytes.Equal(k.salt, challenge.Salt) && k.params == challenge.Params
}

// foreignSighting is the first time a node challenged the Login with a salt it did not derive at.
type foreignSighting struct {
	salt   []byte
	params authscram.Params
	addr   string
	at     time.Time
}

// loginEnd is the error a Login ended with.
type loginEnd struct {
	cause error
	text  string
}

func (e *loginEnd) Error() string { return e.text }

func (e *loginEnd) Is(target error) bool {
	return target == ErrLoginEnded || (e.cause != nil && target == e.cause)
}

// NewLogin is the credential of user with password. Share it between every Dial of the process
// that logs in as user.
func NewLogin(user, password string) *Login {
	return &Login{user: user, password: []byte(password), now: time.Now, slot: make(chan struct{}, 1)}
}

// User is the account name the login is for.
func (l *Login) User() string { return l.user }

// endedError is why the Login ended, or nil while it can still log in.
func (l *Login) endedError() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.ended
}

// end ends the Login with reason unless it already ended, and returns the reason it ended with.
func (l *Login) end(reason *loginEnd) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.endLocked(reason)
}

func (l *Login) endLocked(reason *loginEnd) error {
	if l.ended == nil {
		l.ended = reason
	}
	return l.ended
}

// RoundTrip sends one login frame on a connection that is not yet logged in and returns the
// frame that answers it. Login.Exchange calls it twice.
type RoundTrip func(op transport.Opcode, payload []byte) (*transport.Frame, error)

// LoginResult is what a node reported at a login, read only after its server-final checked.
type LoginResult struct {
	// PasswordMinLength is the server's HOARDDB_PASSWORD_MIN_LENGTH; 0 when it reports none.
	PasswordMinLength int
}

// clientFirstRequest is the OpAuth body of the exchange: no password, no token.
type clientFirstRequest struct {
	Mechanism       string   `bson:"mechanism"`
	Message         string   `bson:"message"`
	ProtocolVersion uint32   `bson:"protocol_version"`
	Capabilities    []string `bson:"capabilities"`
	Client          string   `bson:"client"`
}

// exchangeMessage is the body of OpAuthChallenge and OpAuthProof.
type exchangeMessage struct {
	Message string `bson:"message"`
}

// loginReply is the part of the AUTH_OK body this package reads.
type loginReply struct {
	// PasswordMinLength is the server's HOARDDB_PASSWORD_MIN_LENGTH; zero when it reports none.
	PasswordMinLength int32 `bson:"password_min_length"`
	// ServerFinal is "v=" and the ServerSignature.
	ServerFinal string `bson:"server_final"`
}

// Exchange logs a fresh connection to the node at addr in as the Login's account, through
// roundTrip, and returns what the node reported once its server-final checked. It is what Dial
// runs; a client that owns its own connection calls it before it sends anything else.
func (l *Login) Exchange(ctx context.Context, addr string, roundTrip RoundTrip) (LoginResult, error) {
	if err := l.endedError(); err != nil {
		return LoginResult{}, err
	}
	clientNonce, err := authscram.NewNonce()
	if err != nil {
		return LoginResult{}, fmt.Errorf("ringclient: drawing the login nonce: %w", err)
	}
	clientFirst, err := authscram.EncodeClientFirst(l.user, clientNonce)
	if err != nil {
		return LoginResult{}, fmt.Errorf("ringclient: the user name %q cannot log in: %w", l.user, err)
	}
	body, err := bson.Marshal(clientFirstRequest{Mechanism: authscram.Mechanism, Message: clientFirst,
		ProtocolVersion: uint32(transport.ProtocolMajor), Capabilities: []string{}, Client: clientName})
	if err != nil {
		return LoginResult{}, fmt.Errorf("ringclient: encoding the login: %w", err)
	}
	reply, err := roundTrip(transport.OpAuth, body)
	if err != nil {
		return LoginResult{}, fmt.Errorf("ringclient: the login exchange with %s: %w", addr, err)
	}
	if reply.Opcode != transport.OpAuthChallenge {
		return LoginResult{}, l.refused(addr, reply)
	}
	var challengeBody exchangeMessage
	if err := bson.Unmarshal(reply.Payload, &challengeBody); err != nil {
		return LoginResult{}, fmt.Errorf("ringclient: decoding the login challenge from %s: %w. Check that the server is a hoarddb server of this version", addr, err)
	}
	challenge, err := authscram.ParseServerFirst([]byte(challengeBody.Message), clientNonce)
	if err != nil {
		return LoginResult{}, fmt.Errorf("ringclient: %s sent a login challenge this client refuses, so nothing was derived or sent: %w", addr, err)
	}
	keys, err := l.keysFor(ctx, addr, challenge)
	if err != nil {
		return LoginResult{}, err
	}
	authMessage := authscram.AuthMessage([]byte(strings.TrimPrefix(clientFirst, "n,,")), []byte(challengeBody.Message), challenge.Nonce)
	proof := authscram.Proof(keys.keys.ClientKey, keys.keys.StoredKey, authMessage)
	body, err = bson.Marshal(exchangeMessage{Message: authscram.EncodeClientFinal(challenge.Nonce, proof)})
	if err != nil {
		return LoginResult{}, fmt.Errorf("ringclient: encoding the login proof: %w", err)
	}
	reply, err = roundTrip(transport.OpAuthProof, body)
	if err != nil {
		return LoginResult{}, fmt.Errorf("ringclient: the login exchange with %s: %w", addr, err)
	}
	if reply.Opcode != transport.OpAuthOK {
		return LoginResult{}, l.refused(addr, reply)
	}
	accepted, err := verifiedAuthOK(keys.keys.ServerKey, authMessage, reply.Payload)
	if err != nil {
		return LoginResult{}, l.end(&loginEnd{cause: ErrServerProofFailed, text: fmt.Sprintf(
			"ringclient: the server at %s could not prove it holds the credential of user %q; it is not the hoarddb node it claims to be, or its user store is damaged (%v). Nothing was sent after the login",
			addr, l.user, err)})
	}
	l.clearSighting()
	return LoginResult{PasswordMinLength: int(accepted.PasswordMinLength)}, nil
}

// clearSighting forgets a foreign-salt sighting once a node proved the kept keys current (spec §17
// item 2): without it, two lagging nodes seen more than lagGrace apart while they serve the same
// old salt would end a login whose password never changed.
func (l *Login) clearSighting() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.sighting = nil
}

// verifiedAuthOK reads an AUTH_OK body and checks its server-final against serverKey before it
// returns anything of it (M26): an unverified reply is never adopted.
func verifiedAuthOK(serverKey [authscram.KeyLen]byte, authMessage, payload []byte) (loginReply, error) {
	var accepted loginReply
	if err := bson.Unmarshal(payload, &accepted); err != nil {
		return loginReply{}, fmt.Errorf("its login reply does not decode: %w", err)
	}
	if accepted.ServerFinal == "" {
		return loginReply{}, errors.New("its AUTH_OK carries no server_final")
	}
	signature, err := authscram.ParseServerFinal([]byte(accepted.ServerFinal))
	if err != nil {
		return loginReply{}, fmt.Errorf("its server_final does not parse: %w", err)
	}
	if !authscram.CheckServerSignature(serverKey, authMessage, signature[:]) {
		return loginReply{}, errors.New("its server_final does not check against this login's keys")
	}
	return accepted, nil
}

// keysFor is the Login's keys for challenge: derived now if this is the first challenge, the kept
// ones if the challenge fits them, or a refusal of this dial if it does not.
func (l *Login) keysFor(ctx context.Context, addr string, challenge authscram.ServerFirst) (*loginKeys, error) {
	l.mu.Lock()
	keys := l.keys
	l.mu.Unlock()
	if keys == nil {
		derived, err := l.derive(ctx, challenge)
		if err != nil {
			return nil, err
		}
		keys = derived
	}
	if keys.fits(challenge) {
		return keys, nil
	}
	return nil, l.foreignSalt(addr, challenge)
}

// derive runs the Login's one derivation at challenge, under the slot, and wipes the password. A
// dial that waited for the slot while another derived uses that one's keys.
func (l *Login) derive(ctx context.Context, challenge authscram.ServerFirst) (*loginKeys, error) {
	select {
	case l.slot <- struct{}{}:
	case <-ctx.Done():
		return nil, fmt.Errorf("ringclient: waiting for the login of user %q to derive its keys: %w", l.user, ctx.Err())
	}
	defer func() { <-l.slot }()
	l.mu.Lock()
	if l.keys != nil || l.ended != nil {
		keys, ended := l.keys, l.ended
		l.mu.Unlock()
		if ended != nil {
			return nil, ended
		}
		return keys, nil
	}
	password := l.password
	l.password = nil
	l.mu.Unlock()

	derived, err := deriveLoginKeys(password, challenge.Salt, challenge.Params)
	clear(password)
	if err != nil {
		return nil, l.end(&loginEnd{text: fmt.Sprintf("ringclient: deriving the keys of user %q: %v. Make a new Login to try again", l.user, err)})
	}
	keys := &loginKeys{salt: bytes.Clone(challenge.Salt), params: challenge.Params, keys: derived}
	l.mu.Lock()
	l.keys = keys
	l.mu.Unlock()
	return keys, nil
}

// foreignSalt is the answer to a challenge whose salt or work factor is not the one the keys were
// derived at. The first sighting fails this dial only: a follower may not have applied the account's
// latest change. The same foreign salt again after lagGrace, or from a second node, means the
// password changed, and ends the Login. No derivation runs on either path: the password is gone.
func (l *Login) foreignSalt(addr string, challenge authscram.ServerFirst) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.now()
	seen := l.sighting
	if seen != nil && bytes.Equal(seen.salt, challenge.Salt) && seen.params == challenge.Params &&
		(now.Sub(seen.at) >= lagGrace || seen.addr != addr) {
		return l.endLocked(&loginEnd{cause: ErrPasswordChanged, text: fmt.Sprintf(
			"ringclient: the password for user %q changed; reconnect with the new password (make a new ringclient.Login with it)", l.user)})
	}
	if seen == nil || !bytes.Equal(seen.salt, challenge.Salt) || seen.params != challenge.Params {
		l.sighting = &foreignSighting{salt: bytes.Clone(challenge.Salt), params: challenge.Params, addr: addr, at: now}
	}
	return fmt.Errorf("ringclient: %s challenged the login of user %q with another salt than the one this login derived at; "+
		"the node may not have applied the account's latest change yet, so nothing was sent. Retry in a moment or dial another node", addr, l.user)
}

// refused turns a login frame that is not the expected step into an error. A refusal of the
// credentials, of the exchange or of the protocol ends the Login (§6.1): retrying with the same
// keys cannot succeed. RATE_LIMITED, INTERNAL and ALREADY_AUTHED fail this dial only.
func (l *Login) refused(addr string, reply *transport.Frame) error {
	switch reply.Opcode {
	case transport.OpAuthFail:
		var failure authFailure
		detail := "wrong user or password"
		if len(reply.Payload) > 0 && bson.Unmarshal(reply.Payload, &failure) == nil && failure.Message != "" {
			detail = failure.Message
		}
		text := fmt.Sprintf("ringclient: %s rejected the login of user %q: %s. Check the user name and the password in Options.Login", addr, l.user, detail)
		switch transport.AuthFailReason(failure.Reason) {
		case transport.AuthFailCredentials, transport.AuthFailExchange, transport.AuthFailProtocolMismatch:
			return l.end(&loginEnd{text: text + "; make a new Login to try again"})
		}
		return errors.New(text)
	case transport.OpError:
		return fmt.Errorf("ringclient: %s refused the login of user %q: %w", addr, l.user, refusalError(reply.Payload))
	}
	return fmt.Errorf("ringclient: %s answered the login with opcode %s", addr, reply.Opcode)
}
