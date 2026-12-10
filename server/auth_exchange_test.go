package server

import (
	"bytes"
	"encoding/base64"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/authscram"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
	"github.com/hoarddb/hoarddb-server/config"
	"github.com/hoarddb/hoarddb-server/transport"
)

// The login exchange on the driver port, server side: an
// OpAuth carrying client-first is answered with OpAuthChallenge (server-first), an OpAuthProof
// carrying client-final with OpAuthOK and server-final, or OpAuthFail. The opcodes and the
// EXCHANGE reason are written as their wire bytes here, so the tests pin the wire and not only the
// names.

const (
	wireOpAuthChallenge = transport.Opcode(0x05)
	wireOpAuthProof     = transport.Opcode(0x06)
	wireReasonExchange  = 9
)

// exchangeFirst is OpAuth's payload in the exchange.
type exchangeFirst struct {
	Mechanism       string   `bson:"mechanism"`
	Message         string   `bson:"message"`
	ProtocolVersion uint32   `bson:"protocol_version"`
	Capabilities    []string `bson:"capabilities"`
	Client          string   `bson:"client"`
}

// exchangeMessage is OpAuthChallenge's and OpAuthProof's payload.
type exchangeMessage struct {
	Message string `bson:"message"`
}

// exchangeOK is the part of OpAuthOK the exchange adds.
type exchangeOK struct {
	Success     bool   `bson:"success"`
	ServerFinal string `bson:"server_final"`
}

// scramAttempt is one client side of an exchange on one connection.
type scramAttempt struct {
	username    string
	clientNonce string
	bare        string
	reply       *transport.Frame
	serverFirst string
	challenge   authscram.ServerFirst
}

// authMessage is the attempt's AuthMessage, built from the bytes sent and received.
func (a scramAttempt) authMessage() []byte {
	return authscram.AuthMessage([]byte(a.bare), []byte(a.serverFirst), a.challenge.Nonce)
}

// keysFor derives password's keys at the challenge's salt and work factor.
func (a scramAttempt) keysFor(t *testing.T, password string) authscram.Keys {
	t.Helper()
	keys, err := authscram.Derive([]byte(password), a.challenge.Salt, a.challenge.Params)
	if err != nil {
		t.Fatalf("deriving %s's keys at the challenge: %v", a.username, err)
	}
	return keys
}

// clientFinal is the client-final message proving keys over this attempt.
func (a scramAttempt) clientFinal(keys authscram.Keys) string {
	return authscram.EncodeClientFinal(a.challenge.Nonce, authscram.Proof(keys.ClientKey, keys.StoredKey, a.authMessage()))
}

// sendFirst sends client-first for username with clientNonce and returns the attempt; when the
// server answered with a challenge, the attempt holds it, parsed as a client checks it.
func (c *tcpServerClient) sendFirst(username, clientNonce string) scramAttempt {
	c.t.Helper()
	message, err := authscram.EncodeClientFirst(username, clientNonce)
	if err != nil {
		c.t.Fatalf("encoding client-first for %q: %v", username, err)
	}
	return c.sendFirstMessage(username, clientNonce, message)
}

// sendFirstMessage sends message as client-first.
func (c *tcpServerClient) sendFirstMessage(username, clientNonce, message string) scramAttempt {
	c.t.Helper()
	attempt := scramAttempt{username: username, clientNonce: clientNonce, bare: strings.TrimPrefix(message, "n,,")}
	attempt.reply = c.call(transport.OpAuth, exchangeFirst{Mechanism: authscram.Mechanism, Message: message, ProtocolVersion: 1,
		Capabilities: []string{}, Client: "gap50-s2a-test"}, nil)
	if attempt.reply.Opcode != wireOpAuthChallenge {
		return attempt
	}
	var challenge exchangeMessage
	if err := bson.Unmarshal(attempt.reply.Payload, &challenge); err != nil {
		c.t.Fatalf("decoding the challenge: %v", err)
	}
	attempt.serverFirst = challenge.Message
	parsed, err := authscram.ParseServerFirst([]byte(challenge.Message), clientNonce)
	if err != nil {
		c.t.Fatalf("the server-first %q fails the client's check: %v", challenge.Message, err)
	}
	attempt.challenge = parsed
	return attempt
}

// mustChallenge is sendFirst that fails the test unless the server answered with a challenge.
func (c *tcpServerClient) mustChallenge(username string) scramAttempt {
	c.t.Helper()
	attempt := c.sendFirst(username, newTestNonce(c.t))
	if attempt.reply.Opcode != wireOpAuthChallenge {
		c.t.Fatalf("client-first for %q answered %s (%s), want AUTH_CHALLENGE (0x05)", username, attempt.reply.Opcode, authFailText(c.t, attempt.reply))
	}
	return attempt
}

// sendFinal sends message as client-final and returns the reply.
func (c *tcpServerClient) sendFinal(message string) *transport.Frame {
	c.t.Helper()
	return c.call(wireOpAuthProof, exchangeMessage{Message: message}, nil)
}

// exchangeLogin runs the whole exchange for username and password, fails the test unless it logs
// in, and checks server-final against the keys the client derived.
func (c *tcpServerClient) exchangeLogin(username, password string) (scramAttempt, authscram.Keys) {
	c.t.Helper()
	attempt := c.mustChallenge(username)
	keys := attempt.keysFor(c.t, password)
	reply := c.sendFinal(attempt.clientFinal(keys))
	if reply.Opcode != transport.OpAuthOK {
		c.t.Fatalf("the proof for %q answered %s (%s), want AUTH_OK", username, reply.Opcode, authFailText(c.t, reply))
	}
	var ok exchangeOK
	if err := bson.Unmarshal(reply.Payload, &ok); err != nil {
		c.t.Fatalf("decoding AUTH_OK: %v", err)
	}
	signature, err := authscram.ParseServerFinal([]byte(ok.ServerFinal))
	if err != nil {
		c.t.Fatalf("AUTH_OK's server_final %q: %v", ok.ServerFinal, err)
	}
	if !authscram.CheckServerSignature(keys.ServerKey, attempt.authMessage(), signature[:]) {
		c.t.Fatal("AUTH_OK's server_final does not check against the ServerKey the client derived")
	}
	return attempt, keys
}

func newTestNonce(t *testing.T) string {
	t.Helper()
	nonce, err := authscram.NewNonce()
	if err != nil {
		t.Fatal(err)
	}
	return nonce
}

// authFailOf decodes an AUTH_FAIL, failing the test for any other reply.
func authFailOf(t *testing.T, reply *transport.Frame) AuthFailResponse {
	t.Helper()
	if reply.Opcode != transport.OpAuthFail {
		t.Fatalf("reply is %s, want AUTH_FAIL", reply.Opcode)
	}
	var fail AuthFailResponse
	if err := bson.Unmarshal(reply.Payload, &fail); err != nil {
		t.Fatalf("decoding AUTH_FAIL: %v", err)
	}
	return fail
}

// authFailText describes a reply for a failure message.
func authFailText(t *testing.T, reply *transport.Frame) string {
	t.Helper()
	if reply.Opcode != transport.OpAuthFail {
		return "not a refusal"
	}
	var fail AuthFailResponse
	_ = bson.Unmarshal(reply.Payload, &fail)
	return "reason " + transport.AuthFailReason(fail.Reason).String() + ": " + fail.Message
}

// requireRefusal fails the test unless reply is AUTH_FAIL with reason and a message holding every
// one of the parts.
func requireRefusal(t *testing.T, what string, reply *transport.Frame, reason uint8, parts ...string) {
	t.Helper()
	if reply.Opcode != transport.OpAuthFail {
		t.Fatalf("%s: reply is %s, want AUTH_FAIL reason %d", what, reply.Opcode, reason)
	}
	fail := authFailOf(t, reply)
	if fail.Reason != reason {
		t.Fatalf("%s: reason %d (%q), want %d", what, fail.Reason, fail.Message, reason)
	}
	for _, part := range parts {
		if !strings.Contains(fail.Message, part) {
			t.Fatalf("%s: message %q does not say %q", what, fail.Message, part)
		}
	}
}

// requireLoggedIn fails the test unless c can run a request only a logged-in connection may.
func requireLoggedIn(t *testing.T, c *tcpServerClient) {
	t.Helper()
	reply := c.call(transport.OpHealthCheck, struct{}{}, nil)
	if reply.Opcode == transport.OpError {
		t.Fatal("a logged-in connection was refused a health check")
	}
}

// requireNotLoggedIn fails the test unless the server refuses c a request as not authenticated.
func requireNotLoggedIn(t *testing.T, c *tcpServerClient) {
	t.Helper()
	payload, err := bson.Marshal(struct{}{})
	if err != nil {
		t.Fatal(err)
	}
	_ = c.conn.SetDeadline(time.Now().Add(30 * time.Second))
	if _, err := c.conn.Write(transport.NewFrame(transport.OpHealthCheck, payload).Encode()); err != nil {
		t.Fatalf("write: %v", err)
	}
	reply, err := transport.DecodeFrame(c.br)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	var refusal ErrorResponse
	if reply.Opcode != transport.OpError || bson.Unmarshal(reply.Payload, &refusal) != nil || refusal.Code != int(transport.ErrNotAuthenticated) {
		t.Fatalf("a connection that did not log in was answered %s, want NOT_AUTHENTICATED", reply.Opcode)
	}
}

const credentialsRefusal = "invalid username or password"

// createTestUser creates name with password through the ring, as a client does: a cluster member's
// users live in the replicated table, and the plain auth-manager path refuses them.
func createTestUser(t *testing.T, qs *Service, name, password string) {
	t.Helper()
	root := ringRootLogin(t, qs)
	u1Do(t, root, u1Create(t, name, password, u1DropSeq(t, root), wire.RingUserGrant{Role: roleReader, DB: "*"}))
	awaitRingUser(t, qs, name, func(UserInfo) bool { return true })
}

// ringRootLogin logs in as the fixture's administrator on its driver port.
func ringRootLogin(t *testing.T, qs *Service) *tcpServerClient {
	t.Helper()
	c := dialTCPServer(t, qs.tcpListener.Addr().String())
	c.login()
	return c
}

// awaitRingUser waits until the committed change to name has been installed into this node's user
// table, which the login exchange reads: the follower installs the cluster's state asynchronously.
func awaitRingUser(t *testing.T, qs *Service, name string, done func(UserInfo) bool) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for {
		if info, ok := qs.core.auth.UserInfo(name); ok && done(info) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("the ring change to %q was not installed into this node's user table within 30 s", name)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// awaitRingDropped waits until name is gone from this node's user table.
func awaitRingDropped(t *testing.T, qs *Service, name string) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for {
		if _, ok := qs.core.auth.UserInfo(name); !ok {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("the ring drop of %q was not installed into this node's user table within 30 s", name)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// TestExchangeLogsIn (§4.3, §4.4): client-first, server-first, client-final, then AUTH_OK with a
// server-final the client checks on a one-member cluster (the only layout); the challenge
// carries the account's own salt and work factor, and AUTH_OK carries no token.
func TestExchangeLogsIn(t *testing.T) {
	qs, addr := newTCPEnabledServer(t, nil)
	c := dialTCPServer(t, addr)
	attempt, _ := c.exchangeLogin("admin", testRootPassword)
	requireLoggedIn(t, c)

	record, err := qs.core.auth.recordFor("admin")
	if err != nil {
		t.Fatal(err)
	}
	material := record.Credentials
	if got := base64.StdEncoding.EncodeToString(attempt.challenge.Salt); got != material.Salt {
		t.Fatalf("the challenge's salt %s is not the account's %s", got, material.Salt)
	}
	if attempt.challenge.Params != scramParams(material.Params) {
		t.Fatalf("the challenge's work factor %+v is not the account's %+v", attempt.challenge.Params, material.Params)
	}
	if !strings.HasPrefix(attempt.challenge.Nonce, attempt.clientNonce) {
		t.Fatal("the combined nonce does not extend the client's")
	}

	_, addr = newTCPEnabledServer(t, nil)
	c = dialTCPServer(t, addr)
	attempt = c.mustChallenge("admin")
	reply := c.sendFinal(attempt.clientFinal(attempt.keysFor(t, testRootPassword)))
	for _, field := range []string{"token", "token_expires_at", "token_deadline"} {
		if _, err := bson.Raw(reply.Payload).LookupErr(field); err == nil {
			t.Fatalf("AUTH_OK carries %q; tokens are gone", field)
		}
	}
}

// TestWrongPasswordProofRefused (M2): a proof from the wrong password is refused with the
// CREDENTIALS text and the connection stays logged out.
func TestWrongPasswordProofRefused(t *testing.T) {
	_, addr := newTCPEnabledServer(t, nil)
	c := dialTCPServer(t, addr)
	attempt := c.mustChallenge("admin")
	reply := c.sendFinal(attempt.clientFinal(attempt.keysFor(t, "not-the-password")))
	requireRefusal(t, "a wrong password's proof", reply, uint8(transport.AuthFailCredentials), credentialsRefusal, "alter user <name> password")
	requireNotLoggedIn(t, c)

	// A proof of the right length but not from any password, and a zero proof.
	for _, proof := range [][authscram.KeyLen]byte{{}, {1, 2, 3}} {
		c := dialTCPServer(t, addr)
		attempt := c.mustChallenge("admin")
		reply := c.sendFinal(authscram.EncodeClientFinal(attempt.challenge.Nonce, proof))
		requireRefusal(t, "an arbitrary proof", reply, uint8(transport.AuthFailCredentials), credentialsRefusal)
	}
}

// TestServerNonceFreshPerConnection (M4): two connections sending the same client nonce get
// different server nonces, each 24 random bytes as 32 characters of base64.
func TestServerNonceFreshPerConnection(t *testing.T) {
	_, addr := newTCPEnabledServer(t, nil)
	clientNonce := newTestNonce(t)
	seen := map[string]bool{}
	for range 3 {
		c := dialTCPServer(t, addr)
		attempt := c.sendFirst("admin", clientNonce)
		if attempt.reply.Opcode != wireOpAuthChallenge {
			t.Fatalf("client-first answered %s (%s), want AUTH_CHALLENGE", attempt.reply.Opcode, authFailText(t, attempt.reply))
		}
		serverNonce := strings.TrimPrefix(attempt.challenge.Nonce, clientNonce)
		raw, err := base64.StdEncoding.Strict().DecodeString(serverNonce)
		if err != nil || len(raw) != 24 || len(serverNonce) != 32 {
			t.Fatalf("the server nonce %q is not 24 bytes of standard base64", serverNonce)
		}
		if seen[serverNonce] {
			t.Fatalf("the server nonce %q was sent on two connections", serverNonce)
		}
		seen[serverNonce] = true
	}
}

// TestReplayedClientFinalRefusedOnNewConnection: a client-final that logged in once logs in
// nowhere else, sent as captured or with the new connection's nonce put in.
func TestReplayedClientFinalRefusedOnNewConnection(t *testing.T) {
	_, addr := newTCPEnabledServer(t, nil)
	first := dialTCPServer(t, addr)
	attempt := first.mustChallenge("admin")
	captured := attempt.clientFinal(attempt.keysFor(t, testRootPassword))
	if reply := first.sendFinal(captured); reply.Opcode != transport.OpAuthOK {
		t.Fatalf("the original login answered %s", reply.Opcode)
	}

	second := dialTCPServer(t, addr)
	again := second.sendFirst("admin", attempt.clientNonce)
	if again.reply.Opcode != wireOpAuthChallenge {
		t.Fatalf("client-first answered %s", again.reply.Opcode)
	}
	reply := second.sendFinal(captured)
	if reply.Opcode == transport.OpAuthOK {
		t.Fatal("a captured client-final logged in on a new connection")
	}
	requireNotLoggedIn(t, second)

	third := dialTCPServer(t, addr)
	retargeted := third.sendFirst("admin", attempt.clientNonce)
	proof := strings.SplitN(captured, ",p=", 2)[1]
	reply = third.sendFinal(authscram.ClientFinalWithoutProof(retargeted.challenge.Nonce) + ",p=" + proof)
	requireRefusal(t, "a captured proof under the new nonce", reply, uint8(transport.AuthFailCredentials), credentialsRefusal)
}

// TestClientFinalWithForeignNonceRefused (M8): a client-final whose r= is not the nonce this
// connection was sent is refused as EXCHANGE, even when its proof is valid for the challenge.
func TestClientFinalWithForeignNonceRefused(t *testing.T) {
	_, addr := newTCPEnabledServer(t, nil)
	c := dialTCPServer(t, addr)
	attempt := c.mustChallenge("admin")
	keys := attempt.keysFor(t, testRootPassword)
	validProof := authscram.Proof(keys.ClientKey, keys.StoredKey, attempt.authMessage())
	foreign := attempt.clientNonce + strings.Repeat("A", 32)
	reply := c.sendFinal(authscram.EncodeClientFinal(foreign, validProof))
	requireRefusal(t, "a foreign nonce", reply, wireReasonExchange, "the client-final nonce is not the one this server sent")
	requireNotLoggedIn(t, c)
}

// TestSecondProofOnOneChallengeRefused (M10): a challenge is consumed by the first proof, so a
// second proof on it is refused as EXCHANGE however good it is.
func TestSecondProofOnOneChallengeRefused(t *testing.T) {
	_, addr := newTCPEnabledServer(t, nil)
	c := dialTCPServer(t, addr)
	attempt := c.mustChallenge("admin")
	requireRefusal(t, "the first, wrong proof", c.sendFinal(attempt.clientFinal(attempt.keysFor(t, "wrong-password"))),
		uint8(transport.AuthFailCredentials), credentialsRefusal)
	reply := c.sendFinal(attempt.clientFinal(attempt.keysFor(t, testRootPassword)))
	requireRefusal(t, "a second proof", reply, wireReasonExchange, "no challenge is waiting on this connection")
	requireNotLoggedIn(t, c)

	// A proof with no challenge at all.
	fresh := dialTCPServer(t, addr)
	requireRefusal(t, "a proof without a challenge", fresh.sendFinal(attempt.clientFinal(attempt.keysFor(t, testRootPassword))),
		wireReasonExchange, "no challenge is waiting on this connection")
}

// TestSecondExchangeOnAuthenticatedConnectionRefused (M9, BUG-0892): a logged-in connection is
// refused a second client-first, for its own name or another; so is a connection whose one
// exchange was used and failed.
func TestSecondExchangeOnAuthenticatedConnectionRefused(t *testing.T) {
	qs, addr := newTCPEnabledServer(t, nil)
	createTestUser(t, qs, "bob", "bob-password-1")
	c := dialTCPServer(t, addr)
	c.exchangeLogin("admin", testRootPassword)
	for _, name := range []string{"admin", "bob"} {
		attempt := c.sendFirst(name, newTestNonce(t))
		requireRefusal(t, "client-first on a logged-in connection", attempt.reply, uint8(transport.AuthFailAlreadyAuthed),
			"this connection is already logged in as admin")
	}
	requireLoggedIn(t, c)

	used := dialTCPServer(t, addr)
	attempt := used.mustChallenge("bob")
	requireRefusal(t, "the failed proof", used.sendFinal(attempt.clientFinal(attempt.keysFor(t, "wrong"))), uint8(transport.AuthFailCredentials))
	again := used.sendFirst("bob", newTestNonce(t))
	requireRefusal(t, "client-first after a used exchange", again.reply, uint8(transport.AuthFailAlreadyAuthed),
		"this connection already used its one login exchange")
}

// TestDroppedAndRecreatedAccountRefusesOldKeys (BUG-0874): keys derived for an account log in to
// nothing once it is dropped and created again with the same password (a new salt); a challenge
// answered after the password changed is refused too.
func TestDroppedAndRecreatedAccountRefusesOldKeys(t *testing.T) {
	qs, addr := newTCPEnabledServer(t, nil)
	createTestUser(t, qs, "ada", "ada-password-1")
	first, oldKeys := dialTCPServer(t, addr).exchangeLogin("ada", "ada-password-1")

	root := ringRootLogin(t, qs)
	u1Do(t, root, wire.RingAdminRequest{Cmd: wire.AdminDropUser, User: &wire.RingUserRequest{Name: "ada"}})
	awaitRingDropped(t, qs, "ada")
	createTestUser(t, qs, "ada", "ada-password-1")
	c := dialTCPServer(t, addr)
	attempt := c.mustChallenge("ada")
	if bytes.Equal(attempt.challenge.Salt, first.challenge.Salt) {
		t.Fatal("the re-created account kept the old salt")
	}
	requireRefusal(t, "old keys after drop and create", c.sendFinal(attempt.clientFinal(oldKeys)), uint8(transport.AuthFailCredentials), credentialsRefusal)

	// The password changes between the challenge and the proof: the proof the old password gives
	// is refused as CREDENTIALS, because the record's salt is no longer the one challenged.
	pending := dialTCPServer(t, addr)
	challenged := pending.mustChallenge("ada")
	credential, err := NewRingCredential("ada-password-2")
	if err != nil {
		t.Fatal(err)
	}
	u1Do(t, root, wire.RingAdminRequest{Cmd: wire.AdminAlterUser, User: &wire.RingUserRequest{Name: "ada", Credential: credential}})
	// Wait for the new salt to be installed, or the proof would still meet the old record.
	awaitRingSalt(t, qs, "ada", challenged.challenge.Salt)
	requireRefusal(t, "a proof for a challenge the password change overtook", pending.sendFinal(challenged.clientFinal(challenged.keysFor(t, "ada-password-1"))),
		uint8(transport.AuthFailCredentials), credentialsRefusal)
}

// awaitRingSalt waits until this node installed a credential for name whose salt is not challenged.
func awaitRingSalt(t *testing.T, qs *Service, name string, challenged []byte) {
	t.Helper()
	notSalt := base64.StdEncoding.EncodeToString(challenged)
	deadline := time.Now().Add(30 * time.Second)
	for {
		record, err := qs.core.auth.recordFor(name)
		if err == nil && record.Credentials.Salt != notSalt {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("the ring change to %q's credential was not installed into this node's user table within 30 s", name)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// ledgerServer is a one-voter node whose per-IP ledger locks an address out after maxFails.
func ledgerServer(t *testing.T, maxFails int) (*Service, string) {
	t.Helper()
	return newTCPEnabledServer(t, func(cfg *config.Config) { cfg.TCP.AuthMaxFails = maxFails })
}

// failOneProof spends one connection's exchange on a wrong password.
func failOneProof(t *testing.T, addr string) {
	t.Helper()
	c := dialTCPServer(t, addr)
	attempt := c.mustChallenge("admin")
	requireRefusal(t, "a wrong proof", c.sendFinal(attempt.clientFinal(attempt.keysFor(t, "wrong-password"))), uint8(transport.AuthFailCredentials))
}

// TestFailedProofCountsInPerIPLedger (M11): every refused client-final counts, so maxFails of them
// lock the address out.
func TestFailedProofCountsInPerIPLedger(t *testing.T) {
	_, addr := ledgerServer(t, 2)
	failOneProof(t, addr)
	c := dialTCPServer(t, addr)
	requireRefusal(t, "a proof with no challenge", c.sendFinal("c=biws,r="+strings.Repeat("A", 56)+",p="+base64.StdEncoding.EncodeToString(make([]byte, 32))),
		wireReasonExchange)
	locked := dialTCPServer(t, addr)
	attempt := locked.sendFirst("admin", newTestNonce(t))
	requireRefusal(t, "client-first after two failed proofs", attempt.reply, uint8(transport.AuthFailRateLimited))
}

// TestChallengeAloneLeavesLedgerUntouched (M11): client-first checks no
// credential, so neither a challenge nor any refusal of client-first counts, however many.
func TestChallengeAloneLeavesLedgerUntouched(t *testing.T) {
	_, addr := ledgerServer(t, 2)
	for range 3 {
		dialTCPServer(t, addr).mustChallenge("admin")
		dialTCPServer(t, addr).mustChallenge("nobody")
		bad := dialTCPServer(t, addr)
		requireRefusal(t, "a malformed client-first", bad.sendFirstMessage("x", "x", "n,,n=admin").reply, wireReasonExchange)
		bad = dialTCPServer(t, addr)
		requireRefusal(t, "another mechanism", bad.call(transport.OpAuth, exchangeFirst{Mechanism: "scram-sha-1", Message: "n,,n=admin,r=" + newTestNonce(t)}, nil),
			wireReasonExchange)
	}
	dialTCPServer(t, addr).exchangeLogin("admin", testRootPassword)
}

// TestLockedOutAddressGetsNoSalt (M20): a locked-out address is refused before it is sent a salt.
func TestLockedOutAddressGetsNoSalt(t *testing.T) {
	_, addr := ledgerServer(t, 2)
	failOneProof(t, addr)
	failOneProof(t, addr)
	for _, name := range []string{"admin", "nobody"} {
		attempt := dialTCPServer(t, addr).sendFirst(name, newTestNonce(t))
		if attempt.reply.Opcode == wireOpAuthChallenge {
			t.Fatalf("a locked-out address was sent %q's salt", name)
		}
		requireRefusal(t, "client-first from a locked-out address", attempt.reply, uint8(transport.AuthFailRateLimited))
	}
}

// TestUnknownUserSaltStableAcrossConnectionsAndNodes (M12): an unknown name gets the same salt on
// every connection and from every member of a cluster, different from another unknown name's.
func TestUnknownUserSaltStableAcrossConnectionsAndNodes(t *testing.T) {
	_, addr := newTCPEnabledServer(t, nil)
	first := dialTCPServer(t, addr).mustChallenge("nobody")
	second := dialTCPServer(t, addr).mustChallenge("nobody")
	if !bytes.Equal(first.challenge.Salt, second.challenge.Salt) {
		t.Fatal("an unknown name was given two salts on two connections")
	}
	other := dialTCPServer(t, addr).mustChallenge("somebody")
	if bytes.Equal(first.challenge.Salt, other.challenge.Salt) {
		t.Fatal("two unknown names were given the same salt")
	}

	tr, _ := threeMembers(t, 0)
	var memberSalt []byte
	for _, id := range threeNodeIDs {
		attempt := dialTCPServer(t, tr.nodes[id].driver).mustChallenge("nobody")
		if memberSalt != nil && !bytes.Equal(memberSalt, attempt.challenge.Salt) {
			t.Fatalf("%s gave an unknown name another salt than the first member did", id)
		}
		memberSalt = attempt.challenge.Salt
	}
}

// TestDisabledAccountRefusedLikeUnknown: a disabled account is challenged with its real salt and
// refused at the proof with the CREDENTIALS text an unknown name gets, even with its password.
func TestDisabledAccountRefusedLikeUnknown(t *testing.T) {
	qs, addr := newTCPEnabledServer(t, nil)
	createTestUser(t, qs, "dora", "dora-password-1")
	disabled := false
	root := ringRootLogin(t, qs)
	u1Do(t, root, wire.RingAdminRequest{Cmd: wire.AdminAlterUser, User: &wire.RingUserRequest{Name: "dora", Enabled: &disabled}})
	awaitRingUser(t, qs, "dora", func(info UserInfo) bool { return !info.Enabled })
	c := dialTCPServer(t, addr)
	attempt := c.mustChallenge("dora")
	record, err := qs.core.auth.recordFor("dora")
	if err != nil {
		t.Fatal(err)
	}
	if got := base64.StdEncoding.EncodeToString(attempt.challenge.Salt); got != record.Credentials.Salt {
		t.Fatal("a disabled account was challenged with another salt than its own")
	}
	disabledReply := authFailOf(t, c.sendFinal(attempt.clientFinal(attempt.keysFor(t, "dora-password-1"))))

	u := dialTCPServer(t, addr)
	unknown := u.mustChallenge("nobody")
	unknownReply := authFailOf(t, u.sendFinal(unknown.clientFinal(unknown.keysFor(t, "dora-password-1"))))
	if disabledReply != unknownReply || disabledReply.Reason != uint8(transport.AuthFailCredentials) {
		t.Fatalf("a disabled account is refused %+v and an unknown name %+v; want the same CREDENTIALS refusal", disabledReply, unknownReply)
	}
}

// TestPasswordOrTokenOnDriverPortRefused (§4.3): an exchange frame that also carries a password,
// and any AUTH carrying a token, is refused as EXCHANGE, unchecked. (The plaintext password AUTH
// with no mechanism is served until S2b, whose ringclient replaces it.)
func TestPasswordOrTokenOnDriverPortRefused(t *testing.T) {
	_, addr := ledgerServer(t, 1)
	withPassword := struct {
		Mechanism string `bson:"mechanism"`
		Message   string `bson:"message"`
		Password  string `bson:"password"`
	}{authscram.Mechanism, "n,,n=admin,r=" + newTestNonce(t), testRootPassword}
	requireRefusal(t, "an exchange with a password", dialTCPServer(t, addr).call(transport.OpAuth, withPassword, nil),
		wireReasonExchange, "never takes a password or token at login")

	for _, token := range []any{
		struct {
			Username string `bson:"username"`
			Token    string `bson:"token"`
		}{"admin", "a.token"},
		struct {
			Username string `bson:"username"`
			Password string `bson:"password"`
			Token    string `bson:"token"`
		}{"admin", testRootPassword, "a.token"},
	} {
		requireRefusal(t, "an AUTH with a token", dialTCPServer(t, addr).call(transport.OpAuth, token, nil),
			wireReasonExchange, "never takes a password or token at login")
	}
	// The plaintext password AUTH a driver of an earlier version sends.
	plaintext := AuthRequest{Username: "admin", Password: testRootPassword, ProtocolVersion: 1, Capabilities: []string{}}
	requireRefusal(t, "a plaintext password AUTH", dialTCPServer(t, addr).call(transport.OpAuth, plaintext, nil),
		wireReasonExchange, "never takes a password or token at login")
	// None of them counted, so the address still logs in.
	dialTCPServer(t, addr).exchangeLogin("admin", testRootPassword)
}

// TestChannelBindingRequestRefused (M19): a GS2 header asking for channel binding, or a client-final
// whose c= is not "biws", is refused as EXCHANGE.
func TestChannelBindingRequestRefused(t *testing.T) {
	_, addr := newTCPEnabledServer(t, nil)
	for _, header := range []string{"p=tls-server-end-point,,", "y,,", "n,a=admin,"} {
		nonce := newTestNonce(t)
		attempt := dialTCPServer(t, addr).sendFirstMessage("admin", nonce, header+"n=admin,r="+nonce)
		requireRefusal(t, "client-first with "+header, attempt.reply, wireReasonExchange, "channel binding")
	}
	c := dialTCPServer(t, addr)
	attempt := c.mustChallenge("admin")
	keys := attempt.keysFor(t, testRootPassword)
	bound := "c=" + base64.StdEncoding.EncodeToString([]byte("p=tls-server-end-point,,")) + ",r=" + attempt.challenge.Nonce + ",p=" +
		base64.StdEncoding.EncodeToString(func() []byte {
			proof := authscram.Proof(keys.ClientKey, keys.StoredKey, attempt.authMessage())
			return proof[:]
		}())
	requireRefusal(t, "client-final asking for channel binding", c.sendFinal(bound), wireReasonExchange, "channel binding")
	requireNotLoggedIn(t, c)
}

// TestPipelinedProofsCheckOne (§4.7): two proofs sent back to back on one challenge get one check
// and one EXCHANGE refusal, never two logins.
func TestPipelinedProofsCheckOne(t *testing.T) {
	_, addr := newTCPEnabledServer(t, nil)
	c := dialTCPServer(t, addr)
	attempt := c.mustChallenge("admin")
	final := attempt.clientFinal(attempt.keysFor(t, testRootPassword))
	payload, err := bson.Marshal(exchangeMessage{Message: final})
	if err != nil {
		t.Fatal(err)
	}
	_ = c.conn.SetDeadline(time.Now().Add(30 * time.Second))
	wire := append(transport.NewFrame(wireOpAuthProof, payload).Encode(), transport.NewFrame(wireOpAuthProof, payload).Encode()...)
	if _, err := c.conn.Write(wire); err != nil {
		t.Fatal(err)
	}
	logins, refusals := 0, 0
	for range 2 {
		reply, err := transport.DecodeFrame(c.br)
		if err != nil {
			t.Fatalf("reading a reply: %v", err)
		}
		switch {
		case reply.Opcode == transport.OpAuthOK:
			logins++
		case reply.Opcode == transport.OpAuthFail && authFailOf(t, reply).Reason == wireReasonExchange:
			refusals++
		default:
			t.Fatalf("a pipelined proof was answered %s (%s)", reply.Opcode, authFailText(t, reply))
		}
	}
	if logins != 1 || refusals != 1 {
		t.Fatalf("two pipelined proofs gave %d logins and %d EXCHANGE refusals, want one of each", logins, refusals)
	}
}

// TestClientFirstWithoutPasswordKeyRefusesEveryName (M24): a member that cannot use the cluster's
// password key refuses every client-first the same way, known name or not, before any salt.
func TestClientFirstWithoutPasswordKeyRefusesEveryName(t *testing.T) {
	qs, addr := newTCPEnabledServer(t, nil)
	dialTCPServer(t, addr).mustChallenge("admin")
	qs.core.auth.SetClusterPasswordKey(fakeClusterKey{err: errors.New("this node has not received the cluster's password key yet")})
	var refusals []AuthFailResponse
	for _, name := range []string{"admin", "nobody"} {
		attempt := dialTCPServer(t, addr).sendFirst(name, newTestNonce(t))
		if attempt.reply.Opcode == wireOpAuthChallenge {
			t.Fatalf("a member without the password key challenged %q", name)
		}
		refusals = append(refusals, authFailOf(t, attempt.reply))
	}
	if refusals[0] != refusals[1] || refusals[0].Reason != uint8(transport.AuthFailInternal) {
		t.Fatalf("a member without the key refused admin %+v and an unknown name %+v; want one INTERNAL refusal", refusals[0], refusals[1])
	}
}

// TestClientFirstComputesTheUnknownSaltForEveryName: the unknown-name salt's HMAC runs for every
// client-first, known name or not, so the two cost the same.
func TestClientFirstComputesTheUnknownSaltForEveryName(t *testing.T) {
	_, addr := newTCPEnabledServer(t, nil)
	var computed atomic.Int64
	unknownUserSaltHook = func() { computed.Add(1) }
	t.Cleanup(func() { unknownUserSaltHook = nil })
	dialTCPServer(t, addr).mustChallenge("admin")
	if computed.Load() != 1 {
		t.Fatalf("client-first for a known name computed the unknown-name salt %d times, want 1", computed.Load())
	}
	dialTCPServer(t, addr).mustChallenge("nobody")
	if computed.Load() != 2 {
		t.Fatalf("client-first for an unknown name computed the unknown-name salt %d times in all, want 2", computed.Load())
	}
}
