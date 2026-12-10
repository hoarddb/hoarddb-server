package ringclient

import (
	"bufio"
	"crypto/tls"
	"fmt"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/authscram"
	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
	"github.com/hoarddb/hoarddb-server/transport"
)

// TestMain makes every derivation of the package's tests run Argon2id once per input: a test
// dials with a fresh Login, and 64 MiB and three passes per test would dominate the run. The
// derivation is still the real one; a test that counts derivations wraps the hook in turn.
func TestMain(m *testing.M) {
	deriveLoginKeys = memoizedDerive(deriveLoginKeys)
	os.Exit(m.Run())
}

func memoizedDerive(derive func(pw, salt []byte, p authscram.Params) (authscram.Keys, error)) func(pw, salt []byte, p authscram.Params) (authscram.Keys, error) {
	var lock sync.Mutex
	known := map[string]authscram.Keys{}
	return func(pw, salt []byte, p authscram.Params) (authscram.Keys, error) {
		key := fmt.Sprintf("%x/%x/%d/%d/%d", pw, salt, p.Iterations, p.MemoryKiB, p.Parallelism)
		lock.Lock()
		defer lock.Unlock()
		if keys, ok := known[key]; ok {
			return keys, nil
		}
		keys, err := derive(pw, salt, p)
		if err == nil {
			known[key] = keys
		}
		return keys, err
	}
}

// fakeDerive is how a fake server derives the keys it stores: not the client's hook, so a test that
// counts the client's derivations does not count the server's.
var fakeDerive = memoizedDerive(authscram.Derive)

// The account every fake server holds unless a test gives it another: root with password "pw".
const (
	fakeUser     = "root"
	fakePassword = "pw"
)

var fakeParams = authscram.Params{Iterations: 3, MemoryKiB: 65536, Parallelism: 4}

// fakeCredential is the stored side of a fake account: its salt and work factor and the keys a
// server keeps.
type fakeCredential struct {
	salt   []byte
	params authscram.Params
	keys   authscram.Keys
}

func newFakeCredential(t *testing.T, password string, salt []byte) fakeCredential {
	t.Helper()
	keys, err := fakeDerive([]byte(password), salt, fakeParams)
	if err != nil {
		t.Fatal(err)
	}
	return fakeCredential{salt: salt, params: fakeParams, keys: keys}
}

// fakeAuth is how a fake server answers the login exchange. The zero value answers it honestly
// for the fake account.
type fakeAuth struct {
	// credential replaces the fake account's (another salt: a lagging node, a changed password).
	credential *fakeCredential
	// params, when set, is the work factor server-first names (the stored keys are unchanged).
	params *authscram.Params
	// foreignNonce makes server-first carry a nonce that does not start with the client's.
	foreignNonce bool
	// forgeServerFinal signs server-final with a key that is not the account's.
	forgeServerFinal bool
	// omitServerFinal sends AUTH_OK without server_final.
	omitServerFinal bool
	// refuseFirst and refuseProof, when not zero, refuse client-first or client-final with
	// that reason.
	refuseFirst, refuseProof transport.AuthFailReason
	// passwordMinLength is what AUTH_OK reports.
	passwordMinLength int32
	// authOKBody, when set, replaces the whole AUTH_OK body.
	authOKBody []byte
}

// fakeServer is a TLS listener that answers the login exchange itself and hands every other
// frame to handle, which replies on the connection whenever it likes.
type fakeServer struct {
	t           *testing.T
	listener    net.Listener
	fingerprint string
	// authFails refuses every client-first with an AUTH_FAIL that has no body.
	authFails bool
	auth      fakeAuth
	handle    func(conn *fakeConn, frame *transport.Frame)
	wait      sync.WaitGroup

	// accepted counts the connections the server took; challenges and proofs the exchange
	// frames it read; passwords the AUTH frames that carried a password member.
	accepted, challenges, proofs, passwords atomic.Int64
}

type fakeConn struct {
	raw  net.Conn
	lock sync.Mutex
}

func (c *fakeConn) send(frame *transport.Frame) {
	c.lock.Lock()
	defer c.lock.Unlock()
	_, _ = c.raw.Write(frame.Encode())
}

func (c *fakeConn) reply(request *transport.Frame, payload []byte) {
	c.send(transport.NewFrameWithID(transport.OpRingReply, request.RequestID, payload))
}

func (c *fakeConn) refuse(request *transport.Frame, code cluster.Code, message string) {
	payload, err := wire.EncodeRingError(wire.RingError{Code: code, Message: message})
	if err != nil {
		panic(err) // test-only: a code this package picked
	}
	c.send(transport.NewFrameWithID(transport.OpError, request.RequestID, payload))
}

func startFakeServer(t *testing.T, handle func(conn *fakeConn, frame *transport.Frame)) *fakeServer {
	t.Helper()
	return startFakeServerAuth(t, fakeAuth{}, handle)
}

// startFakeServerAuth is startFakeServer answering the login exchange as auth says.
func startFakeServerAuth(t *testing.T, auth fakeAuth, handle func(conn *fakeConn, frame *transport.Frame)) *fakeServer {
	t.Helper()
	tlsConfig, fingerprint, err := transport.MakeServerTLSConfig(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	listener, err := tls.Listen("tcp", "127.0.0.1:0", tlsConfig)
	if err != nil {
		t.Fatal(err)
	}
	if auth.credential == nil {
		credential := newFakeCredential(t, fakePassword, []byte("fake-server-salt"))
		auth.credential = &credential
	}
	server := &fakeServer{t: t, listener: listener, fingerprint: fingerprint, handle: handle, auth: auth}
	server.wait.Add(1)
	go server.accept()
	t.Cleanup(func() {
		_ = listener.Close()
		server.wait.Wait()
	})
	return server
}

func (s *fakeServer) addr() string { return s.listener.Addr().String() }

func (s *fakeServer) accept() {
	defer s.wait.Done()
	for {
		raw, err := s.listener.Accept()
		if err != nil {
			return
		}
		s.accepted.Add(1)
		s.wait.Add(1)
		go func() {
			defer s.wait.Done()
			defer func() { _ = raw.Close() }()
			s.serve(&fakeConn{raw: raw})
		}()
	}
}

// fakeExchange is the server's half of one connection's login exchange between its two frames.
type fakeExchange struct {
	bare, serverFirst, nonce string
}

func (s *fakeServer) serve(conn *fakeConn) {
	reader := bufio.NewReader(conn.raw)
	var pending *fakeExchange
	for {
		frame, err := transport.DecodeFrame(reader)
		if err != nil {
			return
		}
		switch frame.Opcode {
		case transport.OpAuth:
			pending = s.challenge(conn, frame)
		case transport.OpAuthProof:
			s.prove(conn, frame, pending)
			pending = nil
		default:
			s.handle(conn, frame)
		}
	}
}

func (s *fakeServer) authFail(conn *fakeConn, frame *transport.Frame, reason transport.AuthFailReason, message string) {
	payload, err := bson.Marshal(bson.M{"reason": int32(reason), "message": message})
	if err != nil {
		panic(err) // test-only: a fixed document
	}
	conn.send(transport.NewFrameWithID(transport.OpAuthFail, frame.RequestID, payload))
}

// challenge answers client-first with server-first, or refuses it.
func (s *fakeServer) challenge(conn *fakeConn, frame *transport.Frame) *fakeExchange {
	var first struct {
		Mechanism string `bson:"mechanism"`
		Message   string `bson:"message"`
		Password  string `bson:"password"`
	}
	if err := bson.Unmarshal(frame.Payload, &first); err != nil {
		s.authFail(conn, frame, transport.AuthFailExchange, "undecodable AUTH")
		return nil
	}
	if first.Password != "" {
		s.passwords.Add(1)
	}
	switch {
	case s.authFails:
		conn.send(transport.NewFrameWithID(transport.OpAuthFail, frame.RequestID, nil))
		return nil
	case s.auth.refuseFirst != 0:
		s.authFail(conn, frame, s.auth.refuseFirst, "refused at client-first by the fake server")
		return nil
	case first.Mechanism != authscram.Mechanism:
		s.authFail(conn, frame, transport.AuthFailExchange, "the login exchange was refused: no mechanism")
		return nil
	}
	clientFirst, err := authscram.ParseClientFirst([]byte(first.Message))
	if err != nil {
		s.authFail(conn, frame, transport.AuthFailExchange, "the login exchange was refused: "+err.Error())
		return nil
	}
	serverNonce, err := authscram.NewNonce()
	if err != nil {
		panic(err) // test-only: the random source
	}
	nonce := clientFirst.Nonce + serverNonce
	if s.auth.foreignNonce {
		nonce = serverNonce + serverNonce
	}
	params := s.auth.credential.params
	if s.auth.params != nil {
		params = *s.auth.params
	}
	serverFirst := authscram.EncodeServerFirst(nonce, s.auth.credential.salt, params)
	payload, err := bson.Marshal(bson.M{"message": serverFirst})
	if err != nil {
		panic(err) // test-only: a fixed document
	}
	s.challenges.Add(1)
	conn.send(transport.NewFrameWithID(transport.OpAuthChallenge, frame.RequestID, payload))
	return &fakeExchange{bare: string(clientFirst.Bare), serverFirst: serverFirst, nonce: nonce}
}

// prove checks client-final and answers AUTH_OK with server-final, or refuses it.
func (s *fakeServer) prove(conn *fakeConn, frame *transport.Frame, pending *fakeExchange) {
	s.proofs.Add(1)
	if pending == nil {
		s.authFail(conn, frame, transport.AuthFailExchange, "no challenge is waiting on this connection")
		return
	}
	var final struct {
		Message string `bson:"message"`
	}
	if err := bson.Unmarshal(frame.Payload, &final); err != nil {
		s.authFail(conn, frame, transport.AuthFailExchange, "undecodable AUTH_PROOF")
		return
	}
	clientFinal, err := authscram.ParseClientFinal([]byte(final.Message))
	if err != nil || clientFinal.Nonce != pending.nonce {
		s.authFail(conn, frame, transport.AuthFailExchange, "the client-final nonce is not the one this server sent")
		return
	}
	if s.auth.refuseProof != 0 {
		s.authFail(conn, frame, s.auth.refuseProof, "refused at client-final by the fake server")
		return
	}
	authMessage := authscram.AuthMessage([]byte(pending.bare), []byte(pending.serverFirst), pending.nonce)
	keys := s.auth.credential.keys
	if !authscram.Verify(keys.StoredKey, authMessage, clientFinal.Proof[:]) {
		s.authFail(conn, frame, transport.AuthFailCredentials, "invalid username or password")
		return
	}
	body := s.auth.authOKBody
	if body == nil {
		signingKey := keys.ServerKey
		if s.auth.forgeServerFinal {
			signingKey[0] ^= 0xff
		}
		reply := bson.M{"success": true, "password_min_length": s.auth.passwordMinLength}
		if !s.auth.omitServerFinal {
			reply["server_final"] = authscram.EncodeServerFinal(authscram.ServerSignature(signingKey, authMessage))
		}
		if body, err = bson.Marshal(reply); err != nil {
			panic(err) // test-only: a fixed document
		}
	}
	conn.send(transport.NewFrameWithID(transport.OpAuthOK, frame.RequestID, body))
}

func (s *fakeServer) options() Options {
	return Options{Addr: s.addr(), Login: NewLogin(fakeUser, fakePassword), Fingerprint: s.fingerprint}
}

func adminReplyFrame(t *testing.T, conn *fakeConn, request *transport.Frame, reply wire.RingAdminReply) {
	t.Helper()
	payload, err := wire.EncodeRingAdminReply(reply)
	if err != nil {
		t.Fatal(err)
	}
	conn.reply(request, payload)
}

func userFields() []wire.RingAdminReplyField {
	return []wire.RingAdminReplyField{{ID: 1, Name: "_id_", Type: "string"}, {ID: 2, Name: "Name", Type: "string"}, {ID: 3, Name: "Purchases", Type: "fifoStore"}}
}
