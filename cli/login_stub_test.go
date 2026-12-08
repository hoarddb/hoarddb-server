package cli

import (
	"fmt"
	"net"
	"sync"
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/authscram"
	"github.com/hoarddb/hoarddb-server/transport"
)

// The login exchange as the CLI's stub servers answer it: one account whose
// password the stub was given, at a fixed salt and the default work factor. The keys are derived
// once per password for the whole test binary.

var (
	stubLoginSalt   = []byte("cli-stub-salt-16")
	stubLoginParams = authscram.Params{Iterations: 3, MemoryKiB: 65536, Parallelism: 4}

	stubLoginKeysMu sync.Mutex
	stubLoginKeys   = map[string]authscram.Keys{}
)

func stubKeysFor(t *testing.T, password string) authscram.Keys {
	t.Helper()
	stubLoginKeysMu.Lock()
	defer stubLoginKeysMu.Unlock()
	if keys, ok := stubLoginKeys[password]; ok {
		return keys
	}
	keys, err := authscram.Derive([]byte(password), stubLoginSalt, stubLoginParams)
	if err != nil {
		t.Fatal(err)
	}
	stubLoginKeys[password] = keys
	return keys
}

// stubLogin is one stub connection's side of the exchange.
type stubLogin struct {
	keys                     authscram.Keys
	bare, serverFirst, nonce string
	// extra is merged into AUTH_OK's body.
	extra bson.M
}

// answer answers frame when it is one of the exchange's two frames and reports whether it was.
func (s *stubLogin) answer(conn net.Conn, frame *transport.Frame) (bool, error) {
	switch frame.Opcode {
	case transport.OpAuth:
		return true, s.challenge(conn, frame)
	case transport.OpAuthProof:
		return true, s.prove(conn, frame)
	}
	return false, nil
}

func (s *stubLogin) challenge(conn net.Conn, frame *transport.Frame) error {
	var first struct {
		Message string `bson:"message"`
	}
	if err := bson.Unmarshal(frame.Payload, &first); err != nil {
		return fmt.Errorf("decoding client-first: %w", err)
	}
	clientFirst, err := authscram.ParseClientFirst([]byte(first.Message))
	if err != nil {
		return s.refuse(conn, frame, transport.AuthFailExchange, err.Error())
	}
	serverNonce, err := authscram.NewNonce()
	if err != nil {
		return err
	}
	s.bare, s.nonce = string(clientFirst.Bare), clientFirst.Nonce+serverNonce
	s.serverFirst = authscram.EncodeServerFirst(s.nonce, stubLoginSalt, stubLoginParams)
	payload, err := bson.Marshal(bson.M{"message": s.serverFirst})
	if err != nil {
		return err
	}
	return transport.WriteFrame(conn, transport.NewFrameWithID(transport.OpAuthChallenge, frame.RequestID, payload))
}

func (s *stubLogin) prove(conn net.Conn, frame *transport.Frame) error {
	var final struct {
		Message string `bson:"message"`
	}
	if err := bson.Unmarshal(frame.Payload, &final); err != nil {
		return fmt.Errorf("decoding client-final: %w", err)
	}
	clientFinal, err := authscram.ParseClientFinal([]byte(final.Message))
	if err != nil || clientFinal.Nonce != s.nonce {
		return s.refuse(conn, frame, transport.AuthFailExchange, "the client-final nonce is not the one this server sent")
	}
	authMessage := authscram.AuthMessage([]byte(s.bare), []byte(s.serverFirst), s.nonce)
	if !authscram.Verify(s.keys.StoredKey, authMessage, clientFinal.Proof[:]) {
		return s.refuse(conn, frame, transport.AuthFailCredentials, "invalid username or password")
	}
	reply := bson.M{"success": true, "server_final": authscram.EncodeServerFinal(authscram.ServerSignature(s.keys.ServerKey, authMessage))}
	for name, value := range s.extra {
		reply[name] = value
	}
	payload, err := bson.Marshal(reply)
	if err != nil {
		return err
	}
	return transport.WriteFrame(conn, transport.NewFrameWithID(transport.OpAuthOK, frame.RequestID, payload))
}

func (s *stubLogin) refuse(conn net.Conn, frame *transport.Frame, reason transport.AuthFailReason, message string) error {
	payload, err := bson.Marshal(bson.M{"reason": int32(reason), "message": message})
	if err != nil {
		return err
	}
	return transport.WriteFrame(conn, transport.NewFrameWithID(transport.OpAuthFail, frame.RequestID, payload))
}
