package server

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/authscram"
	"github.com/hoarddb/hoarddb-server/transport"
)

// exchangeRoundTrip sends one frame of a login and returns the node's reply, or an error when the
// connection failed. A test over a raw connection supplies its own.
type exchangeRoundTrip func(op transport.Opcode, payload []byte) (*transport.Frame, error)

// runExchange logs username in through the challenge-response exchange over roundTrip and returns
// the reply that ended it: AUTH_OK, or the refusal of either step (a gated or refused client-first
// never reaches the proof). It is the one client the raw-connection tests share, since the node
// accepts no plaintext password on the driver port.
func runExchange(roundTrip exchangeRoundTrip, username, password string) (*transport.Frame, error) {
	clientNonce, err := authscram.NewNonce()
	if err != nil {
		return nil, fmt.Errorf("making a client nonce: %w", err)
	}
	message, err := authscram.EncodeClientFirst(username, clientNonce)
	if err != nil {
		return nil, fmt.Errorf("encoding client-first for %q: %w", username, err)
	}
	firstBody, err := bson.Marshal(exchangeFirst{Mechanism: authscram.Mechanism, Message: message, ProtocolVersion: 1,
		Capabilities: []string{}, Client: "server-test-driver"})
	if err != nil {
		return nil, fmt.Errorf("encoding the client-first frame: %w", err)
	}
	challengeFrame, err := roundTrip(transport.OpAuth, firstBody)
	if err != nil || challengeFrame.Opcode != wireOpAuthChallenge {
		return challengeFrame, err
	}
	var challenge exchangeMessage
	if err := bson.Unmarshal(challengeFrame.Payload, &challenge); err != nil {
		return nil, fmt.Errorf("decoding the challenge: %w", err)
	}
	attempt := scramAttempt{username: username, clientNonce: clientNonce, bare: strings.TrimPrefix(message, "n,,"), serverFirst: challenge.Message}
	attempt.challenge, err = authscram.ParseServerFirst([]byte(challenge.Message), clientNonce)
	if err != nil {
		return nil, fmt.Errorf("the challenge %q fails the client's check: %w", challenge.Message, err)
	}
	keys, err := authscram.Derive([]byte(password), attempt.challenge.Salt, attempt.challenge.Params)
	if err != nil {
		return nil, fmt.Errorf("deriving %s's keys at the challenge: %w", username, err)
	}
	proofBody, err := bson.Marshal(exchangeMessage{Message: attempt.clientFinal(keys)})
	if err != nil {
		return nil, fmt.Errorf("encoding the proof frame: %w", err)
	}
	return roundTrip(wireOpAuthProof, proofBody)
}

// exchangeFrame runs the exchange for username on c and returns the reply that ended it, whatever
// it is; a refusal is the test's to judge.
func (c *tcpServerClient) exchangeFrame(username, password string) *transport.Frame {
	c.t.Helper()
	reply, err := runExchange(func(op transport.Opcode, payload []byte) (*transport.Frame, error) {
		_ = c.conn.SetDeadline(time.Now().Add(30 * time.Second))
		if _, err := c.conn.Write(transport.NewFrame(op, payload).Encode()); err != nil {
			return nil, fmt.Errorf("writing %s: %w", op, err)
		}
		return transport.DecodeFrame(c.br)
	}, username, password)
	if err != nil {
		c.t.Fatalf("login as %s: %v", username, err)
	}
	return reply
}

// loginResponse logs c in as username and returns the AUTH_OK payload, failing the test on any
// other reply.
func (c *tcpServerClient) loginResponse(username, password string) AuthResponse {
	c.t.Helper()
	reply := c.exchangeFrame(username, password)
	if reply.Opcode != transport.OpAuthOK {
		c.t.Fatalf("login as %s: opcode %s (%s), want AUTH_OK", username, reply.Opcode, authFailText(c.t, reply))
	}
	var response AuthResponse
	if err := bson.Unmarshal(reply.Payload, &response); err != nil {
		c.t.Fatalf("decoding AUTH_OK: %v", err)
	}
	return response
}

// directExchange runs the exchange for username against the handlers themselves, on the session
// in ctx, with no socket: the shape the handler-level tests use.
func directExchange(ctx context.Context, am *AuthManager, srv *Server, username, password string) (*transport.Frame, error) {
	// The proof handler reads the manager from the server, as the dispatcher wires it.
	if srv.auth == nil {
		srv.auth = am
	}
	return runExchange(func(op transport.Opcode, payload []byte) (*transport.Frame, error) {
		frame := transport.NewFrame(op, payload)
		if op == wireOpAuthProof {
			return handleAuthProof(ctx, frame, srv)
		}
		return handleAuth(ctx, frame, am, srv, discardLogger())
	}, username, password)
}
