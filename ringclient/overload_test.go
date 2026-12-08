package ringclient

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/authscram"
	"github.com/hoarddb/hoarddb-server/transport"
)

// The connection limits the server enforces at accept (transport.TCPListener) are refused
// before the ring has an opinion, in the transport's own error frame. This file holds the
// client's reading of that frame: Dial is the first thing a developer meets, and the
// server's text names the limit, the count and the setting that raises it.

// capRefusingRing is a real transport listener with one connection admitted per source
// address, and a login answered by the exchange the transport hands it. A second Dial from 127.0.0.1 meets
// the per-address cap and is refused with the frame the server sends every driver.
func capRefusingRing(t *testing.T) (addr, fingerprint string) {
	t.Helper()
	tlsConfig, fingerprint, err := transport.MakeServerTLSConfig(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	listener, err := transport.ListenTCP("127.0.0.1:0", tlsConfig, transport.NewConnLimiter(64, 64),
		transport.TCPConfig{MaxConnsPerIP: 1, IdleTimeout: 30 * time.Second, FrameTimeout: 10 * time.Second, PipelineFrames: 4, PipelineBytes: 1 << 20},
		loginForRoot(t), &transport.SessionDeps{Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	return listener.Addr().String(), fingerprint
}

// loginForRoot is the smallest ring server a login needs: the login exchange for the fake account
// (root, password "pw"), and AUTH_OK with the identity the transport's gate requires of an
// authenticated session. It keeps what client-first said per connection, as the server does.
func loginForRoot(t *testing.T) func(ctx context.Context, frame *transport.Frame) (*transport.Frame, error) {
	credential := newFakeCredential(t, fakePassword, []byte("overload-test-salt"))
	var pending sync.Map
	refuse := func(frame *transport.Frame, message string) (*transport.Frame, error) {
		payload, err := bson.Marshal(bson.M{"reason": int32(transport.AuthFailExchange), "message": message})
		if err != nil {
			return nil, err
		}
		return transport.NewFrameWithID(transport.OpAuthFail, frame.RequestID, payload), nil
	}
	return func(ctx context.Context, frame *transport.Frame) (*transport.Frame, error) {
		session, _ := transport.SessionFromContext(ctx)
		switch frame.Opcode {
		case transport.OpAuth:
			var first struct {
				Message string `bson:"message"`
			}
			if err := bson.Unmarshal(frame.Payload, &first); err != nil {
				return refuse(frame, "undecodable AUTH")
			}
			clientFirst, err := authscram.ParseClientFirst([]byte(first.Message))
			if err != nil {
				return refuse(frame, err.Error())
			}
			serverNonce, err := authscram.NewNonce()
			if err != nil {
				return nil, err
			}
			nonce := clientFirst.Nonce + serverNonce
			serverFirst := authscram.EncodeServerFirst(nonce, credential.salt, credential.params)
			pending.Store(session, &fakeExchange{bare: string(clientFirst.Bare), serverFirst: serverFirst, nonce: nonce})
			payload, err := bson.Marshal(bson.M{"message": serverFirst})
			if err != nil {
				return nil, err
			}
			return transport.NewFrameWithID(transport.OpAuthChallenge, frame.RequestID, payload), nil
		case transport.OpAuthProof:
			held, ok := pending.LoadAndDelete(session)
			if !ok {
				return refuse(frame, "no challenge is waiting on this connection")
			}
			exchange := held.(*fakeExchange)
			var final struct {
				Message string `bson:"message"`
			}
			if err := bson.Unmarshal(frame.Payload, &final); err != nil {
				return refuse(frame, "undecodable AUTH_PROOF")
			}
			clientFinal, err := authscram.ParseClientFinal([]byte(final.Message))
			if err != nil || clientFinal.Nonce != exchange.nonce {
				return refuse(frame, "the client-final nonce is not the one this server sent")
			}
			authMessage := authscram.AuthMessage([]byte(exchange.bare), []byte(exchange.serverFirst), exchange.nonce)
			if !authscram.Verify(credential.keys.StoredKey, authMessage, clientFinal.Proof[:]) {
				return refuse(frame, "invalid username or password")
			}
			if session != nil {
				session.SetIdentity(transport.Identity{Username: fakeUser})
			}
			body, err := bson.Marshal(bson.M{"success": true,
				"server_final": authscram.EncodeServerFinal(authscram.ServerSignature(credential.keys.ServerKey, authMessage))})
			if err != nil {
				return nil, err
			}
			return transport.NewFrameWithID(transport.OpAuthOK, frame.RequestID, body), nil
		}
		return transport.NewFrameWithID(frame.Opcode, frame.RequestID, frame.Payload), nil
	}
}

// TestDialRefusedByTheConnectionCapNamesTheLimit is BUG-0907's acceptance test: the second
// client from one address is refused by the per-address cap, and the developer reads the
// limit and the setting from the error, not "an error frame of N bytes that is not a ring
// error".
func TestDialRefusedByTheConnectionCapNamesTheLimit(t *testing.T) {
	addr, fingerprint := capRefusingRing(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	first, err := Dial(ctx, Options{Addr: addr, Login: NewLogin("root", "pw"), Fingerprint: fingerprint})
	if err != nil {
		t.Fatalf("the first client was refused, though the cap admits one: %v", err)
	}
	defer func() { _ = first.Close() }()

	_, err = Dial(ctx, Options{Addr: addr, Login: NewLogin("root", "pw"), Fingerprint: fingerprint})
	if err == nil {
		t.Fatal("a second client from the same address was admitted, want the per-address cap refusal")
	}
	if !strings.Contains(err.Error(), "HOARDDB_TCP_MAX_CONNS_PER_IP") {
		t.Fatalf("the refusal does not name the per-address limit or the setting that raises it: %v", err)
	}
	if !errors.Is(err, ErrOverloaded) {
		t.Fatalf("the refusal is not identifiable as an overload: %v", err)
	}
}

// transportShapePayload is the transport's error frame: the {code, message} document of
// transport.WriteErrorResponse, which writes the code as a uint8.
func transportShapePayload(t *testing.T, code transport.ErrorCode, message string) []byte {
	t.Helper()
	payload, err := bson.Marshal(bson.D{{Key: "code", Value: uint8(code)}, {Key: "message", Value: message}})
	if err != nil {
		t.Fatal(err)
	}
	return payload
}

// TestRefusalErrorDecodesTheTransportShape is BUG-0907's unit test: every limit the server
// refuses at accept reaches the caller with the server's text, and a connection limit is
// identifiable as ErrOverloaded.
func TestRefusalErrorDecodesTheTransportShape(t *testing.T) {
	cases := []struct {
		name       string
		code       transport.ErrorCode
		message    string
		overloaded bool
	}{
		{"the per-address cap", transport.ErrOverloaded,
			"connection limit for 127.0.0.1 reached (64, HOARDDB_TCP_MAX_CONNS_PER_IP); retry shortly", true},
		{"the client budget", transport.ErrOverloaded,
			"server connection limit reached (1000, HOARDDB_MAX_CONNS); retry shortly or raise the cap (currently 1000 connections)", true},
		{"the peer budget", transport.ErrOverloaded,
			"server connection limit reached (64, HOARDDB_MAX_PEER_CONNS); retry shortly or raise the cap (currently 64 connections)", true},
		{"a frame the transport refused itself", transport.ErrInternal, "the handler failed on this frame", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := refusalError(transportShapePayload(t, tc.code, tc.message))
			if !strings.Contains(err.Error(), tc.message) {
				t.Fatalf("the refusal drops the server's text %q: %v", tc.message, err)
			}
			if got := errors.Is(err, ErrOverloaded); got != tc.overloaded {
				t.Fatalf("errors.Is(err, ErrOverloaded) = %v, want %v: %v", got, tc.overloaded, err)
			}
			var refusal *TransportError
			if !errors.As(err, &refusal) || refusal.Code != tc.code {
				t.Fatalf("errors.As(err, *TransportError) = %+v, want the server's code %s", refusal, tc.code)
			}
		})
	}
}

// TestRefusalErrorReportsAFrameInNeitherShape: a frame in neither shape is a protocol
// mismatch, and its report carries what arrived instead of only its length.
func TestRefusalErrorReportsAFrameInNeitherShape(t *testing.T) {
	err := refusalError([]byte{0x00, 0xff, 'r', 'i', 'n', 'g', 0x01})
	if !strings.Contains(err.Error(), "neither a ring error nor a transport refusal") {
		t.Fatalf("the report does not say what went wrong: %v", err)
	}
	if !strings.Contains(err.Error(), "..ring.") {
		t.Fatalf("the report does not carry the payload it could not read: %v", err)
	}
}
