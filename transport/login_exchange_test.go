package transport

import (
	"bufio"
	"context"
	"crypto/tls"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"
)

// The transport half of the login exchange: OpAuthProof (0x06)
// is served before login, through the per-IP ledger like OpAuth, and an OpAuthChallenge (0x05)
// reply to client-first leaves the ledger untouched. The opcodes are their wire bytes here.

const (
	wireAuthChallenge = Opcode(0x05)
	wireAuthProof     = Opcode(0x06)
)

// exchangeAuthHandler answers OpAuth with a challenge and OpAuthProof with a login when its
// payload is "good" and a credential refusal otherwise, counting the frames it sees.
type exchangeAuthHandler struct {
	calls atomic.Int64
}

func (h *exchangeAuthHandler) handle(ctx context.Context, frame *Frame) (*Frame, error) {
	switch frame.Opcode {
	case OpAuth:
		h.calls.Add(1)
		return NewFrameWithID(wireAuthChallenge, frame.RequestID, nil), nil
	case wireAuthProof:
		h.calls.Add(1)
		if string(frame.Payload) == "good" {
			if sess, ok := SessionFromContext(ctx); ok {
				sess.SetIdentity(Identity{Username: "test"})
			}
			return NewFrameWithID(OpAuthOK, frame.RequestID, nil), nil
		}
		payload, err := bson.Marshal(struct {
			Reason uint8 `bson:"reason"`
		}{Reason: uint8(AuthFailCredentials)})
		if err != nil {
			return nil, err
		}
		return NewFrameWithID(OpAuthFail, frame.RequestID, payload), nil
	}
	return NewFrameWithID(frame.Opcode, frame.RequestID, frame.Payload), nil
}

// frameOn sends one frame of op carrying payload on conn and returns the reply.
func frameOn(t *testing.T, conn *tls.Conn, reader *bufio.Reader, op Opcode, payload string) *Frame {
	t.Helper()
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	if _, err := conn.Write(NewFrame(op, []byte(payload)).Encode()); err != nil {
		t.Fatalf("%s write: %v", op, err)
	}
	return mustDecode(t, reader)
}

// clientIP is the address the ledger counts conn under.
func clientIP(t *testing.T, conn *tls.Conn) string {
	t.Helper()
	ip, _, err := net.SplitHostPort(conn.LocalAddr().String())
	if err != nil {
		t.Fatal(err)
	}
	return ip
}

// TestAChallengeLeavesTheLedgerUntouched (M11): client-first checks no credential, so a challenge
// reply counts nothing, however many an address asks for.
func TestAChallengeLeavesTheLedgerUntouched(t *testing.T) {
	handler := &exchangeAuthHandler{}
	ln := startTestTCPListener(t, testTCPConfig(TCPConfig{AuthMaxFails: 2}), handler.handle, nil)
	var ip string
	for i := range 5 {
		conn := dialTestTCP(t, ln.Addr().String())
		ip = clientIP(t, conn)
		if reply := frameOn(t, conn, bufio.NewReader(conn), OpAuth, "client-first"); reply.Opcode != wireAuthChallenge {
			t.Fatalf("client-first %d was answered %s, want the challenge", i+1, reply.Opcode)
		}
		awaitLedgerApplied(t, ln, int64(i+1))
	}
	if count := ln.authLim.failureCount(ip); count != 0 {
		t.Fatalf("five challenges left the ledger at %d failures, want 0", count)
	}
}

// TestAProofIsALoginFrame (§4.1, §4.6): OpAuthProof reaches the handler before login, a refused
// one counts in the ledger and a locked-out address is refused it, and an accepted one logs the
// connection in.
func TestAProofIsALoginFrame(t *testing.T) {
	handler := &exchangeAuthHandler{}
	ln := startTestTCPListener(t, testTCPConfig(TCPConfig{AuthMaxFails: 2}), handler.handle, nil)
	addr := ln.Addr().String()

	good := dialTestTCP(t, addr)
	goodReader := bufio.NewReader(good)
	if reply := frameOn(t, good, goodReader, wireAuthProof, "good"); reply.Opcode != OpAuthOK {
		t.Fatalf("an accepted proof was answered %s, want AUTH_OK", reply.Opcode)
	}
	if reply := frameOn(t, good, goodReader, OpGet, "after"); reply.Opcode != OpGet {
		t.Fatalf("a request after an accepted proof was answered %s, want it served", reply.Opcode)
	}

	for i := range 2 {
		conn := dialTestTCP(t, addr)
		if reply := frameOn(t, conn, bufio.NewReader(conn), wireAuthProof, "bad"); reply.Opcode != OpAuthFail {
			t.Fatalf("refused proof %d was answered %s, want AUTH_FAIL", i+1, reply.Opcode)
		}
		awaitLedgerCount(t, ln, conn, i+1)
	}
	before := handler.calls.Load()
	locked := dialTestTCP(t, addr)
	reply := frameOn(t, locked, bufio.NewReader(locked), wireAuthProof, "good")
	if reply.Opcode != OpAuthFail || authFailReasonOf(reply) != AuthFailRateLimited || handler.calls.Load() != before {
		t.Fatalf("a proof from a locked-out address was answered %s and reached the handler %d times; want RATE_LIMITED before it",
			reply.Opcode, handler.calls.Load()-before)
	}
}
