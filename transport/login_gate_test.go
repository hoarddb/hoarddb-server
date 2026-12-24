package transport

import (
	"bufio"
	"bytes"
	"context"
	"sync/atomic"
	"testing"
	"time"
)

// TestAuditFix03BBeforeLoginOneFrameIsHandledAtATime: until a login succeeds the read-ahead
// window is one frame, so a client cannot queue more work than one frame ahead.
func TestAuditFix03BBeforeLoginOneFrameIsHandledAtATime(t *testing.T) {
	var started atomic.Int64
	release := make(chan struct{})
	handler := func(ctx context.Context, frame *Frame) (*Frame, error) {
		started.Add(1)
		<-release
		return NewFrameWithID(OpAuthFail, frame.RequestID, nil), nil
	}
	ln := startTestTCPListener(t, testTCPConfig(TCPConfig{PipelineFrames: 16}), handler, nil)
	t.Cleanup(func() { close(release) }) // runs before the listener closes, which waits for the handlers
	conn := dialTestTCP(t, ln.Addr().String())
	for range 4 {
		if _, err := conn.Write(NewFrame(OpAuth, []byte{0}).Encode()); err != nil {
			t.Fatal(err)
		}
	}
	time.Sleep(time.Second)
	if got := started.Load(); got != 1 {
		t.Fatalf("%d login frames were being handled at once before any login, want 1", got)
	}
}

// TestAuditFix03BTheLoginDeadlineTellsTheClientWhatToDo: the connection closed at the login
// deadline first gets a frame that says to log in.
func TestAuditFix03BTheLoginDeadlineTellsTheClientWhatToDo(t *testing.T) {
	cfg := testTCPConfig(TCPConfig{IdleTimeout: 10 * time.Second, LoginDeadline: time.Second})
	ln := startTestTCPListener(t, cfg, authEchoHandler, nil)
	conn := dialTestTCP(t, ln.Addr().String())
	_ = conn.SetDeadline(time.Now().Add(4 * time.Second))
	reply, err := DecodeFrame(bufio.NewReader(conn))
	if err != nil {
		t.Fatalf("the connection was closed at the login deadline with no explanation: %v", err)
	}
	if reply.Opcode != OpError || !bytes.Contains(reply.Payload, []byte("did not log in")) {
		t.Fatalf("the frame at the login deadline does not explain it: %s %q", reply.Opcode, reply.Payload)
	}
}

// TestAuditFix03CPingIsAnsweredOnlyAfterLogin: before a login succeeds a connection is served
// the login frames and nothing else, so a liveness request does not keep it alive; after the
// login the same request is answered as before.
func TestAuditFix03CPingIsAnsweredOnlyAfterLogin(t *testing.T) {
	ln := startTestTCPListener(t, testTCPConfig(TCPConfig{}), authEchoHandler, nil)
	conn := dialTestTCP(t, ln.Addr().String())
	reader := bufio.NewReader(conn)
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	roundTrip := func(op Opcode) *Frame {
		t.Helper()
		if _, err := conn.Write(NewFrame(op, nil).Encode()); err != nil {
			t.Fatal(err)
		}
		reply, err := DecodeFrame(reader)
		if err != nil {
			t.Fatalf("no answer to %s: %v", op, err)
		}
		return reply
	}
	if reply := roundTrip(OpPing); reply.Opcode == OpPong {
		t.Fatal("PING was answered PONG on a connection that has not logged in")
	} else if reply.Opcode != OpError || !bytes.Contains(reply.Payload, []byte("send AUTH first")) {
		t.Fatalf("PING before login was answered %s %q, want the refusal that says to log in", reply.Opcode, reply.Payload)
	}
	if reply := roundTrip(OpAuth); reply.Opcode != OpAuthOK {
		t.Fatalf("login answered %s, want AUTH_OK", reply.Opcode)
	}
	if reply := roundTrip(OpPing); reply.Opcode != OpPong {
		t.Fatalf("PING after login answered %s, want PONG", reply.Opcode)
	}
}
