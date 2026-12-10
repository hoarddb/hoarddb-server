package cli

import (
	"bufio"
	"context"
	"crypto/tls"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-go/ring"
	ringwire "github.com/hoarddb/hoarddb-wire"
	"github.com/hoarddb/hoarddb-server/authscram"
	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/wire"

	"github.com/hoarddb/hoarddb-server/transport"
)

// adminStub is a ring server that answers only RING_ADMIN, with a script a test writes, so a
// test can make one call fail in a way a real node only does under load. It records every
// command it was sent.
type adminStub struct {
	mu   sync.Mutex
	cmds []string
	// answer returns the reply for the n-th request (from 1) or the refusal code to answer
	// with, and a message for it.
	answer func(n int, request wire.RingAdminRequest) (wire.RingAdminReply, ringwire.Code, string)
	// loginKeys are the keys of the account the stub logs in ("root", password "pw").
	loginKeys authscram.Keys
}

func (s *adminStub) sent() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.cmds...)
}

// startAdminStubServer starts the stub and returns it with its address and certificate pin.
func startAdminStubServer(t *testing.T, answer func(n int, request wire.RingAdminRequest) (wire.RingAdminReply, ringwire.Code, string)) (*adminStub, string, string) {
	t.Helper()
	tlsConfig, fingerprint, err := transport.MakeServerTLSConfig(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	listener, err := tls.Listen("tcp", "127.0.0.1:0", tlsConfig)
	if err != nil {
		t.Fatal(err)
	}
	stub := &adminStub{answer: answer, loginKeys: stubKeysFor(t, "pw")}
	var connections sync.WaitGroup
	connections.Add(1)
	go func() {
		defer connections.Done()
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			connections.Add(1)
			go func() {
				defer connections.Done()
				defer func() { _ = conn.Close() }()
				stub.serve(t, conn)
			}()
		}
	}()
	t.Cleanup(func() {
		_ = listener.Close()
		connections.Wait()
	})
	return stub, listener.Addr().String(), fingerprint
}

// startAdminStubDriver starts the stub and returns the hoarddb-go driver's client connected to
// it, for the dump (C2).
func startAdminStubDriver(t *testing.T, answer func(n int, request wire.RingAdminRequest) (wire.RingAdminReply, ringwire.Code, string)) (*adminStub, *ring.Client) {
	t.Helper()
	stub, addr, fingerprint := startAdminStubServer(t, answer)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	client, err := ring.Dial(ctx, ring.Options{Addr: addr, User: "root", Password: "pw", Fingerprint: fingerprint})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	return stub, client
}

func (s *adminStub) serve(t *testing.T, conn net.Conn) {
	reader := bufio.NewReader(conn)
	login := &stubLogin{keys: s.loginKeys}
	for {
		frame, err := transport.DecodeFrame(reader)
		if err != nil {
			return
		}
		if handled, err := login.answer(conn, frame); handled {
			if err != nil {
				return
			}
			continue
		}
		request, err := wire.DecodeRingAdmin(frame.Payload)
		if err != nil {
			t.Error(err)
			return
		}
		s.mu.Lock()
		s.cmds = append(s.cmds, request.Cmd)
		n := len(s.cmds)
		s.mu.Unlock()
		reply, code, message := s.answer(n, request)
		if code != 0 {
			payload, err := wire.EncodeRingError(wire.RingError{Code: cluster.Code(code), Message: message})
			if err != nil {
				t.Error(err)
				return
			}
			_ = transport.WriteFrame(conn, transport.NewFrameWithID(transport.OpError, frame.RequestID, payload))
			continue
		}
		reply.Cmd = request.Cmd
		payload, err := wire.EncodeRingAdminReply(reply)
		if err != nil {
			t.Error(err)
			return
		}
		_ = transport.WriteFrame(conn, transport.NewFrameWithID(transport.OpRingReply, frame.RequestID, payload))
	}
}
