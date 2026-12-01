package cli

import (
	"bufio"
	"context"
	"crypto/tls"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
	"github.com/hoarddb/hoarddb-server/ringclient"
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
	answer func(n int, request wire.RingAdminRequest) (wire.RingAdminReply, cluster.Code, string)
}

func (s *adminStub) sent() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.cmds...)
}

// startAdminStub starts the stub and returns a client connected to it.
func startAdminStub(t *testing.T, answer func(n int, request wire.RingAdminRequest) (wire.RingAdminReply, cluster.Code, string)) (*adminStub, *ringclient.Client) {
	t.Helper()
	tlsConfig, fingerprint, err := transport.MakeServerTLSConfig(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	listener, err := tls.Listen("tcp", "127.0.0.1:0", tlsConfig)
	if err != nil {
		t.Fatal(err)
	}
	stub := &adminStub{answer: answer}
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
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	client, err := ringclient.Dial(ctx, ringclient.Options{Addr: listener.Addr().String(), User: "root", Password: "pw", Fingerprint: fingerprint})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	return stub, client
}

func (s *adminStub) serve(t *testing.T, conn net.Conn) {
	reader := bufio.NewReader(conn)
	for {
		frame, err := transport.DecodeFrame(reader)
		if err != nil {
			return
		}
		if frame.Opcode == transport.OpAuth {
			if err := transport.WriteFrame(conn, transport.NewFrameWithID(transport.OpAuthOK, frame.RequestID, nil)); err != nil {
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
			payload, err := wire.EncodeRingError(wire.RingError{Code: code, Message: message})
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
