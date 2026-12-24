package peer

import (
	"crypto/tls"
	"net"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/transport"
)

// muxHarness serves trust.Listener under a PeerMux, the stack a node runs, and returns the
// mux address plus a dialer for a client with the given identity.
func muxHarness(t *testing.T, limits transport.PeerMuxLimits) (dial func(*tls.Config) (*tls.Conn, error), pinned, stranger *tls.Config, addr string) {
	t.Helper()
	serverCfg, _, err := transport.MakeServerTLSConfig(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	pinned, pinnedFP, err := transport.MakeServerTLSConfig(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	stranger, _, err = transport.MakeServerTLSConfig(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	trust, err := NewTrust(serverCfg, []string{pinnedFP})
	if err != nil {
		t.Fatal(err)
	}
	raw, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	mux := transport.NewPeerMuxWithLimits(trust.Listener(raw), limits)
	t.Cleanup(func() { _ = mux.Close() })
	addr = mux.Addr().String()
	dial = func(cfg *tls.Config) (*tls.Conn, error) {
		return tls.DialWithDialer(&net.Dialer{Timeout: 2 * time.Second}, "tcp", addr, &tls.Config{MinVersion: tls.VersionTLS13, Certificates: cfg.Certificates, InsecureSkipVerify: true, NextProtos: []string{transport.ALPNFor(transport.ProtocolMajor)}})
	}
	return dial, pinned, stranger, addr
}

func internodeFailures() uint64 { _, n := transport.HandshakeFailures(); return n }

// settle reads until the server closes the connection or the deadline passes, then waits for
// the counting goroutines to finish.
func settle(c net.Conn) {
	_ = c.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, _ = c.Read(make([]byte, 1))
	time.Sleep(700 * time.Millisecond)
}

// TestInternodeHandshakeFailureCountedOnceThroughMux: behind the PeerMux an unpinned client and
// a non-TLS client each move the internode series by exactly one, not two.
func TestInternodeHandshakeFailureCountedOnceThroughMux(t *testing.T) {
	dial, _, stranger, addr := muxHarness(t, transport.PeerMuxLimits{PeekTimeout: 2 * time.Second})
	base := internodeFailures()
	if c, err := dial(stranger); err == nil {
		settle(c)
		_ = c.Close()
	} else {
		time.Sleep(700 * time.Millisecond)
	}
	if got := internodeFailures() - base; got != 1 {
		t.Fatalf("unpinned client behind the mux moved the series by %d, want 1", got)
	}
	plain, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = plain.Close() }()
	if _, err := plain.Write([]byte("GET / HTTP/1.1\r\n\r\n")); err != nil {
		t.Fatal(err)
	}
	settle(plain)
	if got := internodeFailures() - base; got != 2 {
		t.Fatalf("non-TLS client behind the mux moved the series to +%d, want +2 in all", got)
	}
}

// TestInternodeShedPeerIsNotAHandshakeFailure is a regression guard, not a red test: it passes
// before the handshake counting existed, by design, because a series that never counts cannot
// over-count. It pins that a peer the mux sheds is not a handshake failure; no defect is
// claimed. Break: make markShed a no-op and it fails.
// A valid pinned peer that the mux closes because
// its routing step is full did not fail a handshake and must not be counted.
func TestInternodeShedPeerIsNotAHandshakeFailure(t *testing.T) {
	dial, pinned, _, _ := muxHarness(t, transport.PeerMuxLimits{MaxPending: 1, PeekTimeout: 5 * time.Second})
	holder, err := dial(pinned)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = holder.Close() }()
	time.Sleep(300 * time.Millisecond)
	base := internodeFailures()
	if shed, err := dial(pinned); err == nil {
		settle(shed)
		_ = shed.Close()
	} else {
		time.Sleep(700 * time.Millisecond)
	}
	if got := internodeFailures() - base; got != 0 {
		t.Fatalf("a valid peer shed by the mux moved the series by %d, want 0", got)
	}
}
