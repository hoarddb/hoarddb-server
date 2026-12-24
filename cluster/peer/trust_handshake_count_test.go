package peer

import (
	"crypto/tls"
	"net"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/transport"
)

// TestInternodeTLSHandshakeFailuresAreCounted: on the internode TLS listener an unpinned client
// key and a client that does not speak TLS each move the internode handshake series by one, and
// a pinned client does not.
func TestInternodeTLSHandshakeFailuresAreCounted(t *testing.T) {
	serverCfg, _, err := transport.MakeServerTLSConfig(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	pinnedCfg, pinnedFP, err := transport.MakeServerTLSConfig(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	strangerCfg, _, err := transport.MakeServerTLSConfig(t.TempDir())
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
	ln := trust.Listener(raw)
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			t.Cleanup(func() { _ = conn.Close() })
		}
	}()
	addr := raw.Addr().String()
	internode := func() uint64 { _, n := transport.HandshakeFailures(); return n }
	waitFor := func(want uint64, what string) {
		t.Helper()
		deadline := time.Now().Add(5 * time.Second)
		for internode() != want {
			if time.Now().After(deadline) {
				t.Fatalf("%s: internode handshake failures = %d, want %d", what, internode(), want)
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	dialTLS := func(cfg *tls.Config) error {
		c, err := tls.DialWithDialer(&net.Dialer{Timeout: 2 * time.Second}, "tcp", addr, &tls.Config{MinVersion: tls.VersionTLS13, Certificates: cfg.Certificates, InsecureSkipVerify: true, NextProtos: []string{transport.ALPNFor(transport.ProtocolMajor)}})
		if err != nil {
			return err
		}
		defer func() { _ = c.Close() }()
		_ = c.SetReadDeadline(time.Now().Add(2 * time.Second))
		_, err = c.Read(make([]byte, 1))
		return err
	}

	base := internode()
	_ = dialTLS(pinnedCfg) // a pinned client handshakes; the read then times out or is closed
	time.Sleep(200 * time.Millisecond)
	if got := internode(); got != base {
		t.Fatalf("a pinned client moved the series from %d to %d", base, got)
	}
	_ = dialTLS(strangerCfg)
	waitFor(base+1, "unpinned client")
	plain, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = plain.Close() })
	if _, err := plain.Write([]byte("GET / HTTP/1.1\r\n\r\n")); err != nil {
		t.Fatal(err)
	}
	waitFor(base+2, "non-TLS client")
}
