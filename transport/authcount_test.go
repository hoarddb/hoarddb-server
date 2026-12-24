package transport

import (
	"crypto/tls"
	"net"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"
)

// TestHandshakeFailureIsCounted: bytes that are not TLS, sent to the driver port, raise the
// driver handshake counter by one and leave the internode one alone.
func TestHandshakeFailureIsCounted(t *testing.T) {
	ln := startTestTCPListener(t, testTCPConfig(TCPConfig{Listen: "127.0.0.1:0"}), nil, nil)
	driverBefore, internodeBefore := HandshakeFailures()

	conn, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	if _, err := conn.Write([]byte("GET / HTTP/1.1\r\n\r\n")); err != nil {
		t.Fatal(err)
	}

	deadline := time.Now().Add(5 * time.Second)
	for {
		driver, internode := HandshakeFailures()
		if driver == driverBefore+1 {
			if internode != internodeBefore {
				t.Fatalf("internode handshake failures moved from %d to %d on a driver connection", internodeBefore, internode)
			}
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("driver handshake failures stayed at %d after a plain-TCP connection to the TLS port", driver)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// TestPeerMuxCountsAnInternodeHandshakeFailure: a connection to the internode port that sends
// no channel byte raises the internode counter.
func TestPeerMuxCountsAnInternodeHandshakeFailure(t *testing.T) {
	base, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	mux := NewPeerMux(base)
	t.Cleanup(func() { _ = mux.Close() })
	_, before := HandshakeFailures()
	conn, err := net.Dial("tcp", mux.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	if _, err := conn.Write([]byte("GET / HTTP/1.1\r\n\r\n")); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		if _, now := HandshakeFailures(); now == before+1 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("internode handshake failures did not move after a stranger's connection")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// TestAuthFailureReasonIsFromTheClosedList: every reason code a frame can carry lands on one
// of the five names, and a code this build does not know lands on "other".
func TestAuthFailureReasonIsFromTheClosedList(t *testing.T) {
	for code := range 256 {
		name := AuthFailureReasonNames[authFailureIndex(AuthFailReason(code))]
		if !slices.Contains(AuthFailureReasonNames[:], name) {
			t.Fatalf("reason %d maps to %q, outside the closed list", code, name)
		}
	}
	if got := AuthFailureReasonNames[authFailureIndex(AuthFailReason(200))]; got != "other" {
		t.Errorf("an unknown reason maps to %q, want other", got)
	}
	if got := AuthFailureReasonNames[authFailureIndex(AuthFailRateLimited)]; got != "rate_limited" {
		t.Errorf("rate limited maps to %q", got)
	}
}

// TestCountingListenerLeavesNoGoroutineAfterClose: a client that connects to the internode TLS
// listener and sends nothing leaves the handshake-counting goroutine blocked in Handshake.
// Closing the listener must end it, or every silent connection leaks a goroutine for as long
// as the peer keeps the socket open. Break: drop the pending-handshake release in Close.
func TestCountingListenerLeavesNoGoroutineAfterClose(t *testing.T) {
	cfg, _, err := MakeServerTLSConfig(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	raw, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ln := CountInternodeHandshakes(tls.NewListener(raw, cfg))
	silent, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = silent.Close() })
	accepted, err := ln.Accept()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = accepted.Close() })
	if !countingGoroutineAlive() {
		t.Fatal("test setup: the counting goroutine is not running before Close")
	}
	_ = ln.Close()
	deadline := time.Now().Add(3 * time.Second)
	for countingGoroutineAlive() {
		if time.Now().After(deadline) {
			t.Fatal("the handshake-counting goroutine survived Close on a silent peer")
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// countingGoroutineAlive reports whether a goroutine of the counting wrapper is still running.
func countingGoroutineAlive() bool {
	buf := make([]byte, 1<<20)
	return strings.Contains(string(buf[:runtime.Stack(buf, true)]), "countingListener).Accept.func")
}
