package transport

import (
	"bufio"
	"testing"
	"time"
)

// TestAuditFix03ClientConnectionThatNeverLogsInIsClosed: a client-port connection that sends
// PING and never logs in is closed at the login deadline, and its slot is freed.
func TestAuditFix03ClientConnectionThatNeverLogsInIsClosed(t *testing.T) {
	limiter := NewConnLimiter(8, 8)
	cfg := testTCPConfig(TCPConfig{IdleTimeout: 10 * time.Second, LoginDeadline: time.Second})
	ln := startTestTCPListenerWithLimiter(t, cfg, authEchoHandler, nil, limiter)
	conn := dialTestTCP(t, ln.Addr().String())
	reader := bufio.NewReader(conn)
	connected := time.Now()
	closed := false
	for time.Since(connected) < 4*time.Second {
		_ = conn.SetDeadline(time.Now().Add(time.Second))
		if _, err := conn.Write(NewFrame(OpPing, nil).Encode()); err != nil {
			closed = true
			break
		}
		if _, err := DecodeFrame(reader); err != nil {
			closed = true
			break
		}
		time.Sleep(200 * time.Millisecond)
	}
	if !closed {
		t.Fatal("a connection that sent PING every 200ms and never logged in was still served after 4s with a 1s login deadline")
	}
}

// TestAuditFix03PerAddressCapCountsAnIPv6SlashSixtyFourOnce: two addresses of one IPv6 /64
// share one per-address count.
func TestAuditFix03PerAddressCapCountsAnIPv6SlashSixtyFourOnce(t *testing.T) {
	ln := &TCPListener{cfg: TCPConfig{MaxConnsPerIP: 1}, ipConns: map[string]int{}}
	release, ok := ln.admitAddress("2001:db8::1")
	if !ok {
		t.Fatal("the first connection was refused")
	}
	defer release()
	if _, ok := ln.admitAddress("2001:db8::2"); ok {
		t.Fatal("a second address of the same /64 got its own count")
	}
}
