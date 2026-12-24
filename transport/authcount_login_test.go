package transport

import (
	"bufio"
	"net"
	"testing"
	"time"
)

// TestRefusedLoginIsCountedOnceAndAGoodLoginIsNot drives real logins through the accept path: a
// good login leaves every reason alone, a wrong one moves bad_credentials by exactly one, and
// the attempt past auth_max_fails moves rate_limited by exactly one. Break: drop either
// countAuthFailure call, or count a success.
func TestRefusedLoginIsCountedOnceAndAGoodLoginIsNot(t *testing.T) {
	handler := &outcomeAuthHandler{}
	ln := startTestTCPListener(t, testTCPConfig(TCPConfig{AuthMaxFails: ledgerTestMaxFails}), handler.handle, nil)
	addr := ln.Addr().String()

	before := AuthFailures()
	good := dialTestTCP(t, addr)
	if resp := authOn(t, good, bufio.NewReader(good), "good"); resp.Opcode != OpAuthOK {
		t.Fatalf("good login = %s, want AUTH_OK", resp.Opcode)
	}
	if after := AuthFailures(); after != before {
		t.Fatalf("a successful login moved the refused-login counters from %v to %v", before, after)
	}

	for i := 0; i < ledgerTestMaxFails; i++ {
		conn := dialTestTCP(t, addr)
		if resp := authOn(t, conn, bufio.NewReader(conn), "bad"); resp.Opcode != OpAuthFail {
			t.Fatalf("bad login %d = %s, want AUTH_FAIL", i+1, resp.Opcode)
		}
		awaitLedgerCount(t, ln, conn, i+1)
		_ = conn.Close()
	}
	after := AuthFailures()
	if got := after[authReasonBadCredentials] - before[authReasonBadCredentials]; got != uint64(ledgerTestMaxFails) {
		t.Fatalf("bad_credentials moved by %d after %d wrong logins, want %d", got, ledgerTestMaxFails, ledgerTestMaxFails)
	}

	locked := dialTestTCP(t, addr)
	defer func() { _ = locked.Close() }()
	if resp := authOn(t, locked, bufio.NewReader(locked), "bad"); resp.Opcode != OpAuthFail {
		t.Fatalf("login past the limit = %s, want AUTH_FAIL", resp.Opcode)
	}
	final := AuthFailures()
	if got := final[authReasonRateLimited] - before[authReasonRateLimited]; got != 1 {
		t.Fatalf("rate_limited moved by %d for one refused-by-limit login, want 1", got)
	}
	if final[authReasonBadCredentials] != after[authReasonBadCredentials] {
		t.Fatalf("a rate-limited login also counted as bad_credentials")
	}
}

// TestRefusedConnectionHandshakeFailureIsCounted: when the per-IP cap refuses a connection, a
// client that then sends bytes that are not TLS still counts as a failed driver handshake.
func TestRefusedConnectionHandshakeFailureIsCounted(t *testing.T) {
	ln := startTestTCPListener(t, testTCPConfig(TCPConfig{Listen: "127.0.0.1:0", MaxConnsPerIP: 1}), nil, nil)
	held, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = held.Close() })
	// Give the accept loop time to admit the held connection before the second arrives.
	time.Sleep(200 * time.Millisecond)
	before, _ := HandshakeFailures()
	refused, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = refused.Close() })
	if _, err := refused.Write([]byte("GET / HTTP/1.1\r\n\r\n")); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		if driver, _ := HandshakeFailures(); driver > before {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("driver handshake failures stayed at %d after garbage on a refused connection", before)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// TestReAuthOnAuthenticatedConnectionIsNotARefusedLogin: AUTH_FAIL with AuthFailAlreadyAuthed
// answers a second AUTH on a connection that is already logged in. The per-IP ledger treats it
// as untouched (nothing was checked), so the refused-login series must not count it either.
// Break: let AuthFailAlreadyAuthed fall through to countAuthFailure.
func TestReAuthOnAuthenticatedConnectionIsNotARefusedLogin(t *testing.T) {
	handler := &uncountedAuthHandler{outcome: "already authed"}
	ln := startTestTCPListener(t, testTCPConfig(TCPConfig{AuthMaxFails: ledgerTestMaxFails}), handler.handle, nil)
	before := AuthFailures()
	conn := dialTestTCP(t, ln.Addr().String())
	if resp := authOn(t, conn, bufio.NewReader(conn), "again"); resp.Opcode != OpAuthFail {
		t.Fatalf("re-AUTH = %s, want AUTH_FAIL", resp.Opcode)
	}
	if after := AuthFailures(); after != before {
		t.Fatalf("a re-AUTH on an authenticated connection moved the refused-login counters from %v to %v", before, after)
	}
}
