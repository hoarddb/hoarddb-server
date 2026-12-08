package transport

import (
	"bufio"
	"bytes"
	"context"
	"io"
	"log/slog"
	"testing"
)

// TestAuthFrameSuccessSettlesUntouched pins that a password login does not
// touch the per-IP ledger: the effect serveAuthFrame reports for an AUTH_OK is
// "untouched", never a clear (BUG-1020).
func TestAuthFrameSuccessSettlesUntouched(t *testing.T) {
	sess := &Session{}
	var reported []authLedgerEffect
	err := serveAuthFrame(context.Background(), authFrameRequest{
		Session: sess,
		Frame:   NewFrame(OpAuth, []byte("good")),
		Writer:  &bytes.Buffer{},
		Handler: func(ctx context.Context, frame *Frame) (*Frame, error) {
			sess.SetIdentity(Identity{Username: "alice"})
			return NewFrameWithID(OpAuthOK, frame.RequestID, nil), nil
		},
		Log:    slog.New(slog.NewTextHandler(io.Discard, nil)),
		Record: func(effect authLedgerEffect) { reported = append(reported, effect) },
	})
	if err != nil {
		t.Fatalf("serveAuthFrame: %v", err)
	}
	if len(reported) != 1 || reported[0] != authLedgerUntouched {
		t.Fatalf("a password success reported ledger effects %v; want exactly [authLedgerUntouched] (%d)",
			reported, authLedgerUntouched)
	}
}

// TestPasswordLoginDoesNotClearTheAddressCount drives the whole listener: an
// address that fails, logs in once, and fails again keeps one running count,
// so the limit fires on the failures alone.
func TestPasswordLoginDoesNotClearTheAddressCount(t *testing.T) {
	handler := &outcomeAuthHandler{}
	ln := startTestTCPListener(t, testTCPConfig(TCPConfig{AuthMaxFails: ledgerTestMaxFails}), handler.handle, nil)
	addr := ln.Addr().String()

	counted := 0
	authOnNewConnection := func(payload string, wantCount int) {
		t.Helper()
		conn := dialTestTCP(t, addr)
		defer func() { _ = conn.Close() }()
		authOn(t, conn, bufio.NewReader(conn), payload)
		if wantCount >= 0 {
			awaitLedgerCount(t, ln, conn, wantCount)
		}
	}
	for round := 0; round < ledgerTestMaxFails-1; round++ {
		counted++
		authOnNewConnection("bad", counted)
		authOnNewConnection("good", counted)
	}
	counted++
	authOnNewConnection("bad", counted)

	before := handler.calls.Load()
	authOnNewConnection("good", -1)
	if handler.calls.Load() != before {
		t.Fatalf("after %d failures spread between successful logins the next AUTH reached the handler; "+
			"the ledger should have refused the address", ledgerTestMaxFails)
	}
}

// TestLedgerCountsAnIPv6AddressByItsSlash64 pins that addresses in one /64
// share a count, and that IPv4 addresses stay counted one by one.
func TestLedgerCountsAnIPv6AddressByItsSlash64(t *testing.T) {
	cases := []struct {
		name      string
		failedAs  []string
		probe     string
		wantCount int
	}{
		{"ipv6 same /64", []string{"2001:db8:1:2::1", "2001:db8:1:2:aaaa:bbbb:cccc:dddd", "2001:db8:1:2::3"}, "2001:db8:1:2:ffff::9", 3},
		{"ipv6 other /64", []string{"2001:db8:1:2::1", "2001:db8:1:3::1"}, "2001:db8:1:4::1", 0},
		{"ipv4 each address", []string{"192.0.2.1", "192.0.2.2"}, "192.0.2.3", 0},
		{"ipv4 same address", []string{"192.0.2.1", "192.0.2.1"}, "192.0.2.1", 2},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ledger := newAuthAttemptLimiter(20)
			for _, host := range tc.failedAs {
				if admission, err := ledger.beforeAuth(context.Background(), host); err != nil || admission.refused {
					t.Fatalf("beforeAuth(%s) = %+v, %v; want admitted", host, admission, err)
				}
				ledger.settle(host, authLedgerCount)
			}
			admission, err := ledger.beforeAuth(context.Background(), tc.probe)
			if err != nil {
				t.Fatalf("beforeAuth(%s): %v", tc.probe, err)
			}
			if admission.failures != tc.wantCount {
				t.Fatalf("%s sees %d failures after failures from %v; want %d",
					tc.probe, admission.failures, tc.failedAs, tc.wantCount)
			}
		})
	}
}
