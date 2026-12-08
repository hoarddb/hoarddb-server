package cli

import (
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/transport"
)

// TestAuthErrorMessagesNameTheFix: a refusal's text says what the user does next, not only that
// it happened.
func TestAuthErrorMessagesNameTheFix(t *testing.T) {
	for _, reason := range []transport.AuthFailReason{transport.AuthFailProtocolMismatch, transport.AuthFailAlreadyAuthed} {
		msg := (&AuthError{Reason: reason}).Error()
		if msg == "" || msg == "authentication failed" || !strings.Contains(msg, reason.String()) {
			t.Errorf("%s error message is not actionable: %q", reason, msg)
		}
	}
}

// TestRetiredTokenReasonsPrintAsUnknown: reasons 2 to 4 named login tokens; no server sends them,
// so the CLI gives them no name and no advice.
func TestRetiredTokenReasonsPrintAsUnknown(t *testing.T) {
	for reason := transport.AuthFailReason(2); reason <= 4; reason++ {
		if msg := (&AuthError{Reason: reason}).Error(); strings.Contains(strings.ToLower(msg), "token") {
			t.Errorf("reason %d still mentions a token: %q", reason, msg)
		}
	}
}

// TestRateLimitedAuthErrorShowsServerMessage is the CLI half of the rate-limit fix:
// RATE_LIMITED has two server causes (a busy derivation gate that checked no
// password, and the per-IP ledger) with different remedies, so the CLI must
// print the server's explanation instead of a fixed "too many attempts".
func TestRateLimitedAuthErrorShowsServerMessage(t *testing.T) {
	serverMessage := "password was not checked: the server waited 5s for a free password-hashing slot"
	msg := (&AuthError{Reason: transport.AuthFailRateLimited, Message: serverMessage}).Error()
	if !strings.Contains(msg, serverMessage) || !strings.Contains(msg, "RATE_LIMITED") {
		t.Fatalf("RATE_LIMITED error %q does not carry the reason and the server's message %q", msg, serverMessage)
	}
	if bare := (&AuthError{Reason: transport.AuthFailRateLimited}).Error(); !strings.Contains(bare, "not a credential failure") {
		t.Fatalf("RATE_LIMITED error without a server message lost its fallback text: %q", bare)
	}
}
