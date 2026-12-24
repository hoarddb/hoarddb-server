package server

import (
	"strings"
	"testing"
)

// TestAuditFix05DamagedRecordsAnswerTheUsualLoginRefusal: a record the node cannot use (a salt
// that does not decode, a password key this node does not hold) is answered to the client with
// the usual refusal, naming no account and no key, and the detail stays in the node's own log.
func TestAuditFix05DamagedRecordsAnswerTheUsualLoginRefusal(t *testing.T) {
	qs, addr := newTCPEnabledServer(t, nil)
	createTestUser(t, qs, "dora", "dora-password-1")
	createTestUser(t, qs, "emil", "emil-password-1")

	// A key id this node does not hold: refused at the proof.
	qs.core.auth.mu.Lock()
	qs.core.auth.users["emil"].Credentials.PepperKID = "0badc0de"
	qs.core.auth.mu.Unlock()
	c := dialTCPServer(t, addr)
	attempt := c.mustChallenge("emil")
	proofText := authFailText(t, c.sendFinal(attempt.clientFinal(attempt.keysFor(t, "emil-password-1"))))
	if !strings.Contains(proofText, credentialsRefusal) || strings.Contains(proofText, "emil") || strings.Contains(proofText, "0badc0de") {
		t.Errorf("the proof refusal for a record under another key was %q; want the usual refusal naming nothing", proofText)
	}

	// The key is a per-member condition: another member may hold it, so the reason stays one that
	// lets a client try the next member rather than ending its login.
	if !strings.HasPrefix(proofText, "reason INTERNAL:") {
		t.Errorf("the proof refusal for a record under another key was %q; want reason INTERNAL", proofText)
	}

	// A salt that is not base64: refused at client-first.
	qs.core.auth.mu.Lock()
	qs.core.auth.users["dora"].Credentials.Salt = "!!not base64!!"
	qs.core.auth.mu.Unlock()
	d := dialTCPServer(t, addr)
	reply := d.sendFirst("dora", newTestNonce(t))
	firstText := authFailText(t, reply.reply)
	if !strings.Contains(firstText, credentialsRefusal) || strings.Contains(firstText, "dora") {
		t.Errorf("the client-first refusal for a damaged salt was %q; want the usual refusal naming nothing", firstText)
	}
}
