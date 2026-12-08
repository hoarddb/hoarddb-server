package server

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/hex"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/authscram"
	"github.com/hoarddb/hoarddb-server/transport"
)

// TestExchangeLogsNoKeyOrProof: no key, proof or password of a login, right or
// wrong, appears in a log line, an audit entry or the text of a refusal. Break: log the proof, or
// put it in a refusal; red.
func TestExchangeLogsNoKeyOrProof(t *testing.T) {
	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	auditPath := filepath.Join(t.TempDir(), "audit.jsonl")
	audit, err := NewAuditLogger(auditPath)
	if err != nil {
		t.Fatalf("NewAuditLogger: %v", err)
	}
	am := newTestAuthManager(t, logger)
	seedUser(t, am, "alice")
	s := &Server{auth: am, logger: logger, audit: audit}

	var secrets, replies []string
	for _, password := range []string{"correct-horse-battery", "a-wrong-password-guess"} {
		ctx := transport.WithSession(context.Background(), &transport.Session{})
		clientNonce := newTestNonce(t)
		clientFirst, err := authscram.EncodeClientFirst("alice", clientNonce)
		if err != nil {
			t.Fatalf("EncodeClientFirst: %v", err)
		}
		first, err := bson.Marshal(AuthRequest{Mechanism: authscram.Mechanism, Message: clientFirst})
		if err != nil {
			t.Fatalf("encode client-first: %v", err)
		}
		challengeFrame, err := handleAuth(ctx, transport.NewFrame(transport.OpAuth, first), am, s, logger)
		if err != nil || challengeFrame.Opcode != transport.OpAuthChallenge {
			t.Fatalf("client-first answered %v (%v), want AUTH_CHALLENGE", challengeFrame.Opcode, err)
		}
		var challenge AuthChallenge
		if err := bson.Unmarshal(challengeFrame.Payload, &challenge); err != nil {
			t.Fatalf("decode the challenge: %v", err)
		}
		serverFirst, err := authscram.ParseServerFirst([]byte(challenge.Message), clientNonce)
		if err != nil {
			t.Fatalf("ParseServerFirst: %v", err)
		}
		keys, err := authscram.Derive([]byte(password), serverFirst.Salt, serverFirst.Params)
		if err != nil {
			t.Fatalf("Derive: %v", err)
		}
		authMessage := authscram.AuthMessage([]byte(strings.TrimPrefix(clientFirst, "n,,")), []byte(challenge.Message), serverFirst.Nonce)
		proof := authscram.Proof(keys.ClientKey, keys.StoredKey, authMessage)
		clientFinal := authscram.EncodeClientFinal(serverFirst.Nonce, proof)
		final, err := bson.Marshal(AuthProof{Message: clientFinal})
		if err != nil {
			t.Fatalf("encode client-final: %v", err)
		}
		reply, err := handleAuthProof(ctx, transport.NewFrame(transport.OpAuthProof, final), s)
		if err != nil {
			t.Fatalf("handleAuthProof: %v", err)
		}
		replies = append(replies, string(reply.Payload))

		secrets = append(secrets, password, clientFinal)
		for _, secret := range [][authscram.KeyLen]byte{keys.ClientKey, keys.StoredKey, keys.ServerKey, proof} {
			secrets = append(secrets, hex.EncodeToString(secret[:]), base64.StdEncoding.EncodeToString(secret[:]),
				base64.RawStdEncoding.EncodeToString(secret[:]), string(secret[:]))
		}
	}
	audit.Close()
	auditEntries, err := os.ReadFile(auditPath)
	if err != nil {
		t.Fatalf("reading the audit log: %v", err)
	}
	if !strings.Contains(string(auditEntries), `"auth_method":"scram"`) {
		t.Fatalf("the audit log holds no scram login; the check below would prove nothing: %s", auditEntries)
	}
	for _, secret := range secrets {
		for place, text := range map[string]string{"the log": logs.String(), "the audit log": string(auditEntries), "a reply": strings.Join(replies, "\n")} {
			if strings.Contains(text, secret) {
				t.Errorf("%s carries a key, proof or password (%q)", place, secret)
			}
		}
	}
}
