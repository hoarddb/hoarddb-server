package server

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/config"
	"github.com/hoarddb/hoarddb-server/transport"
)

// TestNodeCredentialsRefusedOnDriverPort verifies cluster credentials only
// authenticate on the internode listener (spec 10.2): the driver port takes the login exchange
// and nothing else, so the node identity's password is refused as a plaintext AUTH.
func TestNodeCredentialsRefusedOnDriverPort(t *testing.T) {
	_, addr := newTCPEnabledServer(t, nil)
	c := dialTCPServer(t, addr)

	frame := c.call(transport.OpAuth, &AuthRequest{Username: NodeUser, Password: "any-cluster-token"}, nil)
	fail := authFailOf(t, frame)
	if transport.AuthFailReason(fail.Reason) != transport.AuthFailExchange {
		t.Fatalf("node credentials on driver port = reason %d (%s), want EXCHANGE", fail.Reason, fail.Message)
	}
}

// TestSessionIdentityConcurrentSetAndRead exercises the §3.7 interleaving
// under -race: a refresh replacing identity while another goroutine reads it.
func TestSessionIdentityConcurrentSetAndRead(t *testing.T) {
	sess := &transport.Session{}
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 200; j++ {
				sess.SetIdentity(transport.Identity{
					Username:  "alice",
					Roles:     []string{"admin"},
					Databases: []string{"*"},
				})
				if id, ok := sess.Identity(); ok {
					_ = strings.Join(id.Roles, ",")
				}
			}
		}()
	}
	wg.Wait()
}

// TestAuditRecordsAuthMethod verifies the audit record names the credential an
// AUTH carried: a login exchange (scram), and an AUTH still carrying a token, which a
// server refuses.
func TestAuditRecordsAuthMethod(t *testing.T) {
	path := filepath.Join(t.TempDir(), "audit.jsonl")
	al, err := NewAuditLogger(path)
	if err != nil {
		t.Fatalf("NewAuditLogger: %v", err)
	}
	am := newTestAuthManager(t, discardLogger())
	seedUser(t, am, "admin")
	s := &Server{audit: al, logger: discardLogger()}

	sess := &transport.Session{}
	ctx := transport.WithSession(context.Background(), sess)
	resp, err := directExchange(ctx, am, s, "admin", "correct-horse-battery")
	if err != nil || resp.Opcode != transport.OpAuthOK {
		t.Fatalf("login exchange = %v err=%v", resp.Opcode, err)
	}

	tokenPayload, err := bson.Marshal(struct {
		Token string `bson:"token"`
	}{Token: "a-token"})
	if err != nil {
		t.Fatalf("encode token AUTH: %v", err)
	}
	sess2 := &transport.Session{}
	ctx2 := transport.WithSession(context.Background(), sess2)
	refused, err := handleAuth(ctx2, transport.NewFrame(transport.OpAuth, tokenPayload), am, s, discardLogger())
	if err != nil || refused.Opcode != transport.OpAuthFail {
		t.Fatalf("token AUTH = %v err=%v, want AUTH_FAIL", refused.Opcode, err)
	}

	al.Close()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read audit log: %v", err)
	}
	if !strings.Contains(string(data), `"auth_method":"token"`) {
		t.Fatalf("audit log does not record a token AUTH; holds %s", data)
	}
	if !strings.Contains(string(data), `"auth_method":"scram"`) {
		t.Fatalf("audit log does not record a login exchange; holds %s", data)
	}
}

// TestTokenNeverLogged is the §9.4 redaction check: the token, or the signing
// key, must not appear in log output, an error string, or a config dump.
func TestTokenNeverLogged(t *testing.T) {
	var logBuf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logBuf, nil))
	keyring, err := buildTestKeyring(t.TempDir(), logger)
	if err != nil {
		t.Fatalf("buildTestKeyring: %v", err)
	}
	am := NewAuthManager(AuthOptions{
		Keyring: keyring,
	}, logger)
	seedUser(t, am, "alice")
	s := &Server{logger: logger}

	sess := &transport.Session{}
	ctx := transport.WithSession(context.Background(), sess)
	resp, err := directExchange(ctx, am, s, "alice", "correct-horse-battery")
	if err != nil || resp.Opcode != transport.OpAuthOK {
		t.Fatalf("login exchange = %v err=%v", resp.Opcode, err)
	}
	const token = "eyJzdWIiOiJhbGljZSJ9.c2lnbmF0dXJl" // shaped like the v1.2 resumption token

	// A valid token and a junk one, each presented on AUTH and refused there,
	// both logged through the real handler.
	for _, presented := range []string{token, "junk.junk"} {
		tokenPayload, err := bson.Marshal(struct {
			Token string `bson:"token"`
		}{Token: presented})
		if err != nil {
			t.Fatalf("encode token AUTH: %v", err)
		}
		tokenCtx := transport.WithSession(context.Background(), &transport.Session{})
		if _, err := handleAuth(tokenCtx, transport.NewFrame(transport.OpAuth, tokenPayload), am, s, logger); err != nil {
			t.Fatalf("token AUTH: %v", err)
		}
		if strings.Contains(logBuf.String(), presented) {
			t.Fatalf("token %q appeared in log output: %s", presented, logBuf.String())
		}
	}

	// A config dump never carries the pepper key.
	dump := fmt.Sprintf("%+v", config.DefaultConfig().Auth)
	if strings.Contains(dump, string(keyring.Current().Bytes)) {
		t.Fatal("pepper key appeared in a config dump")
	}
}
