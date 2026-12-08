package server

import (
	"context"
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/config"
	"github.com/hoarddb/hoarddb-server/transport"
)

// TestHandleAuthSetsSessionIdentity verifies the server records identity
// through the context session (spec 3.7).
func TestHandleAuthSetsSessionIdentity(t *testing.T) {
	am := newTestAuthManager(t, discardLogger())
	seedUser(t, am, "admin")
	s := &Server{logger: discardLogger()}

	sess := &transport.Session{}
	ctx := transport.WithSession(context.Background(), sess)
	resp, err := directExchange(ctx, am, s, "admin", "correct-horse-battery")
	if err != nil {
		t.Fatalf("login exchange: %v", err)
	}
	if resp.Opcode != transport.OpAuthOK {
		t.Fatalf("exchange opcode = %s, want AUTH_OK", resp.Opcode)
	}
	id, ok := sess.Identity()
	if !ok || id.Username != "admin" {
		t.Fatalf("password identity = %+v ok=%v, want admin", id, ok)
	}
}

// TestLoginWithParallelismFourCredentialOnOneCPU is the end of the
// restart path: a root user seeded at GOMAXPROCS=4 must load and log in over
// AUTH on a node that sees one CPU. Argon2 runs its lanes as goroutines, so a
// parallelism-4 hash derives the same bytes on fewer Ps.
func TestLoginWithParallelismFourCredentialOnOneCPU(t *testing.T) {
	dir, _ := setupAuthDir(t)
	pinGOMAXPROCS(t, 4)
	if err := newPersistentManager(t, dir).BootstrapUser("admin", "test123", true); err != nil {
		t.Fatalf("seed at GOMAXPROCS=4: %v", err)
	}

	pinGOMAXPROCS(t, 1)
	am := newPersistentManager(t, dir)
	if _, err := am.LoadUsers(UsersFilePath(dir), nil); err != nil {
		t.Fatalf("LoadUsers at GOMAXPROCS=1: %v", err)
	}
	ctx := transport.WithSession(context.Background(), &transport.Session{})
	resp, err := directExchange(ctx, am, &Server{logger: discardLogger()}, "admin", "test123")
	if err != nil {
		t.Fatalf("login exchange: %v", err)
	}
	if resp.Opcode != transport.OpAuthOK {
		t.Fatalf("exchange at GOMAXPROCS=1 = %s, want AUTH_OK", resp.Opcode)
	}
}

// TestAuthOKReportsTheConfiguredPasswordMinimum (BUG-0493): the server never
// sees a new user's plaintext, so it tells every authenticated client its
// configured minimum on AUTH_OK as the int32 field password_min_length.
func TestAuthOKReportsTheConfiguredPasswordMinimum(t *testing.T) {
	_, addr := newTCPEnabledServer(t, func(cfg *config.Config) { cfg.Auth.PasswordMinLength = 16 })

	frame := dialTCPServer(t, addr).exchangeFrame("admin", "test123")
	if frame.Opcode != transport.OpAuthOK {
		t.Fatalf("exchange opcode = %s, want AUTH_OK", frame.Opcode)
	}
	requirePasswordMinimum(t, "AUTH_OK", frame.Payload, 16)
}

// requirePasswordMinimum fails unless payload carries password_min_length as
// an int32 equal to want.
func requirePasswordMinimum(t *testing.T, label string, payload []byte, want int32) {
	t.Helper()
	element, err := bson.Raw(payload).LookupErr("password_min_length")
	if err != nil {
		t.Fatalf("%s carries no password_min_length: %v", label, err)
	}
	got, ok := element.Int32OK()
	if !ok {
		t.Fatalf("%s password_min_length is BSON %s, want int32", label, element.Type)
	}
	if got != want {
		t.Fatalf("%s password_min_length = %d, want %d", label, got, want)
	}
}
