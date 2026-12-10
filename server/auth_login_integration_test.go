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

// TestAuthOKReportsTheConfiguredPasswordMinimum (BUG-0493): the server never
// sees a new user's plaintext, so it tells every authenticated client its
// configured minimum on AUTH_OK as the int32 field password_min_length.
func TestAuthOKReportsTheConfiguredPasswordMinimum(t *testing.T) {
	// A cluster member's first administrator is proposed with the root task, which refuses a
	// password below the minimum rather than storing one, so the seed is above 16 characters.
	const password = "administrator-password-16"
	cfg := config.DefaultConfig()
	cfg.Storage.DataDir = t.TempDir()
	cfg.Auth.PasswordMinLength = 16
	cfg.Metrics.Enabled, cfg.Audit.Enabled = false, false
	ports := enableClusterForTest(t, cfg)
	qs, err := NewService(cfg, discardLogger())
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	qs.driverListener, qs.internodeListener = ports.driver, ports.internode
	if err := qs.BootstrapUsers("admin", password, true, "HOARDDB_ROOT_PASSWORD"); err != nil {
		t.Fatalf("proposing the cluster's first administrator: %v", err)
	}
	if err := qs.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() {
		if err := qs.Stop(); err != nil {
			t.Errorf("stopping the node: %v", err)
		}
	})
	awaitClusterRoot(t, qs, "admin")

	frame := dialTCPServer(t, qs.tcpListener.Addr().String()).exchangeFrame("admin", password)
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
