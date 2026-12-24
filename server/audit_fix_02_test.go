package server

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
	"github.com/hoarddb/hoarddb-server/config"
)

// TestAuditFix02ARefusedUserCommandIsRecorded: a user command the cluster or the grantor
// ceiling refuses leaves an audit line naming the actor and the target.
func TestAuditFix02ARefusedUserCommandIsRecorded(t *testing.T) {
	auditPath := filepath.Join(t.TempDir(), "audit.jsonl")
	qs, addr := newTCPEnabledServer(t, func(cfg *config.Config) {
		cfg.Audit.Enabled = true
		cfg.Audit.Output = auditPath
	})
	root := dialTCPServer(t, addr)
	root.login()
	ringAdminUser(t, qs, "target")
	manager := ringAdminUser(t, qs, "manager", Grant{Role: roleUserManager, DB: "*"})
	ringAdminRefusal(t, u1Frame(t, manager, wire.RingAdminRequest{Cmd: wire.AdminGrantRole,
		User: &wire.RingUserRequest{Name: "target", Grant: wire.RingUserGrant{Role: roleRoot, DB: "*"}}}), cluster.CodePermissionDenied)
	deadline := time.Now().Add(10 * time.Second)
	for {
		recorded, err := os.ReadFile(auditPath)
		if err != nil {
			t.Fatal(err)
		}
		text := string(recorded)
		if strings.Contains(text, `"event":"authz.denied"`) && strings.Contains(text, `"user":"manager"`) && strings.Contains(text, "user:target") {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("the audit log has no line for the refused change: %s", recorded)
		}
		time.Sleep(50 * time.Millisecond)
	}
}
