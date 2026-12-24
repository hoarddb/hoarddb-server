package server

import (
	"context"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster/wire"
	"github.com/hoarddb/hoarddb-server/transport"
)

// TestRingDumpSnapshotClassNeedsAReadGrant: RingClassDumpSnapshot is granted to every role that
// reads on the database, denied to roles that do not read, and denied with no session or grant.
func TestRingDumpSnapshotClassNeedsAReadGrant(t *testing.T) {
	authz := newTestServer(t).RingAuthorizer()
	allowed := []struct {
		name string
		ctx  context.Context
	}{
		{"reader", u70Ctx(transport.ScopedGrant{Role: roleReader, DB: "app"})},
		{"writer", u70Ctx(transport.ScopedGrant{Role: roleWriter, DB: "app"})},
		{"db-manager", u70Ctx(transport.ScopedGrant{Role: roleDBManager, DB: "app"})},
		{"root", u70Ctx(transport.ScopedGrant{Role: roleRoot, DB: "app"})},
		{"backup-operator", u70Ctx(transport.ScopedGrant{Role: roleBackupOperator, DB: "app"})},
		{"reader on a global grant", u70Ctx(transport.ScopedGrant{Role: roleReader, DB: "*"})},
	}
	for _, tc := range allowed {
		for _, database := range []string{"", "app"} {
			if err := authz.Authorize(tc.ctx, wire.RingAccess{Database: database, Class: wire.RingClassDumpSnapshot}); err != nil {
				t.Errorf("%s, database %q: dump snapshot was denied: %v", tc.name, database, err)
			}
		}
	}
	denied := []struct {
		name string
		ctx  context.Context
	}{
		{"no session", context.Background()},
		{"no grants", u70Ctx()},
		{"reader on another database", u70Ctx(transport.ScopedGrant{Role: roleReader, DB: "other"})},
		{"user-manager", u70Ctx(transport.ScopedGrant{Role: roleUserManager, DB: "*"})},
		{"cluster-manager", u70Ctx(transport.ScopedGrant{Role: roleClusterManager, DB: "*"})},
		{"restore-operator", u70Ctx(transport.ScopedGrant{Role: roleRestoreOperator, DB: "*"})},
	}
	for _, tc := range denied {
		database := "app"
		if tc.name == "reader on another database" {
			if err := authz.Authorize(tc.ctx, wire.RingAccess{Class: wire.RingClassDumpSnapshot}); err != nil {
				t.Errorf("%s: the class-only ask was denied: %v", tc.name, err)
			}
		} else {
			for _, database := range []string{"", "app"} {
				if err := authz.Authorize(tc.ctx, wire.RingAccess{Database: database, Class: wire.RingClassDumpSnapshot}); err == nil {
					t.Errorf("%s, database %q: dump snapshot was allowed; want PERMISSION_DENIED", tc.name, database)
				}
			}
			continue
		}
		if err := authz.Authorize(tc.ctx, wire.RingAccess{Database: database, Class: wire.RingClassDumpSnapshot}); err == nil {
			t.Errorf("%s, database %q: dump snapshot was allowed; want PERMISSION_DENIED", tc.name, database)
		}
	}
}
