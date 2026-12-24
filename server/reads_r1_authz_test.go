package server

import (
	"context"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster/wire"
	"github.com/hoarddb/hoarddb-server/transport"
)

// r1ClassAlterCluster is alter_cluster's class, declared here so the test does not depend on the wire
// constant it checks.
const r1ClassAlterCluster wire.RingClass = 0xFE

// TestAlterClusterNeedsClusterManagerOnEveryDatabase: alter_cluster is allowed to root@* and
// cluster-manager@* and to nobody else; a grant on one database never allows it, whether the ask names
// a database or not, and no session is refused. [BREAK: authorize the class with the per-database
// action]
func TestAlterClusterNeedsClusterManagerOnEveryDatabase(t *testing.T) {
	authz := newTestServer(t).RingAuthorizer()
	for _, tc := range []struct {
		name  string
		ctx   context.Context
		allow bool
	}{
		{"root", u70Ctx(transport.ScopedGrant{Role: roleRoot, DB: "*"}), true},
		{"cluster-manager", u70Ctx(transport.ScopedGrant{Role: roleClusterManager, DB: "*"}), true},
		{"cluster-manager on one database", u70Ctx(transport.ScopedGrant{Role: roleClusterManager, DB: "app"}), false},
		{"root on one database", u70Ctx(transport.ScopedGrant{Role: roleRoot, DB: "app"}), false},
		{"db-manager", u70Ctx(transport.ScopedGrant{Role: roleDBManager, DB: "*"}), false},
		{"writer", u70Ctx(transport.ScopedGrant{Role: roleWriter, DB: "*"}), false},
		{"reader", u70Ctx(transport.ScopedGrant{Role: roleReader, DB: "*"}), false},
		{"no grants", u70Ctx(), false},
		{"no session", context.Background(), false},
	} {
		for _, database := range []string{"", "app"} {
			err := authz.Authorize(tc.ctx, wire.RingAccess{Database: database, Class: r1ClassAlterCluster})
			if (err == nil) != tc.allow {
				t.Errorf("%s, database %q: Authorize(alter_cluster) returned %v, allow=%v", tc.name, database, err, tc.allow)
			}
		}
	}
}
