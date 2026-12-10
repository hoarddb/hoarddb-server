package server

import (
	"context"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster/wire"
	"github.com/hoarddb/hoarddb-server/transport"
)

// The RU-4 acceptance tests of the ring authorizer (RU-4 note, tests A1 and
// A2). The two classes are declared here, as in cluster/wire/ru4_admin_test.go, so the test does not
// depend on the stub.
const (
	ru4ClassUpgradeStatus wire.RingClass = 0xFC
	ru4ClassFinalize      wire.RingClass = 0xFD
)

// TestFinalizeIsRootOnlyAndStatusUpgradeNeedsClusterManager (A1, D3 and D5): finalize is allowed to
// root@* and to nobody else, cluster-manager@* included; upgrade_status to root@* and
// cluster-manager@*; a grant on one database never allows either, whether the ask names a database
// or not; no session, no grants and a session on the internode listener are refused. A denial of
// finalize names the role root and one of upgrade_status the role cluster-manager. Against: the
// default deny of a class no table knows (root is refused as well).
func TestFinalizeIsRootOnlyAndStatusUpgradeNeedsClusterManager(t *testing.T) {
	authz := newTestServer(t).RingAuthorizer()
	type who struct {
		name   string
		ctx    context.Context
		status bool
		final  bool
	}
	cases := []who{
		{"root", u70Ctx(transport.ScopedGrant{Role: roleRoot, DB: "*"}), true, true},
		{"cluster-manager", u70Ctx(transport.ScopedGrant{Role: roleClusterManager, DB: "*"}), true, false},
		{"root on one database", u70Ctx(transport.ScopedGrant{Role: roleRoot, DB: "app"}), false, false},
		{"cluster-manager on one database", u70Ctx(transport.ScopedGrant{Role: roleClusterManager, DB: "app"}), false, false},
		{"db-manager", u70Ctx(transport.ScopedGrant{Role: roleDBManager, DB: "*"}), false, false},
		{"user-manager", u70Ctx(transport.ScopedGrant{Role: roleUserManager, DB: "*"}), false, false},
		{"writer", u70Ctx(transport.ScopedGrant{Role: roleWriter, DB: "*"}), false, false},
		{"reader", u70Ctx(transport.ScopedGrant{Role: roleReader, DB: "*"}), false, false},
		{"backup-operator", u70Ctx(transport.ScopedGrant{Role: roleBackupOperator, DB: "*"}), false, false},
		{"no grants", u70Ctx(), false, false},
		{"no session", context.Background(), false, false},
	}
	for _, tc := range cases {
		for _, database := range []string{"", "app"} {
			for class, allow := range map[wire.RingClass]bool{ru4ClassUpgradeStatus: tc.status, ru4ClassFinalize: tc.final} {
				err := authz.Authorize(tc.ctx, wire.RingAccess{Database: database, Class: class})
				if (err == nil) != allow {
					t.Errorf("%s, class 0x%02x, database %q: Authorize returned %v, allow=%v", tc.name, class, database, err, allow)
				}
			}
		}
	}
	peer := &transport.Session{Peer: true}
	peer.SetIdentity(transport.Identity{Username: NodeUser, Grants: []transport.ScopedGrant{{Role: roleRoot, DB: "*"}}})
	for _, class := range []wire.RingClass{ru4ClassUpgradeStatus, ru4ClassFinalize} {
		if err := authz.Authorize(transport.WithSession(context.Background(), peer), wire.RingAccess{Class: class}); err == nil {
			t.Errorf("class 0x%02x: a session on the internode listener was authorized", class)
		}
	}
	reader := u70Ctx(transport.ScopedGrant{Role: roleReader, DB: "*"})
	if err := authz.Authorize(reader, wire.RingAccess{Class: ru4ClassFinalize}); err == nil || !strings.Contains(err.Error(), `"root"`) {
		t.Errorf("the denial of finalize %v does not name the role root", err)
	}
	if err := authz.Authorize(reader, wire.RingAccess{Class: ru4ClassUpgradeStatus}); err == nil || !strings.Contains(err.Error(), ActionClusterAdmin.String()) {
		t.Errorf("the denial of upgrade_status %v does not name the role %s", err, ActionClusterAdmin.String())
	}
}

// TestTheUpgradeClassesStandForNoLegacyOpcode (A2, guard): the two classes are ring-only statements,
// ruled by the ring table itself. No legacy opcode backs them, and the numbers 0xFC and 0xFD are no transport
// opcode with a rule, so no audit line can read one as the other. The build keeps this true.
func TestTheUpgradeClassesStandForNoLegacyOpcode(t *testing.T) {
	for _, class := range []wire.RingClass{ru4ClassUpgradeStatus, ru4ClassFinalize} {
		if op, ok := ringLegacyOpcode[class]; ok {
			t.Errorf("class 0x%02x stands for the legacy opcode %s: a ring-only statement may not extend the legacy table", class, op)
		}
		if _, ok := opRules[transport.Opcode(class)]; ok {
			t.Errorf("class 0x%02x is also a transport opcode with an authorization rule", class)
		}
	}
}
