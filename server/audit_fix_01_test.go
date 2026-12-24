package server

import (
	"testing"

	"github.com/hoarddb/hoarddb-server/transport"
)

// TestAuditFix01OneDatabaseGrantDoesNotReadNodeWideListings: the node-wide user and node
// listings need the all-databases grant, the same as the ring commands that show them.
func TestAuditFix01OneDatabaseGrantDoesNotReadNodeWideListings(t *testing.T) {
	cases := []struct {
		op   transport.Opcode
		role string
	}{
		{transport.OpUserList, "user-manager"}, {transport.OpUserGet, "user-manager"},
		{transport.OpUserCreate, "user-manager"}, {transport.OpUserGrant, "user-manager"},
		{transport.OpListNodes, "cluster-manager"},
	}
	for _, tc := range cases {
		t.Run(tc.op.String(), func(t *testing.T) {
			rule := opRules[tc.op]
			resource, err := ruleResource(transport.NewFrame(tc.op, nil), rule)
			if err != nil {
				t.Fatalf("ruleResource: %v", err)
			}
			narrow := transport.Identity{Username: "narrow", Grants: []transport.ScopedGrant{{Role: tc.role, DB: "app"}}}
			if identityAllows(narrow, rule.Action, resource) {
				t.Errorf("%s was allowed to a %s grant on one database", tc.op, tc.role)
			}
			wide := transport.Identity{Username: "wide", Grants: []transport.ScopedGrant{{Role: tc.role, DB: "*"}}}
			if !identityAllows(wide, rule.Action, resource) {
				t.Errorf("%s was refused to %s@*", tc.op, tc.role)
			}
		})
	}
}
