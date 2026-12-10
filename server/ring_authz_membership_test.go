package server

import (
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
	"github.com/hoarddb/hoarddb-server/transport"
)

// TestRingAuthzMembershipThroughTheRunningServer: [GUARD on the real server a root user and a
// cluster-manager user are authorized and reach the membership verbs (a cluster has them; the
// node's own answer judges the command); every other user, a reader, a db-manager and one with no
// grants, gets one PERMISSION_DENIED text that names no node and no setting].
func TestRingAuthzMembershipThroughTheRunningServer(t *testing.T) {
	qs, _, root := ringComposeServer(t)
	commands := []wire.RingAdminRequest{
		{Cmd: wire.AdminJoin, NodeID: "node-b", DataAddr: "node-b.example:4433"},
		{Cmd: wire.AdminPromote, NodeID: "node-b"},
		{Cmd: wire.AdminLeave, NodeID: "node-b"},
		{Cmd: wire.AdminRemoveNode, NodeID: "node-b"},
		{Cmd: wire.AdminReplaceNode, NodeID: "node-b", DataAddr: "node-b.example:4433"},
	}
	// A cluster member has the membership verbs; an authorized principal reaches them and is judged
	// by the command (a join without --key-id, a node that has not joined), never refused by the
	// authorization gate the low-privilege sessions below meet.
	manager := ringAdminUser(t, qs, "clustermgr", Grant{Role: roleClusterManager, DB: "*"})
	for name, client := range map[string]*tcpServerClient{"root": root, "cluster-manager": manager} {
		for _, req := range commands {
			frame := ringAdminFrame(t, client, req)
			if frame.Opcode != transport.OpError {
				continue
			}
			refusal, err := wire.DecodeRingError(frame.Payload)
			if err != nil {
				t.Fatalf("%s, %s: decoding the refusal: %v", name, req.Cmd, err)
			}
			if refusal.Code == cluster.CodePermissionDenied {
				t.Errorf("%s, %s was denied to an authorized principal: %q", name, req.Cmd, refusal.Message)
			}
		}
	}
	denied := map[string]*tcpServerClient{
		"cluster-manager@db": ringAdminUser(t, qs, "cmdb", Grant{Role: roleClusterManager, DB: ringComposeDB}),
		"root@db":            ringAdminUser(t, qs, "rootdb", Grant{Role: roleRoot, DB: ringComposeDB}),
		"nobody":             ringAdminUser(t, qs, "nobody"),
		"reader":             ringAdminUser(t, qs, "reader", Grant{Role: roleReader, DB: ringComposeDB}),
		"db-manager":         ringAdminUser(t, qs, "dbmgr", Grant{Role: roleDBManager, DB: "*"}),
	}
	var first string
	for name, client := range denied {
		for _, req := range commands {
			refusal := ringAdminRefusal(t, ringAdminFrame(t, client, req), cluster.CodePermissionDenied)
			if first == "" {
				first = refusal.Message
			}
			if refusal.Message != first {
				t.Errorf("%s, %s: denial %q differs from %q", name, req.Cmd, refusal.Message, first)
			}
			for _, leak := range []string{"node-b", "cluster.enabled", "allow_membership"} {
				if strings.Contains(refusal.Message, leak) {
					t.Errorf("%s, %s: the denial names %q: %s", name, req.Cmd, leak, refusal.Message)
				}
			}
		}
	}
}
