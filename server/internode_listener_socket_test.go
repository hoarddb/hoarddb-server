package server

import (
	"context"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/transport"
)

// The handler-level tests in internode_listener_authz_test.go fabricate a
// peer-flagged session. These drive a real internode listener on a real
// three-node cluster, so the listener, the transport's auth gate and the
// server's AUTH handler are all in the path (the owed behavioural
// test).

// dialInternodeUnauthenticated opens a TLS connection to a node's internode
// listener and sends nothing. The caller sends its own AUTH.
func dialInternodeUnauthenticated(t *testing.T, tc *testCluster, index int) *transport.DriverClient {
	t.Helper()
	addr := tc.ports[index].internodeAddr
	tlsCfg, err := transport.MakeClientTLSConfig("", "", transport.TrustPolicy{Insecure: &transport.InsecureTrust{Reason: "server test client on the internode listener"}}, addr)
	if err != nil {
		t.Fatalf("client TLS config for %s: %v", addr, err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	client, err := transport.NewDriverClient(ctx, addr, tlsCfg)
	if err != nil {
		t.Fatalf("dial the internode listener %s: %v", addr, err)
	}
	t.Cleanup(func() { _ = client.Close() })
	return client
}

// sendOnInternode sends one frame on an internode connection and returns the
// answer.
func sendOnInternode(t *testing.T, client *transport.DriverClient, op transport.Opcode, request any) *transport.Frame {
	t.Helper()
	payload, err := bson.Marshal(request)
	if err != nil {
		t.Fatalf("marshal %s: %v", op, err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	answer, err := client.SendRequest(ctx, op, payload)
	if err != nil {
		t.Fatalf("send %s on the internode listener: %v", op, err)
	}
	return answer
}

// TestInternodeListenerStillAdmitsAMemberOverTheSocket: the node identity
// with the cluster token authenticates and is exempt from the user gate; the
// node identity with a wrong token does not.
func TestInternodeListenerStillAdmitsAMemberOverTheSocket(t *testing.T) {
	tc := newTestCluster(t, 3, 1)
	defer tc.stop()

	wrong := dialInternodeUnauthenticated(t, tc, 0)
	wrongAnswer := sendOnInternode(t, wrong, transport.OpAuth, AuthRequest{Username: NodeUser, Password: "not-the-cluster-token"})
	if wrongAnswer.Opcode != transport.OpAuthFail {
		t.Fatalf("the node identity with a wrong cluster token answered %s, want AUTH_FAIL", wrongAnswer.Opcode)
	}

	member := dialInternodeUnauthenticated(t, tc, 0)
	memberAnswer := sendOnInternode(t, member, transport.OpAuth, AuthRequest{Username: NodeUser, Password: tc.token})
	if memberAnswer.Opcode != transport.OpAuthOK {
		t.Fatalf("the node identity with the cluster token answered %s, want AUTH_OK: a member can no longer join", memberAnswer.Opcode)
	}
	// A member's session is exempt from the user gate for the opcode a member
	// sends as itself, MIGRATE, and for no client opcode.
	create := sendOnInternode(t, member, transport.OpCreateDB, CreateDatabaseRequest{Name: "bymember"})
	if create.Opcode != transport.OpError || decodeErrorCode(t, create.Payload) != int(transport.ErrPermissionDenied) {
		t.Fatalf("a raw CREATE_DB on a member's internode session answered %s %s, want PERMISSION_DENIED", create.Opcode, string(create.Payload))
	}
	migrate := sendOnInternode(t, member, transport.OpMigrate, MigrateRequest{Database: "nosuchdb", Bucket: "nosuchbucket"})
	if migrate.Opcode == transport.OpError && decodeErrorCode(t, migrate.Payload) == int(transport.ErrPermissionDenied) {
		t.Fatalf("MIGRATE on a member's internode session was refused by the gate: %s", string(migrate.Payload))
	}

	// Once a member, a user's credentials still cannot replace the identity.
	swap := sendOnInternode(t, member, transport.OpAuth, AuthRequest{Username: testRootUser, Password: testRootPassword})
	if swap.Opcode != transport.OpAuthFail {
		t.Fatalf("a user AUTH on an authenticated member session answered %s, want AUTH_FAIL", swap.Opcode)
	}
}
