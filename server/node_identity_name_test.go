package server

import (
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/transport"
)

// BUG-0172 and BUG-1053 on a one-member cluster (cluster-always-on spec 7.3, step A3). NodeUser is
// the name a node presents to its peers. An account with the same name blurs audit attribution, so
// no path may create one, and no login may use one. The path that refuses the creation is the
// cluster's own command validation (server/cluster/fsm_users.go), and the path that refuses the
// login is the exchange (server/auth_exchange.go): both stay after A4.

// TestCreateUserRefusesTheNodeIdentityName: creating a user over the ring's admin command names
// the reserved name and the fix, and leaves the cluster's table without the account.
func TestCreateUserRefusesTheNodeIdentityName(t *testing.T) {
	qs, root := clusterUsersServer(t)
	refusal := clusterRefusal(t, root, u1Create(t, NodeUser, "node-identity-password-1", u1DropSeq(t, root)), cluster.CodeReservedName)
	for _, want := range []string{NodeUser, "no account may take it", "another name"} {
		if !strings.Contains(refusal, want) {
			t.Errorf("refusal %q does not contain %q", refusal, want)
		}
	}
	if _, ok := qs.ringNode.Users().User(NodeUser); ok {
		t.Fatalf("a refused create reached the cluster's table as %q", NodeUser)
	}
	if _, ok := qs.core.auth.UserInfo(NodeUser); ok {
		t.Fatalf("a refused create stored %q", NodeUser)
	}
}

// TestExchangeRefusesAClientFirstNamingTheNodeIdentity is BUG-1053: the login exchange is what
// makes the reservation usable. A client-first that names NodeUser is refused like an unknown name,
// before any exchange state exists, so a record holding the account cannot log in on the driver
// port.
func TestExchangeRefusesAClientFirstNamingTheNodeIdentity(t *testing.T) {
	const password = "a node-identity account's password"
	qs, _ := clusterUsersServer(t)
	key, kid, err := qs.ringNode.PasswordKey()
	if err != nil {
		t.Fatalf("the cluster's password key: %v", err)
	}
	// The credential is real, which is what would make the account log in: only the name is
	// reserved. A store written before the reservation holds exactly this shape.
	installTestClusterRecord(t, qs.core.auth, clusterRecord(NodeUser, password, key, kid, 9))

	c := dialTCPServer(t, qs.tcpListener.Addr().String())
	attempt := c.sendFirst(NodeUser, newTestNonce(t))
	if attempt.reply.Opcode == wireOpAuthChallenge {
		reply := c.sendFinal(attempt.clientFinal(attempt.keysFor(t, password)))
		t.Fatalf("client-first naming %q was challenged and its proof answered %s, want AUTH_FAIL at client-first",
			NodeUser, reply.Opcode)
	}
	requireRefusal(t, "client-first naming the node identity", attempt.reply, uint8(transport.AuthFailCredentials), credentialsRefusal)
	requireNotLoggedIn(t, c)

	// The refusal happens before any exchange state is created: the same connection can still log
	// in as a real account.
	if next := c.sendFirst("admin", newTestNonce(t)); next.reply.Opcode != wireOpAuthChallenge {
		t.Fatalf("a later client-first on the refused connection answered %s, want AUTH_CHALLENGE: the refusal consumed the connection's one exchange", next.reply.Opcode)
	}
}
