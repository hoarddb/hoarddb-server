package server

import (
	"context"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/config"
	"github.com/hoarddb/hoarddb-server/ringclient"
)

// TestUnknownNameChallengeMatchesAClientCreatedAccount (final review F2, replaces M23): an unknown
// name is challenged exactly as an account a client created, and as the administrator the server
// derived, on a one-voter node and on a member. The comparison is with real accounts' challenges,
// the client-created one through ringclient, never with a derivation at the node's own
// configuration (M23 compared with that and passed while the property failed). The red run of
// this test, at the commit before the fix, set auth.argon2_iterations 4, auth.argon2_parallelism 2
// and auth.argon2_salt_length 32; those keys are refused at start now
// (config.TestRemovedTokenKeysRefusedAtStart), so no node can be configured into the mismatch.
// Break: challenge unknown names at anything but the clients' constants; red.
func TestUnknownNameChallengeMatchesAClientCreatedAccount(t *testing.T) {
	for _, member := range []bool{false, true} {
		t.Run(map[bool]string{false: "one-voter", true: "member"}[member], func(t *testing.T) {
			var edit func(cfg *config.Config)
			if member {
				edit = memberConfig(t, nil)
			}
			_, addr := newTCPEnabledServer(t, edit)
			createClientAccount(t, addr, "ada")
			unknown := dialTCPServer(t, addr).mustChallenge("nobody")
			for _, name := range []string{"ada", "admin"} {
				created := dialTCPServer(t, addr).mustChallenge(name)
				if len(created.challenge.Salt) != len(unknown.challenge.Salt) || created.challenge.Params != unknown.challenge.Params {
					t.Fatalf("an unknown name is challenged with a %d-byte salt at %+v, account %q with %d bytes at %+v: one round trip tells them apart",
						len(unknown.challenge.Salt), unknown.challenge.Params, name, len(created.challenge.Salt), created.challenge.Params)
				}
			}
		})
	}
}

// createClientAccount creates name through ringclient, which derives its credential at the
// client's constants, logged in as the test server's administrator.
func createClientAccount(t *testing.T, addr, name string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	client, err := ringclient.Dial(ctx, ringclient.Options{Addr: addr, Login: ringclient.NewLogin("admin", "test123"), Insecure: true})
	if err != nil {
		t.Fatalf("logging in as admin: %v", err)
	}
	defer func() { _ = client.Close() }()
	list, err := client.ShowUsers(ctx)
	if err != nil {
		t.Fatalf("show users: %v", err)
	}
	if _, err := client.CreateUser(ctx, name, "a password of some length", []ringclient.UserGrant{{Role: "reader", DB: "*"}}, list.DropSeq); err != nil {
		t.Fatalf("creating %q through ringclient: %v", name, err)
	}
}
