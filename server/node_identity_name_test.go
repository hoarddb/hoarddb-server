package server

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/transport"
)

// BUG-0172: NodeUser is the name a node presents to its peers. An account
// with the same name blurs audit attribution, so no path may create one.
func TestCreateUserRefusesTheNodeIdentityName(t *testing.T) {
	s := userTestServer(t)
	material := testMaterial("salt", "pw", defaultArgon2Params())
	err := s.auth.CreateUser(NodeUser, material, nil, true)
	if err == nil {
		t.Fatalf("CreateUser(%q) succeeded, want a refusal", NodeUser)
	}
	for _, want := range []string{NodeUser, "reserved", "another"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("refusal %q does not contain %q", err, want)
		}
	}
	if _, ok := s.auth.UserInfo(NodeUser); ok {
		t.Fatalf("a refused CreateUser still stored %q", NodeUser)
	}
}

func TestSeedRootUserRefusesTheNodeIdentityName(t *testing.T) {
	am := newTestAuthManager(t, discardLogger())
	err := am.SeedRootUser(NodeUser, "correct-horse-battery")
	if err == nil {
		t.Fatalf("SeedRootUser(%q) succeeded, want a refusal", NodeUser)
	}
	if !strings.Contains(err.Error(), "reserved") {
		t.Errorf("refusal %q does not say the name is reserved", err)
	}
	if _, ok := am.UserInfo(NodeUser); ok {
		t.Fatalf("a refused SeedRootUser still stored %q", NodeUser)
	}
}

// A store written before the reservation may already hold the account. It
// must still load (refusing to start would turn a naming defect into an
// outage) and must be named in a warning.
func TestLoadUsersWarnsAboutAnExistingNodeIdentityAccount(t *testing.T) {
	dir, _ := setupAuthDir(t)
	writer := newPersistentManager(t, dir)
	if err := writer.BootstrapUser("root", "correct-horse-battery", true); err != nil {
		t.Fatalf("bootstrap: %v", err)
	}
	writer.mu.Lock()
	writer.users[NodeUser] = &UserRecord{Username: NodeUser, Enabled: true, Credentials: writer.users["root"].Credentials}
	err := writer.persistLocked()
	writer.mu.Unlock()
	if err != nil {
		t.Fatalf("persist planted account: %v", err)
	}

	var logOutput bytes.Buffer
	reader := newPersistentManager(t, dir)
	reader.logger = slog.New(slog.NewTextHandler(&logOutput, nil))
	if _, err := reader.LoadUsers(UsersFilePath(dir), nil); err != nil {
		t.Fatalf("LoadUsers refused a store holding %q: %v", NodeUser, err)
	}
	if !strings.Contains(logOutput.String(), NodeUser) || !strings.Contains(logOutput.String(), "level=WARN") {
		t.Fatalf("no warning naming %q; log was:\n%s", NodeUser, logOutput.String())
	}
}

// BUG-1053: LoadUsers tells the operator a stored account named for the node
// identity cannot log in. The login exchange is what makes that true: a
// client-first that names NodeUser is refused like an unknown name, before any
// exchange state exists, so a hand-written users file holding the account
// cannot log in on the driver port.
func TestExchangeRefusesAClientFirstNamingTheNodeIdentity(t *testing.T) {
	const password = "a node-identity account's password"
	qs, addr := newTCPEnabledServer(t, nil)
	material, err := NewCredential(password, DefaultArgon2Params())
	if err != nil {
		t.Fatalf("deriving the planted credential: %v", err)
	}
	if err := qs.core.auth.CreateUser("planted", material, []Grant{{Role: "reader", DB: "*"}}, true); err != nil {
		t.Fatalf("creating the record to plant: %v", err)
	}
	// Rename the record, as a users file written before the name was reserved
	// holds it: the credential is real, which is what made the account log in.
	qs.core.auth.mu.Lock()
	record := qs.core.auth.users["planted"]
	record.Username = NodeUser
	qs.core.auth.users[NodeUser] = record
	delete(qs.core.auth.users, "planted")
	qs.core.auth.mu.Unlock()

	c := dialTCPServer(t, addr)
	attempt := c.sendFirst(NodeUser, newTestNonce(t))
	if attempt.reply.Opcode == wireOpAuthChallenge {
		reply := c.sendFinal(attempt.clientFinal(attempt.keysFor(t, password)))
		t.Fatalf("client-first naming %q was challenged and its proof answered %s, want AUTH_FAIL at client-first",
			NodeUser, reply.Opcode)
	}
	requireRefusal(t, "client-first naming the node identity", attempt.reply, uint8(transport.AuthFailCredentials), credentialsRefusal)
	requireNotLoggedIn(t, c)

	// The refusal happens before any exchange state is created: the same
	// connection can still log in as a real account.
	if next := c.sendFirst("admin", newTestNonce(t)); next.reply.Opcode != wireOpAuthChallenge {
		t.Fatalf("a later client-first on the refused connection answered %s, want AUTH_CHALLENGE: the refusal consumed the connection's one exchange", next.reply.Opcode)
	}
}
