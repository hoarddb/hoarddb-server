package server

import (
	"fmt"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/transport"
)

// userCreateFor builds a user-create request for name with password and
// roles, with a credential derived as the CLI derives one.
func userCreateFor(t *testing.T, name, password string, roles []UserRole) *UserCreateRequest {
	t.Helper()
	credential, err := NewCredential(password, DefaultArgon2Params())
	if err != nil {
		t.Fatalf("NewCredential: %v", err)
	}
	return &UserCreateRequest{
		RequestID:  fmt.Sprintf("create-%s-%d", name, time.Now().UnixNano()),
		Username:   name,
		Credential: UserCredential{Algo: credential.Algo, Salt: credential.Salt, Hash: credential.Hash, Params: credential.Params},
		Roles:      roles,
	}
}

// loginAs authenticates c as name, failing the test on a refusal.
func (c *tcpServerClient) loginAs(name, password string) {
	c.t.Helper()
	var authResp AuthResponse
	if resp := c.call(transport.OpAuth, &LoginRequest{Username: name, Password: password}, &authResp); resp.Opcode != transport.OpAuthOK {
		c.t.Fatalf("login as %s: opcode %s, want AUTH_OK", name, resp.Opcode)
	}
}

// waitForLogin polls until user can log in on addr: a user created on the
// master reaches another member with the next auth-config push.
func waitForLogin(t *testing.T, addr, user, password string) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for {
		err := clusterAuthAs(t, addr, user, password)
		if err == nil {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s cannot log in on %s within 30s: %v", user, addr, err)
		}
		time.Sleep(100 * time.Millisecond)
	}
}
