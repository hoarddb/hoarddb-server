package server

import (
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
)

// TestAuditFix08AllAccountsAreChallengedWithOneShape: an account whose credential was derived at
// work factors other than the defaults is refused when it is created, so a login challenge for a
// known name has the same shape as one for an unknown name.
func TestAuditFix08AllAccountsAreChallengedWithOneShape(t *testing.T) {
	_, _, root := ringComposeServer(t)
	params := defaultArgon2Params()
	params.Memory *= 2
	credential, err := ringCredential("odd-password-1", params)
	if err != nil {
		t.Fatal(err)
	}
	req := wire.RingAdminRequest{Cmd: wire.AdminCreateUser, User: &wire.RingUserRequest{
		Name: "odd", ExpectDropSeq: u1DropSeq(t, root), Roles: &[]wire.RingUserGrant{}, Credential: credential}}
	refusal := ringAdminRefusal(t, u1Frame(t, root, req), cluster.CodeInvalidArgument)
	if !strings.Contains(refusal.Message, "current driver") {
		t.Errorf("the refusal %q does not name the remedy", refusal.Message)
	}
}
