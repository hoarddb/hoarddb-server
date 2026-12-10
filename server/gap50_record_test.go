package server

import (
	"bytes"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/authscram"
	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
	"github.com/hoarddb/hoarddb-server/clusterpepper"
)

// The stored credential record of a cluster member (cluster-always-on spec 7.3, step A3): the
// cluster command carries the client's salt, a mask nonce the proposing node draws, and StoredKey
// and ServerKey each masked under the cluster's password key; the committed row is what a login is
// checked against. The one-voter users.json half of these tests went with the users.json store and
// the auth.token.key keyring, which A4 deletes (spec 7.5).

const gap50Password = "correct-horse-battery-staple"

// installTestClusterRecord puts record in a cluster member's store, as the follower does when the
// cluster commits it.
func installTestClusterRecord(t *testing.T, am *AuthManager, record *UserRecord) {
	t.Helper()
	am.mu.Lock()
	defer am.mu.Unlock()
	am.users[record.Username] = record
}

// appendCredentialMember adds key to the credential document of an encoded admin request.
func appendCredentialMember(t *testing.T, request []byte, key string, value []byte) []byte {
	t.Helper()
	var doc bson.D
	if err := bson.Unmarshal(request, &doc); err != nil {
		t.Fatalf("decoding the request: %v", err)
	}
	found := false
	for i := range doc {
		if doc[i].Key != "credential" {
			continue
		}
		credential, ok := doc[i].Value.(bson.D)
		if !ok {
			t.Fatalf("the credential member is a %T", doc[i].Value)
		}
		doc[i].Value = append(credential, bson.E{Key: key, Value: value})
		found = true
	}
	if !found {
		t.Fatal("the request has no credential member")
	}
	out, err := bson.Marshal(doc)
	if err != nil {
		t.Fatalf("encoding the request: %v", err)
	}
	return out
}

// requireClusterFieldUnmasks fails unless field, XORed with the mask key draws over nonce and salt,
// is want: the field was masked under key and nothing else was.
func requireClusterFieldUnmasks(t *testing.T, key clusterpepper.Key, label string, nonce, salt, field []byte, want [authscram.KeyLen]byte) {
	t.Helper()
	var maskNonce [authscram.MaskNonceLen]byte
	copy(maskNonce[:], nonce)
	mask, err := key.Mask(label, maskNonce, salt)
	if err != nil {
		t.Fatalf("Mask(%s): %v", label, err)
	}
	if len(field) != authscram.KeyLen {
		t.Fatalf("%s is %d bytes, want %d", label, len(field), authscram.KeyLen)
	}
	var got [authscram.KeyLen]byte
	for i := range got {
		got[i] = field[i] ^ mask[i]
	}
	if got != want {
		t.Errorf("%s: the cluster key does not unmask the field to the key", label)
	}
}

// TestStoredKeysAreMaskedUnderPepper (M13): the record's key fields are not StoredKey and
// ServerKey; the right cluster key unmasks them to the keys the password derives, and another
// cluster's key gives another mask. Both producers a member runs are covered: a user command's
// credential and the root task's first-administrator credential.
func TestStoredKeysAreMaskedUnderPepper(t *testing.T) {
	binding, node, _ := scriptedBinding(t, nil)
	credential, err := ringCredential(gap50Password, DefaultArgon2Params())
	if err != nil {
		t.Fatal(err)
	}
	var clusterKeys authscram.Keys
	copy(clusterKeys.StoredKey[:], credential.StoredKey)
	copy(clusterKeys.ServerKey[:], credential.ServerKey)
	masked, err := binding.masked("create user \"ada\"", credential, node.key, node.kid)
	if err != nil {
		t.Fatalf("masked: %v", err)
	}
	if bytes.Equal(masked.StoredKey, clusterKeys.StoredKey[:]) || bytes.Equal(masked.ServerKey, clusterKeys.ServerKey[:]) {
		t.Fatal("the cluster command carries a key unmasked")
	}
	requireClusterFieldUnmasks(t, node.key, authscram.LabelStoredKey, masked.MaskNonce, masked.Salt, masked.StoredKey, clusterKeys.StoredKey)
	requireClusterFieldUnmasks(t, node.key, authscram.LabelServerKey, masked.MaskNonce, masked.Salt, masked.ServerKey, clusterKeys.ServerKey)
	_, other := clusterPepperForTest(t)
	otherMask, err := other.Mask(authscram.LabelStoredKey, nonceOf(t, masked.MaskNonce), masked.Salt)
	if err != nil {
		t.Fatal(err)
	}
	rightMask, err := node.key.Mask(authscram.LabelStoredKey, nonceOf(t, masked.MaskNonce), masked.Salt)
	if err != nil {
		t.Fatal(err)
	}
	if otherMask == rightMask {
		t.Fatal("another cluster's key gives the same mask")
	}

	am := pepperMemberManager(t)
	root, err := am.newClusterRoot("root", gap50Password, "HOARDDB_ROOT_PASSWORD")
	if err != nil {
		t.Fatalf("newClusterRoot: %v", err)
	}
	bootstrapped, err := root.credential(node.key, node.kid)
	if err != nil {
		t.Fatalf("the root task's credential: %v", err)
	}
	if bytes.Equal(bootstrapped.StoredKey, root.keys.StoredKey[:]) || bytes.Equal(bootstrapped.ServerKey, root.keys.ServerKey[:]) {
		t.Fatal("the root command carries a key unmasked")
	}
	requireClusterFieldUnmasks(t, node.key, authscram.LabelStoredKey, bootstrapped.MaskNonce, bootstrapped.Salt, bootstrapped.StoredKey, root.keys.StoredKey)
	requireClusterFieldUnmasks(t, node.key, authscram.LabelServerKey, bootstrapped.MaskNonce, bootstrapped.Salt, bootstrapped.ServerKey, root.keys.ServerKey)
	if bytes.Equal(bootstrapped.MaskNonce, masked.MaskNonce) {
		t.Fatal("two credentials masked by one node share a mask nonce")
	}
}

// nonceOf reads a mask nonce from the wire's bytes.
func nonceOf(t *testing.T, raw []byte) [authscram.MaskNonceLen]byte {
	t.Helper()
	if len(raw) != authscram.MaskNonceLen {
		t.Fatalf("a mask nonce is %d bytes, want %d", len(raw), authscram.MaskNonceLen)
	}
	var nonce [authscram.MaskNonceLen]byte
	copy(nonce[:], raw)
	return nonce
}

// TestAlterPasswordRotatesSalt (M15) on a one-member cluster: a USER_ALTER that sets a credential
// with the row's own salt is refused, so a password change always takes a fresh salt
// (cluster.ClusterState.refuseSaltInUse); an alter with a fresh one installs it, the new password
// logs in and the old one does not.
func TestAlterPasswordRotatesSalt(t *testing.T) {
	qs, root := clusterUsersServer(t)
	u1Do(t, root, u1Create(t, "ada", "ada-password-1", u1DropSeq(t, root)))
	before, ok := qs.ringNode.Users().User("ada")
	if !ok {
		t.Fatal("the create did not reach the cluster's table")
	}

	keepsSalt, err := NewRingCredential("ada-password-2")
	if err != nil {
		t.Fatal(err)
	}
	keepsSalt.Salt = bytes.Clone(before.Salt)
	refusal := clusterRefusal(t, root, wire.RingAdminRequest{Cmd: wire.AdminAlterUser,
		User: &wire.RingUserRequest{Name: "ada", Credential: keepsSalt}}, cluster.CodeConflict)
	if !strings.Contains(refusal, "salt") {
		t.Fatalf("the refusal of a kept salt is %q, want it to name the salt", refusal)
	}
	if ok, err := qs.core.auth.VerifyUser("ada", "ada-password-1"); !ok || err != nil {
		t.Fatalf("a refused alter changed the password: %v, %v", ok, err)
	}

	fresh, err := NewRingCredential("ada-password-3")
	if err != nil {
		t.Fatal(err)
	}
	u1Do(t, root, wire.RingAdminRequest{Cmd: wire.AdminAlterUser, User: &wire.RingUserRequest{Name: "ada", Credential: fresh}})
	after, ok := qs.ringNode.Users().User("ada")
	if !ok {
		t.Fatal("the alter dropped the account")
	}
	if bytes.Equal(after.Salt, before.Salt) {
		t.Fatal("the alter kept the salt")
	}
	u1Login(t, qs, "ada", "ada-password-3")
	if ok, _ := qs.core.auth.VerifyUser("ada", "ada-password-1"); ok {
		t.Fatal("the old password still logs in")
	}
}

// TestMaskNonceDrawnByTheMaskingNode (M21, review change R1): one credential masked twice by the
// proposing node — the same salt, the same keys — stores different nonces and different masked
// fields, so a copy of the store holding the old row learns nothing from the new one; and a mask
// nonce a client sends is refused on the admin wire.
func TestMaskNonceDrawnByTheMaskingNode(t *testing.T) {
	binding, node, _ := scriptedBinding(t, nil)
	wireCredential, err := ringCredential("dave-password-1", DefaultArgon2Params())
	if err != nil {
		t.Fatal(err)
	}
	one, err := binding.masked("create user \"dave\"", wireCredential, node.key, node.kid)
	if err != nil {
		t.Fatal(err)
	}
	two, err := binding.masked("create user \"erin\"", wireCredential, node.key, node.kid)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Equal(one.MaskNonce, two.MaskNonce) || bytes.Equal(one.StoredKey, two.StoredKey) {
		t.Fatal("the proposer masked one credential twice with one nonce")
	}

	request, err := wire.EncodeRingAdmin(wire.RingAdminRequest{Cmd: wire.AdminCreateUser,
		User: &wire.RingUserRequest{Name: "frank", ExpectDropSeq: 1, Roles: &[]wire.RingUserGrant{}, Credential: wireCredential}})
	if err != nil {
		t.Fatal(err)
	}
	withNonce := appendCredentialMember(t, request, "mask_nonce", make([]byte, authscram.MaskNonceLen))
	if _, err := wire.DecodeRingAdmin(withNonce); err == nil {
		t.Fatal("the admin wire took a credential carrying a client's mask_nonce")
	}
}

// TestServerSideDeriversStayInsideTheWindow (M28): a server-side deriver never writes a record at
// a work factor or salt length a client refuses to derive at, and derives at exactly the clients'
// constants (final review F2); deriveServerSide refuses a work factor outside the window. The
// cluster root credential is the server-side deriver a cluster member runs.
func TestServerSideDeriversStayInsideTheWindow(t *testing.T) {
	am := pepperMemberManager(t)
	root, err := am.newClusterRoot("root", gap50Password, "HOARDDB_ROOT_PASSWORD")
	if err != nil {
		t.Fatalf("newClusterRoot: %v", err)
	}
	p := root.params
	if violation := authscram.WindowViolation(authscram.Params{Iterations: p.Iterations, MemoryKiB: p.Memory, Parallelism: p.Parallelism}, len(root.salt)); violation != "" {
		t.Fatalf("the default derivation lies outside the window: %s", violation)
	}
	if p != DefaultArgon2Params() || len(root.salt) != DefaultArgon2Params().SaltLen {
		t.Fatalf("the root credential derived at %+v with a %d-byte salt, not the clients' %+v", p, len(root.salt), DefaultArgon2Params())
	}

	// The offline reset derives through the same deriveServerSide as the root task.
	if _, _, err := deriveServerSide(gap50Password, Argon2Params{Memory: 65536, Iterations: 7, Parallelism: 4, SaltLen: 16, HashLen: 32}); err == nil {
		t.Error("deriveServerSide derived at a work factor outside the window")
	}
}

// TestRootSeedTakesDerivationSlot (§3.3, gap-note error E3): the cluster root credential takes a
// slot of the derivation gate, so it waits behind logins rather than adding an Argon2 beside them;
// with every slot held it is refused after the gate's timeout and derives nothing. The one-voter
// seeding half of this test went with SeedRootUser (A4, spec 7.5).
func TestRootSeedTakesDerivationSlot(t *testing.T) {
	am := NewAuthManager(AuthOptions{MaxDerivations: 1, DerivationTimeout: 20 * time.Millisecond}, discardLogger())
	if !am.acquireDerivation() {
		t.Fatal("could not take the one slot")
	}
	if _, err := am.newClusterRoot("root", gap50Password, "HOARDDB_ROOT_PASSWORD"); err == nil || !strings.Contains(err.Error(), "password-hashing slot") {
		t.Fatalf("the cluster root credential with every slot held = %v, want the busy refusal", err)
	}
	am.releaseDerivation()
	if _, err := am.newClusterRoot("root", gap50Password, "HOARDDB_ROOT_PASSWORD"); err != nil {
		t.Fatalf("the cluster root credential with a free slot: %v", err)
	}
}

// TestPasswordLoginChecksTheStoredKey is the login of §12: the exchange derives server-side and
// checks the result against the unmasked StoredKey of the row, so the tree stays usable on the new
// record. A row masked under another cluster's key does not log in.
func TestPasswordLoginChecksTheStoredKey(t *testing.T) {
	am := pepperMemberManager(t)
	pepper, key := clusterPepperForTest(t)
	am.SetClusterPasswordKey(fakeClusterKey{key: key, kid: pepper.KID()})
	installTestClusterRecord(t, am, clusterRecord("ada", "ada-password-1", key, pepper.KID(), 3))
	if ok, err := am.VerifyUser("ada", "ada-password-1"); !ok || err != nil {
		t.Fatalf("the password of a committed row does not log in: %v %v", ok, err)
	}
	if ok, err := am.VerifyUser("ada", "ada-password-1x"); ok || !errors.Is(err, ErrBadPassword) {
		t.Fatalf("a wrong password = %v %v, want ErrBadPassword", ok, err)
	}

	_, otherKey := clusterPepperForTest(t)
	installTestClusterRecord(t, am, clusterRecord("bob", "bob-password-1", otherKey, pepper.KID(), 4))
	if ok, _ := am.VerifyUser("bob", "bob-password-1"); ok {
		t.Fatal("a row masked under another cluster's key logs in")
	}
}
