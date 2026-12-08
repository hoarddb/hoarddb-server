package server

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/authscram"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
)

// The stored credential record: a salt, the work factor, a mask
// nonce the masking node draws, and StoredKey and ServerKey each masked under the pepper, in
// users.json format 2 on a one-voter node and in the replicated user row on a cluster member.

const gap50Password = "correct-horse-battery-staple"

// decodedCredential is a stored credential's binary fields.
type decodedCredential struct {
	salt, maskNonce, storedKey, serverKey []byte
}

func decodeStored(t *testing.T, material CredentialMaterial) decodedCredential {
	t.Helper()
	var out decodedCredential
	for _, field := range []struct {
		text string
		dst  *[]byte
		want int
	}{
		{material.Salt, &out.salt, 0}, {material.MaskNonce, &out.maskNonce, authscram.MaskNonceLen},
		{material.StoredKey, &out.storedKey, authscram.KeyLen}, {material.ServerKey, &out.serverKey, authscram.KeyLen},
	} {
		raw, err := base64.StdEncoding.DecodeString(field.text)
		if err != nil {
			t.Fatalf("a stored credential field %q is not base64: %v", field.text, err)
		}
		if field.want != 0 && len(raw) != field.want {
			t.Fatalf("a stored credential field is %d bytes, want %d", len(raw), field.want)
		}
		*field.dst = raw
	}
	return out
}

// unmaskWith XORs field with the mask under pepperKey; the result is the key a correct pepper gives.
func unmaskWith(t *testing.T, pepperKey []byte, label string, stored decodedCredential, field []byte) [authscram.KeyLen]byte {
	t.Helper()
	var nonce [authscram.MaskNonceLen]byte
	copy(nonce[:], stored.maskNonce)
	var masked [authscram.KeyLen]byte
	copy(masked[:], field)
	key, err := authscram.MaskKey(pepperKey, label, nonce, stored.salt, masked)
	if err != nil {
		t.Fatalf("MaskKey: %v", err)
	}
	return key
}

func derivedKeys(t *testing.T, password string, material CredentialMaterial, salt []byte) authscram.Keys {
	t.Helper()
	params := material.Params
	keys, err := authscram.Derive([]byte(password), salt, authscram.Params{Iterations: params.Iterations, MemoryKiB: params.Memory, Parallelism: params.Parallelism})
	if err != nil {
		t.Fatalf("Derive: %v", err)
	}
	return keys
}

// TestStoredKeysAreMaskedUnderPepper (M13): the record's key fields are not StoredKey and
// ServerKey; the right pepper unmasks them to the keys the password derives, and another pepper
// unmasks them to keys that fail. One-voter node (the keyring's pepper) and cluster member (the
// cluster password key) alike.
func TestStoredKeysAreMaskedUnderPepper(t *testing.T) {
	am := pepperManager(t, nil, "dep-1")
	if err := am.SeedRootUser("alice", gap50Password); err != nil {
		t.Fatalf("SeedRootUser: %v", err)
	}
	record, err := am.recordFor("alice")
	if err != nil {
		t.Fatal(err)
	}
	if record.Credentials.Algo != CredentialAlgo || CredentialAlgo != "scram-argon2id" {
		t.Fatalf("algo = %q, want scram-argon2id", record.Credentials.Algo)
	}
	stored := decodeStored(t, record.Credentials)
	keys := derivedKeys(t, gap50Password, record.Credentials, stored.salt)
	if bytes.Equal(stored.storedKey, keys.StoredKey[:]) || bytes.Equal(stored.serverKey, keys.ServerKey[:]) {
		t.Fatal("a key is stored unmasked")
	}
	right := PepperForKey(am.keyring.Current(), "dep-1")
	if got := unmaskWith(t, right, authscram.LabelStoredKey, stored, stored.storedKey); got != keys.StoredKey {
		t.Error("the right pepper does not unmask the stored_key field to StoredKey")
	}
	if got := unmaskWith(t, right, authscram.LabelServerKey, stored, stored.serverKey); got != keys.ServerKey {
		t.Error("the right pepper does not unmask the server_key field to ServerKey")
	}
	wrong := PepperForKey(am.keyring.Current(), "dep-2")
	if got := unmaskWith(t, wrong, authscram.LabelStoredKey, stored, stored.storedKey); got == keys.StoredKey {
		t.Error("another pepper unmasks the stored_key field to StoredKey")
	}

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
	var nonce [authscram.MaskNonceLen]byte
	copy(nonce[:], masked.MaskNonce)
	for _, check := range []struct {
		label string
		field []byte
		want  [authscram.KeyLen]byte
	}{{authscram.LabelStoredKey, masked.StoredKey, clusterKeys.StoredKey}, {authscram.LabelServerKey, masked.ServerKey, clusterKeys.ServerKey}} {
		mask, err := node.key.Mask(check.label, nonce, masked.Salt)
		if err != nil {
			t.Fatal(err)
		}
		var got [authscram.KeyLen]byte
		for i := range got {
			got[i] = check.field[i] ^ mask[i]
		}
		if got != check.want {
			t.Errorf("%s: the cluster key does not unmask the field to the key", check.label)
		}
		_, other := clusterPepperForTest(t)
		otherMask, err := other.Mask(check.label, nonce, masked.Salt)
		if err != nil {
			t.Fatal(err)
		}
		if otherMask == mask {
			t.Errorf("%s: another cluster's key gives the same mask", check.label)
		}
	}
}

// TestAlterPasswordRotatesSalt (M15): a password change on a one-voter node takes a fresh salt.
// A client credential that keeps the account's salt is refused, and SetPassword draws a new one;
// the new password logs in and the old one does not. The cluster half is
// cluster.TestAlterPasswordRotatesSaltInTheCluster.
func TestAlterPasswordRotatesSalt(t *testing.T) {
	am := pepperManager(t, nil, "dep-1")
	if err := am.SeedRootUser("root", gap50Password); err != nil {
		t.Fatal(err)
	}
	first, err := NewCredential("ada-password-1", DefaultArgon2Params())
	if err != nil {
		t.Fatal(err)
	}
	if err := am.CreateUser("ada", first, []Grant{{Role: "reader", DB: "*"}}, true); err != nil {
		t.Fatalf("CreateUser: %v", err)
	}
	before, _ := am.recordFor("ada")

	keepsSalt, err := NewCredential("ada-password-2", DefaultArgon2Params())
	if err != nil {
		t.Fatal(err)
	}
	keepsSalt.Salt = before.Credentials.Salt
	if _, err := am.AlterUser(AlterSpec{Username: "ada", Version: am.Version(), Credential: &keepsSalt}); !errors.Is(err, ErrSaltReused) {
		t.Fatalf("an alter that keeps the salt = %v, want ErrSaltReused", err)
	}

	if err := am.SetPassword("ada", "ada-password-3"); err != nil {
		t.Fatalf("SetPassword: %v", err)
	}
	after, _ := am.recordFor("ada")
	if after.Credentials.Salt == before.Credentials.Salt {
		t.Fatal("SetPassword kept the salt")
	}
	if ok, err := am.VerifyUser("ada", "ada-password-3"); !ok || err != nil {
		t.Fatalf("the new password does not log in: %v %v", ok, err)
	}
	if ok, _ := am.VerifyUser("ada", "ada-password-1"); ok {
		t.Fatal("the old password still logs in")
	}
}

// TestUsersJSONFormat1Refused: a users.json of format 1 (hoardDB before 1.3) is refused at load
// with §3.1's text, naming the path and the move; and a node writes format 2, whose records hold
// mask_nonce, stored_key and server_key and no hash.
func TestUsersJSONFormat1Refused(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, UsersFileName)
	old := `{"format_version":1,"term":1,"version":1,"master":"node-a","users":[{"user":"root","roles":[{"role":"root","db":"*"}],` +
		`"credentials":{"algo":"argon2id","salt":"AAAAAAAAAAAAAAAAAAAAAA==","hash":"AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",` +
		`"params":{"memory":65536,"iterations":3,"parallelism":4,"salt_len":16,"hash_len":32},"pepper_kid":"k"},"enabled":true,"epoch":0}]}`
	if err := os.WriteFile(path, []byte(old), 0o600); err != nil {
		t.Fatal(err)
	}
	am := pepperManager(t, nil, "dep-1")
	_, err := am.LoadUsers(path, nil)
	want := "users.json at " + path + " is format 1, written by hoardDB before 1.3, whose passwords cannot be checked by this version " +
		"(logins became a challenge-response exchange). Move it aside (mv " + path + " " + path + ".v12), start the node with " +
		"HOARDDB_ROOT_PASSWORD set, and create the other accounts again"
	if err == nil || !strings.Contains(err.Error(), want) {
		t.Fatalf("LoadUsers of a format-1 file = %v\nwant it to contain %q", err, want)
	}

	fresh := filepath.Join(t.TempDir(), UsersFileName)
	writer := NewAuthManager(AuthOptions{Keyring: am.keyring, DeploymentID: "dep-1", UsersPath: fresh}, discardLogger())
	if err := writer.SeedRootUser("root", gap50Password); err != nil {
		t.Fatal(err)
	}
	cfg, err := LoadUsersConfig(fresh, am.keyring, nil)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.FormatVersion != 2 {
		t.Fatalf("a node wrote format_version %d, want 2", cfg.FormatVersion)
	}
	encoded, err := json.Marshal(cfg.Users[0].Credentials)
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{`"mask_nonce"`, `"stored_key"`, `"server_key"`} {
		if !strings.Contains(string(encoded), key) {
			t.Errorf("a format-2 credential lacks %s: %s", key, encoded)
		}
	}
	if strings.Contains(string(encoded), `"hash"`) {
		t.Errorf("a format-2 credential still carries hash: %s", encoded)
	}
}

// TestRootSeedTakesDerivationSlot (§3.3, gap-note error E3): the server-side derivers, root
// seeding on a one-voter node, SetPassword and the cluster member's root credential, take a slot
// of the derivation gate, so they wait behind logins rather than add an Argon2 beside them; with
// every slot held they are refused after the gate's timeout and write nothing.
func TestRootSeedTakesDerivationSlot(t *testing.T) {
	keyring, err := BuildKeyring(t.TempDir(), discardLogger())
	if err != nil {
		t.Fatal(err)
	}
	am := NewAuthManager(AuthOptions{Keyring: keyring, MaxDerivations: 1, DerivationTimeout: 20 * time.Millisecond}, discardLogger())
	if !am.acquireDerivation() {
		t.Fatal("could not take the one slot")
	}
	err = am.SeedRootUser("root", gap50Password)
	if err == nil || !strings.Contains(err.Error(), "password-hashing slot") {
		t.Fatalf("SeedRootUser with every slot held = %v, want the busy refusal", err)
	}
	if _, ok := am.UserInfo("root"); ok {
		t.Fatal("a refused seed wrote the account")
	}
	if _, err := am.newClusterRoot("root", gap50Password, "HOARDDB_ROOT_PASSWORD"); err == nil || !strings.Contains(err.Error(), "password-hashing slot") {
		t.Fatalf("the cluster root credential with every slot held = %v, want the busy refusal", err)
	}
	am.releaseDerivation()

	if err := am.SeedRootUser("root", gap50Password); err != nil {
		t.Fatalf("SeedRootUser with a free slot: %v", err)
	}
	if !am.acquireDerivation() {
		t.Fatal("the seed did not give its slot back")
	}
	if err := am.SetPassword("root", "another-password-1"); err == nil || !strings.Contains(err.Error(), "password-hashing slot") {
		t.Fatalf("SetPassword with every slot held = %v, want the busy refusal", err)
	}
	am.releaseDerivation()
	if err := am.SetPassword("root", "another-password-1"); err != nil {
		t.Fatalf("SetPassword with a free slot: %v", err)
	}
}

// TestMaskNonceDrawnByTheMaskingNode (M21, review change R1): two credentials given the same salt,
// one after the other's account is dropped, store different nonces and different masked keys, so
// a copy of the store holding the old row learns nothing from the new one; and a mask nonce a
// client sends is refused, on the AuthManager's path and on the admin wire.
func TestMaskNonceDrawnByTheMaskingNode(t *testing.T) {
	am := pepperManager(t, nil, "dep-1")
	if err := am.SeedRootUser("root", gap50Password); err != nil {
		t.Fatal(err)
	}
	credential, err := NewCredential("shared-password-1", DefaultArgon2Params())
	if err != nil {
		t.Fatal(err)
	}
	if err := am.CreateUser("ada", credential, nil, true); err != nil {
		t.Fatal(err)
	}
	first, _ := am.recordFor("ada")
	if err := am.DropUser("ada"); err != nil {
		t.Fatal(err)
	}
	if err := am.CreateUser("bob", credential, nil, true); err != nil {
		t.Fatalf("a salt freed by a drop was refused: %v", err)
	}
	second, _ := am.recordFor("bob")
	if first.Credentials.MaskNonce == second.Credentials.MaskNonce {
		t.Fatal("two credentials share a mask nonce")
	}
	if first.Credentials.StoredKey == second.Credentials.StoredKey || first.Credentials.ServerKey == second.Credentials.ServerKey {
		t.Fatal("two credentials with one salt and one key store one masked field: the mask is not bound to a nonce")
	}

	sent, err := NewCredential("carol-password-1", DefaultArgon2Params())
	if err != nil {
		t.Fatal(err)
	}
	sent.MaskNonce = base64.StdEncoding.EncodeToString(make([]byte, authscram.MaskNonceLen))
	if err := am.CreateUser("carol", sent, nil, true); !errors.Is(err, ErrCredentialInvalid) {
		t.Fatalf("a client-sent mask nonce = %v, want ErrCredentialInvalid", err)
	}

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

// TestServerSideDeriversStayInsideTheWindow (M28): a server-side deriver never writes a record
// at a work factor or salt length a client refuses to derive at, and derives at exactly the
// clients' constants (final review F2); deriveServerSide refuses a work factor outside the window.
func TestServerSideDeriversStayInsideTheWindow(t *testing.T) {
	keyring, err := BuildKeyring(t.TempDir(), discardLogger())
	if err != nil {
		t.Fatal(err)
	}
	am := NewAuthManager(AuthOptions{Keyring: keyring}, discardLogger())
	if err := am.SeedRootUser("root", gap50Password); err != nil {
		t.Fatal(err)
	}
	record, _ := am.recordFor("root")
	salt, _ := base64.StdEncoding.DecodeString(record.Credentials.Salt)
	p := record.Credentials.Params
	if violation := authscram.WindowViolation(authscram.Params{Iterations: p.Iterations, MemoryKiB: p.Memory, Parallelism: p.Parallelism}, len(salt)); violation != "" {
		t.Fatalf("the default seed lies outside the window: %s", violation)
	}
	if p != DefaultArgon2Params() || len(salt) != DefaultArgon2Params().SaltLen {
		t.Fatalf("the seed derived at %+v with a %d-byte salt, not the clients' %+v", p, len(salt), DefaultArgon2Params())
	}

	// The offline reset derives through the same deriveServerSide as the seed and SetPassword.
	if _, _, err := deriveServerSide(gap50Password, Argon2Params{Memory: 65536, Iterations: 7, Parallelism: 4, SaltLen: 16, HashLen: 32}); err == nil {
		t.Error("deriveServerSide derived at a work factor outside the window")
	}
}

// TestPasswordLoginChecksTheStoredKey is the S1b staging of §12: until S2a replaces it, the old
// OpAuth password login derives server-side and checks the result against the unmasked
// StoredKey, so the tree stays usable on the new record. A one-voter record and a cluster row.
func TestPasswordLoginChecksTheStoredKey(t *testing.T) {
	am := pepperManager(t, nil, "dep-1")
	if err := am.SeedRootUser("root", gap50Password); err != nil {
		t.Fatal(err)
	}
	if ok, err := am.VerifyUser("root", gap50Password); !ok || err != nil {
		t.Fatalf("the seeded password does not log in: %v %v", ok, err)
	}
	if ok, err := am.VerifyUser("root", gap50Password+"x"); ok || !errors.Is(err, ErrBadPassword) {
		t.Fatalf("a wrong password = %v %v, want ErrBadPassword", ok, err)
	}

	member := clusterMemberManager(t)
	pepper, key := clusterPepperForTest(t)
	member.SetClusterPasswordKey(fakeClusterKey{key: key, kid: pepper.KID()})
	installTestClusterRecord(t, member, clusterRecord("ada", "ada-password-1", key, pepper.KID(), 3))
	if ok, err := member.VerifyUser("ada", "ada-password-1"); !ok || err != nil {
		t.Fatalf("a cluster row does not log in with its password: %v %v", ok, err)
	}
	_, otherKey := clusterPepperForTest(t)
	installTestClusterRecord(t, member, clusterRecord("bob", "bob-password-1", otherKey, pepper.KID(), 4))
	if ok, _ := member.VerifyUser("bob", "bob-password-1"); ok {
		t.Fatal("a row masked under another cluster's key logs in")
	}
}

// installTestClusterRecord puts record in a cluster member's store, as the follower does.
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
