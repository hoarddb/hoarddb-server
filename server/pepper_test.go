package server

import (
	"bytes"
	"encoding/base64"
	"errors"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/authscram"
)

// The stored credential record as a cluster member holds it (cluster-always-on spec 7.3, step A3):
// a salt, the work factor, a mask nonce the proposing node drew, and StoredKey and ServerKey each
// masked under the cluster's password key. These tests were written over the one-voter users.json
// store and the auth.token.key keyring, which A4 deletes (spec 7.5); the record a cluster node
// checks a login against is the row of the committed table (server/ring_users_follower.go:
// clusterUserRecord), so every claim below is made on that row.

// pepperMemberManager is an AuthManager as a cluster member builds it (ring user store spec 5.5,
// 6.2): no users file, no keyring pepper, the records installed from the cluster's table and the
// cluster's password key as the only pepper.
func pepperMemberManager(t *testing.T) *AuthManager {
	t.Helper()
	return NewAuthManager(AuthOptions{ClusterMember: true}, discardLogger())
}

// TestUserRecordRoundTripsPeppered asserts on the committed row: what the cluster stores is the
// masked form of the client's keys, never the keys themselves (spec 8.9), and the record the login
// path builds from that row verifies the password.
func TestUserRecordRoundTripsPeppered(t *testing.T) {
	const password = "correct-horse-battery"
	qs, root := clusterUsersServer(t)
	u1Do(t, root, u1Create(t, "alice", password, u1DropSeq(t, root)))
	row, ok := qs.ringNode.Users().User("alice")
	if !ok {
		t.Fatal("the create did not reach the cluster's table")
	}

	keys, err := authscram.Derive([]byte(password), row.Salt, authscram.Params{
		Iterations: uint32(row.Iterations), MemoryKiB: uint32(row.Memory), Parallelism: uint8(row.Parallelism)})
	if err != nil {
		t.Fatal(err)
	}
	defer clearKeys(&keys)
	if bytes.Equal(row.StoredKey, keys.StoredKey[:]) || bytes.Equal(row.ServerKey, keys.ServerKey[:]) {
		t.Fatal("a stored key equals the key the password derives; the mask was not applied")
	}
	if len(row.MaskNonce) != authscram.MaskNonceLen {
		t.Fatalf("the row's mask nonce is %d bytes, want %d", len(row.MaskNonce), authscram.MaskNonceLen)
	}

	// The record the login path installs from the row carries the masked fields, never the
	// derived ones, and never the plaintext password.
	record := clusterUserRecord(row)
	stored, err := base64.StdEncoding.DecodeString(record.Credentials.StoredKey)
	if err != nil {
		t.Fatalf("the installed record's stored_key is not base64: %v", err)
	}
	if bytes.Equal(stored, keys.StoredKey[:]) {
		t.Fatal("the installed record holds the derived StoredKey")
	}
	if strings.Contains(record.Credentials.Salt, password) {
		t.Fatal("the installed record holds the plaintext password")
	}

	if ok, err := qs.core.auth.VerifyUser("alice", password); err != nil || !ok {
		t.Fatalf("VerifyUser = %v, %v, want true, nil", ok, err)
	}
}

// TestPepperVerifiesOnlyUnderItsOwnKid puts a row written under one cluster password key in front
// of a member that holds another key under the same kid and requires the verification to fail: the
// mask is bound to the key, not to the kid the row names. Under its own key the row logs in (spec
// 6.2.1).
func TestPepperVerifiesOnlyUnderItsOwnKid(t *testing.T) {
	am := pepperMemberManager(t)
	pepper, key := clusterPepperForTest(t)
	am.SetClusterPasswordKey(fakeClusterKey{key: key, kid: pepper.KID()})
	_, foreign := clusterPepperForTest(t)
	installTestClusterRecord(t, am, clusterRecord("alice", "correct-horse-battery", foreign, pepper.KID(), 3))

	if ok, err := am.VerifyUser("alice", "correct-horse-battery"); ok || !errors.Is(err, ErrBadPassword) {
		t.Fatalf("VerifyUser under a foreign key naming this cluster's kid = %v, %v, want false, ErrBadPassword", ok, err)
	}
	installTestClusterRecord(t, am, clusterRecord("alice", "correct-horse-battery", key, pepper.KID(), 3))
	if ok, err := am.VerifyUser("alice", "correct-horse-battery"); err != nil || !ok {
		t.Fatalf("VerifyUser under its own key = %v, %v, want true, nil", ok, err)
	}
}

// TestPepperMissingKidNamesTheFix requires the error to name the key material rather than "invalid
// password" (build-doc trap 6), so the operator does not go looking in the wrong place: a row whose
// pepper_kid this member does not hold names the row's kid and this node's.
//
// The users.json arm's text also carries "restore the key material ... --reset-password"; that arm
// is the keyring path A4 deletes (spec 7.5), and the cluster arm's text names both keys but no
// remedy. Asserting the remedy here would need a production change, which this unit does not make.
func TestPepperMissingKidNamesTheFix(t *testing.T) {
	am := pepperMemberManager(t)
	pepper, key := clusterPepperForTest(t)
	am.SetClusterPasswordKey(fakeClusterKey{key: key, kid: pepper.KID()})
	record := clusterRecord("alice", "correct-horse-battery", key, pepper.KID(), 3)
	record.Credentials.PepperKID = "00000000"
	installTestClusterRecord(t, am, record)

	ok, err := am.VerifyUser("alice", "correct-horse-battery")
	if ok {
		t.Fatal("VerifyUser with a missing kid = true, want false")
	}
	if !errors.Is(err, ErrPepperKeyMissing) {
		t.Fatalf("error = %v, want ErrPepperKeyMissing", err)
	}
	for _, want := range []string{"00000000", pepper.KID(), "cluster key", "alice"} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("error %q does not name %q", err, want)
		}
	}
	if strings.Contains(err.Error(), "invalid username or password") {
		t.Fatalf("error %q says the password is wrong, so the operator looks in the wrong place", err)
	}
}
