package server

import (
	"encoding/base64"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/authscram"
)

// pepperManager builds an AuthManager over a real keyring with an explicit
// deployment id, which is what the pepper's HKDF info depends on.
func pepperManager(t *testing.T, keyring *Keyring, deploymentID string) *AuthManager {
	t.Helper()
	if keyring == nil {
		var err error
		keyring, err = BuildKeyring(t.TempDir(), discardLogger())
		if err != nil {
			t.Fatalf("BuildKeyring: %v", err)
		}
	}
	return NewAuthManager(AuthOptions{
		Keyring:      keyring,
		DeploymentID: deploymentID,
	}, discardLogger())
}

// TestUserRecordRoundTripsPeppered asserts on the persisted bytes: the value
// in users.json is the peppered HMAC, not the client's Argon2 hash (spec 8.9).
func TestUserRecordRoundTripsPeppered(t *testing.T) {
	am := pepperManager(t, nil, "dep-1")
	const password = "correct-horse-battery"
	if err := am.SeedRootUser("alice", password); err != nil {
		t.Fatalf("SeedRootUser: %v", err)
	}

	record, err := am.recordFor("alice")
	if err != nil {
		t.Fatalf("recordFor: %v", err)
	}
	salt, err := base64.StdEncoding.DecodeString(record.Credentials.Salt)
	if err != nil {
		t.Fatalf("decode salt: %v", err)
	}
	params := record.Credentials.Params
	keys, err := authscram.Derive([]byte(password), salt, scramParams(params))
	if err != nil {
		t.Fatal(err)
	}
	salted, err := authscram.SaltedPassword([]byte(password), salt, scramParams(params))
	if err != nil {
		t.Fatal(err)
	}
	unmasked := []string{base64.StdEncoding.EncodeToString(keys.StoredKey[:]), base64.StdEncoding.EncodeToString(keys.ServerKey[:]),
		base64.StdEncoding.EncodeToString(salted[:])}
	if record.Credentials.StoredKey == unmasked[0] || record.Credentials.ServerKey == unmasked[1] {
		t.Fatal("a stored key equals the key the password derives; the mask was not applied")
	}

	// The exact bytes the client would send must not appear in the file.
	dir := t.TempDir()
	path := filepath.Join(dir, UsersFileName)
	cfg := &usersConfig{
		FormatVersion: usersFormatVersion,
		Term:          1,
		Version:       1,
		Master:        "node-a",
		Users:         []UserRecord{*record},
	}
	if err := cfg.Save(path, usersSealing{Keyring: nil, NodeMaster: nil, Mode: "off"}); err != nil {
		t.Fatalf("Save: %v", err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	for _, secret := range unmasked {
		if strings.Contains(string(data), secret) {
			t.Fatal("users.json contains an unmasked key or SaltedPassword")
		}
	}
	if strings.Contains(string(data), password) {
		t.Fatal("users.json contains the plaintext password")
	}

	ok, err := am.VerifyUser("alice", password)
	if err != nil || !ok {
		t.Fatalf("VerifyUser = %v, %v, want true, nil", ok, err)
	}
}

// TestPepperVerifiesOnlyUnderItsOwnKid puts a record written under one pepper
// in front of a manager with a different pepper (same key, different
// deployment id) and requires the verification to fail.
func TestPepperVerifiesOnlyUnderItsOwnKid(t *testing.T) {
	keyring, err := BuildKeyring(t.TempDir(), discardLogger())
	if err != nil {
		t.Fatalf("BuildKeyring: %v", err)
	}
	writer := pepperManager(t, keyring, "deployment-a")
	if err := writer.SeedRootUser("alice", "correct-horse-battery"); err != nil {
		t.Fatalf("SeedRootUser: %v", err)
	}
	record, err := writer.recordFor("alice")
	if err != nil {
		t.Fatalf("recordFor: %v", err)
	}

	// Same keyring, different deployment id: same kid, different pepper.
	reader := pepperManager(t, keyring, "deployment-b")
	reader.mu.Lock()
	reader.users["alice"] = record
	reader.mu.Unlock()

	if ok, err := reader.VerifyUser("alice", "correct-horse-battery"); ok || !errors.Is(err, ErrBadPassword) {
		t.Fatalf("VerifyUser under a foreign pepper = %v, %v, want false, ErrBadPassword", ok, err)
	}
	if ok, err := writer.VerifyUser("alice", "correct-horse-battery"); err != nil || !ok {
		t.Fatalf("VerifyUser under its own pepper = %v, %v, want true, nil", ok, err)
	}
}

// TestPepperMissingKidNamesTheFix requires the error to say the key material
// changed rather than "invalid password" (build-doc trap 6).
func TestPepperMissingKidNamesTheFix(t *testing.T) {
	am := pepperManager(t, nil, "dep-1")
	if err := am.SeedRootUser("alice", "correct-horse-battery"); err != nil {
		t.Fatalf("SeedRootUser: %v", err)
	}
	am.mu.Lock()
	am.users["alice"].Credentials.PepperKID = "00000000"
	am.mu.Unlock()

	ok, err := am.VerifyUser("alice", "correct-horse-battery")
	if ok {
		t.Fatal("VerifyUser with a missing kid = true, want false")
	}
	if !errors.Is(err, ErrPepperKeyMissing) {
		t.Fatalf("error = %v, want ErrPepperKeyMissing", err)
	}
	for _, want := range []string{"key material changed", "restore", "reset-password"} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("error %q does not contain %q", err, want)
		}
	}
}

// TestKeyringKeepsAKeyAStoredCredentialNames: after a rotation the record still verifies under
// the previous kid, because the keyring never drops a key a stored credential names.
func TestKeyringKeepsAKeyAStoredCredentialNames(t *testing.T) {
	key1 := newPepperKey([]byte("first-key-material-32-bytes!!!!"))
	ring := &Keyring{entries: []PepperKey{key1}}
	writer := pepperManager(t, ring, "")
	if err := writer.SeedRootUser("alice", "correct-horse-battery"); err != nil {
		t.Fatalf("SeedRootUser: %v", err)
	}
	record, err := writer.recordFor("alice")
	if err != nil {
		t.Fatalf("recordFor: %v", err)
	}
	if record.Credentials.PepperKID != key1.ID {
		t.Fatalf("record kid = %s, want %s", record.Credentials.PepperKID, key1.ID)
	}

	// Rotate: a new current key. The record still names key1, so pruning must keep it.
	key2 := newPepperKey([]byte("second-key-material-32-bytes!!!"))
	ring.add(key2)
	if ok, err := writer.VerifyUser("alice", "correct-horse-battery"); err != nil || !ok {
		t.Fatalf("VerifyUser after rotation = %v, %v, want true, nil", ok, err)
	}
	if _, ok := ring.KeyByID(key1.ID); !ok {
		t.Fatal("a kid a stored credential names must survive a rotation")
	}
}
