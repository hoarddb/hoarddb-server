package server

import (
	"bytes"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"
)

// TestUserReplyNamesTheLoginGeneration: the user reply row shows the counter as login_generation,
// the name of the record's field, and carries no "epoch" (which is the membership epoch elsewhere).
func TestUserReplyNamesTheLoginGeneration(t *testing.T) {
	encoded, err := bson.Marshal(UserInfo{Username: "ada"})
	if err != nil {
		t.Fatal(err)
	}
	var row bson.M
	if err := bson.Unmarshal(encoded, &row); err != nil {
		t.Fatal(err)
	}
	if _, has := row["epoch"]; has {
		t.Errorf("the user reply still carries an epoch key: %v", row)
	}
	if _, has := row["login_generation"]; !has {
		t.Errorf("the user reply carries no login_generation key: %v", row)
	}
}

// TestUsersJSONRecordHasNoEpoch: the per-user epoch was the token
// revocation counter, and tokens are gone, so a users.json record carries no "epoch" key, neither
// when an account is first written nor after a password change, and UserRecord has no field to
// carry one. Sessions still end on a password change through login_generation.
func TestUsersJSONRecordHasNoEpoch(t *testing.T) {
	if _, has := reflect.TypeOf(UserRecord{}).FieldByName("Epoch"); has {
		t.Error("UserRecord still has an Epoch field")
	}
	keyring, err := BuildKeyring(t.TempDir(), discardLogger())
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), UsersFileName)
	am := NewAuthManager(AuthOptions{Keyring: keyring, UsersPath: path}, discardLogger())
	if err := am.SeedRootUser("root", gap50Password); err != nil {
		t.Fatal(err)
	}
	if err := am.SetPassword("root", "another-password-1"); err != nil {
		t.Fatal(err)
	}
	sealedFile, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	written, err := decryptConfigDispatch(sealedFile, keyring, nil)
	if err != nil {
		t.Fatalf("open users.json: %v", err)
	}
	if bytes.Contains(written, []byte(`"epoch"`)) {
		t.Errorf("users.json still carries an epoch key:\n%s", written)
	}
	if !bytes.Contains(written, []byte(`"login_generation"`)) {
		t.Errorf("a password change left no login_generation in users.json, so nothing ends the old sessions:\n%s", written)
	}
}
