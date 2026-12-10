package cluster

import (
	"bytes"
	"reflect"
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson/bsontype"
	"github.com/hoarddb/hoarddb-bson/x/bsonx/bsoncore"
)

// TestUserRowRoundTripsWithoutHashOrEpoch pins the stored record of challenge-response spec §3.1 in the replicated state:
// a row carries algo "scram-argon2id", its salt, the 16-byte mask nonce the proposing node drew and
// the masked StoredKey and ServerKey, and no hash. It travels through the state document and the
// snapshot byte for byte; a row whose key or nonce has another length is refused on both sides.
// The epoch field is gone with the tokens it revoked (§3.1, §3.4): neither the struct nor the row carries it.
func TestUserRowRoundTripsWithoutHashOrEpoch(t *testing.T) {
	st := userTestState()
	raw, err := EncodeSnapshot(st)
	if err != nil {
		t.Fatalf("EncodeSnapshot: %v", err)
	}
	got, err := DecodeSnapshot(raw)
	if err != nil {
		t.Fatalf("DecodeSnapshot: %v", err)
	}
	if !reflect.DeepEqual(got.Users, st.Users) {
		t.Fatalf("snapshot round trip changed the rows:\n got %+v\nwant %+v", got.Users, st.Users)
	}
	if UserAlgo != "scram-argon2id" {
		t.Errorf("UserAlgo = %q, want scram-argon2id", UserAlgo)
	}

	body, err := EncodeClusterState(st)
	if err != nil {
		t.Fatalf("EncodeClusterState: %v", err)
	}
	rows, err := bsoncore.Document(body).LookupErr("users")
	if err != nil {
		t.Fatalf("the state has no users field: %v", err)
	}
	values, err := rows.Array().Values()
	if err != nil || len(values) == 0 {
		t.Fatalf("users array: %v (%d rows)", err, len(values))
	}
	row := values[0].Document()
	if _, err := row.LookupErr("hash"); err == nil {
		t.Error("a user row still carries hash")
	}
	if _, err := row.LookupErr("epoch"); err == nil {
		t.Error("a user row still carries epoch, the token revocation counter")
	}
	if _, has := reflect.TypeOf(UserRow{}).FieldByName("Epoch"); has {
		t.Error("UserRow still has an Epoch field")
	}
	for key, length := range map[string]int{"mask_nonce": 16, "stored_key": 32, "server_key": 32} {
		value, err := row.LookupErr(key)
		if err != nil {
			t.Errorf("a user row has no %s: %v", key, err)
			continue
		}
		subtype, payload, ok := value.BinaryOK()
		if !ok || subtype != bsontype.BinaryGeneric || len(payload) != length {
			t.Errorf("%s is subtype %d of %d bytes, want generic binary of %d", key, subtype, len(payload), length)
		}
	}

	for name, mutate := range map[string]func(*UserRow){
		"a 15-byte mask nonce": func(r *UserRow) { r.MaskNonce = r.MaskNonce[:15] },
		"a 31-byte stored key": func(r *UserRow) { r.StoredKey = r.StoredKey[:31] },
		"a 33-byte server key": func(r *UserRow) { r.ServerKey = append(bytes.Clone(r.ServerKey), 0) },
		"the old algorithm":    func(r *UserRow) { r.Algo = "argon2id" },
	} {
		bad := userTestState()
		bad.Users = append([]UserRow(nil), bad.Users...)
		mutate(&bad.Users[0])
		if _, err := EncodeClusterState(bad); err == nil {
			t.Errorf("%s: the state encoded a row this build cannot keep", name)
		}
	}
}

// TestUserCommandCarriesTheMaskNonce pins the command body of challenge-response spec §3.1: USER_CREATE,
// USER_ALTER and USER_BOOTSTRAP carry the mask nonce the proposer drew, so every member's apply
// writes the same row; a credential without it, or with a hash, is refused by its shape.
func TestUserCommandCarriesTheMaskNonce(t *testing.T) {
	fx := newUserFixture(t)
	body := fx.createBody("root", "ada")
	fx.apply(CommandUserCreate, body.Encode())
	row := fx.row("ada")
	if !bytes.Equal(row.MaskNonce, body.Credential.MaskNonce) || !bytes.Equal(row.StoredKey, body.Credential.StoredKey) ||
		!bytes.Equal(row.ServerKey, body.Credential.ServerKey) || row.Algo != UserAlgo {
		t.Fatalf("the row does not hold the command's credential: %+v", row)
	}

	alter := fx.alterBody("root", "ada")
	fresh := fx.cred()
	alter.Credential, alter.PasswordChangedMs = &fresh, 5
	fx.apply(CommandUserAlter, alter.Encode())
	if got := fx.row("ada"); !bytes.Equal(got.MaskNonce, fresh.MaskNonce) || !bytes.Equal(got.StoredKey, fresh.StoredKey) {
		t.Fatalf("the alter did not install the new credential and its nonce: %+v", got)
	}

	short := fx.createBody("root", "bob")
	short.Credential.MaskNonce = short.Credential.MaskNonce[:8]
	wantMention(t, fx.refuse(CommandUserCreate, short.Encode()), CodeInvalidArgument, "mask_nonce")
}

// TestAlterPasswordRotatesSaltInTheCluster is the cluster half of TestAlterPasswordRotatesSalt
// (M15): a USER_ALTER that sets a credential with the row's own salt is refused, so a password
// change always takes a fresh salt and a client's old keys stop fitting.
func TestAlterPasswordRotatesSaltInTheCluster(t *testing.T) {
	fx := newUserFixture(t)
	fx.create("root", "ada")
	alter := fx.alterBody("root", "ada")
	same := fx.cred()
	same.Salt = bytes.Clone(fx.row("ada").Salt)
	alter.Credential, alter.PasswordChangedMs = &same, 5
	wantMention(t, fx.refuse(CommandUserAlter, alter.Encode()), CodeConflict, "salt")
}

// TestLevelSevenCarriesChallengeResponseLogins pins challenge-response spec §3.6: v1.3 has no path from v1.2, so no build
// opens a directory below level 7, and level 7 keeps its row in the table. Level 8 is the next release's (the removal rules),
// so the build declares the range 7 to 8.
func TestLevelSevenCarriesChallengeResponseLogins(t *testing.T) {
	if StateLevel != 8 {
		t.Fatalf("StateLevel = %d, want 8 (level 7 is challenge-response logins; level 8 the removal rules)", StateLevel)
	}
	if FirstRollingLevel() != 7 {
		t.Errorf("FirstRollingLevel() = %d, want 7: a v1.2 directory must be refused, not opened", FirstRollingLevel())
	}
	if got := BuildStateRange(); got.Min != 7 || got.Max != 8 || got.Writes != 8 {
		t.Errorf("BuildStateRange() = %+v, want 7 to 8", got)
	}
	found := false
	for _, row := range StateVersions() {
		if row.Level != 7 {
			continue
		}
		found = true
		if row.FirstRelease != "" && row.FirstRelease != "1.3" {
			t.Errorf("level 7 records release %q; it ships first in 1.3", row.FirstRelease)
		}
	}
	if !found {
		t.Error("stateVersions has no row for level 7")
	}
}
