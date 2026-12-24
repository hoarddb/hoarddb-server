package wire

import (
	"bytes"
	"reflect"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"
)

// twoKeyCreate is a create_user body whose credential member is credential, in the one canonical layout.
func twoKeyCreate(t *testing.T, credential bson.D) []byte {
	t.Helper()
	raw, err := bson.Marshal(bson.D{{Key: "cmd", Value: AdminCreateUser}, {Key: "name", Value: "ada"}, {Key: "expect_drop_seq", Value: int64(0)},
		{Key: "roles", Value: bson.A{}}, {Key: "credential", Value: credential}})
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func twoKeyCredential(algo string, keys ...bson.E) bson.D {
	credential := bson.D{{Key: "algo", Value: algo}, {Key: "salt", Value: bytes.Repeat([]byte{7}, 16)}}
	credential = append(credential, keys...)
	return append(credential, bson.E{Key: "memory", Value: int64(65536)}, bson.E{Key: "iterations", Value: int64(3)}, bson.E{Key: "parallelism", Value: int32(4)})
}

// TestACredentialOnTheAdminWireCarriesTheTwoKeysAndNoHash: the challenge-response login spec: a create_user whose
// credential is algo scram-argon2id with stored_key and server_key is accepted whole; the staged
// argon2id credential with a hash (SaltedPassword, which can log in) is refused, naming the
// two keys the client must send instead. Break: take the hash form again; red.
func TestACredentialOnTheAdminWireCarriesTheTwoKeysAndNoHash(t *testing.T) {
	storedKey, serverKey := bytes.Repeat([]byte{9}, 32), bytes.Repeat([]byte{5}, 32)
	got, err := DecodeRingAdmin(twoKeyCreate(t, twoKeyCredential("scram-argon2id",
		bson.E{Key: "stored_key", Value: storedKey}, bson.E{Key: "server_key", Value: serverKey})))
	if err != nil {
		t.Fatalf("the two-key credential was refused: %v", err)
	}
	credential := reflect.ValueOf(*got.User.Credential)
	if !bytes.Equal(credential.FieldByName("StoredKey").Bytes(), storedKey) || !bytes.Equal(credential.FieldByName("ServerKey").Bytes(), serverKey) {
		t.Errorf("the keys did not survive the decode: %+v", got.User.Credential)
	}

	_, err = DecodeRingAdmin(twoKeyCreate(t, twoKeyCredential("argon2id", bson.E{Key: "hash", Value: bytes.Repeat([]byte{9}, 32)})))
	if err == nil {
		t.Fatal("a credential carrying a hash was accepted")
	}
	for _, want := range []string{"argon2id", "scram-argon2id", "stored_key", "server_key"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("the refusal %q does not name %q", err, want)
		}
	}

	_, err = DecodeRingAdmin(twoKeyCreate(t, twoKeyCredential("scram-argon2id", bson.E{Key: "stored_key", Value: storedKey})))
	if err == nil {
		t.Error("a credential without a server_key was accepted")
	}
	_, err = DecodeRingAdmin(twoKeyCreate(t, twoKeyCredential("scram-argon2id",
		bson.E{Key: "stored_key", Value: storedKey[:31]}, bson.E{Key: "server_key", Value: serverKey})))
	if err == nil || !strings.Contains(err.Error(), "stored_key") {
		t.Errorf("a 31-byte stored_key gave %v, want a refusal naming stored_key", err)
	}
}

// TestAUserRowCarriesLoginGenerationAndNoEpoch: [GUARD: the row's old epoch member is gone]
// "epoch" means the membership epoch everywhere else on the wire, so the row's counter is
// login_generation; a row with the old key is malformed. Break: write or read "epoch"; red.
func TestAUserRowCarriesLoginGenerationAndNoEpoch(t *testing.T) {
	row := func(counterKey string) []byte {
		raw, err := bson.Marshal(bson.D{{Key: "cmd", Value: AdminDescribeUser}, {Key: "user_drop_seq", Value: int64(3)},
			{Key: "user", Value: bson.D{{Key: "name", Value: "ada"}, {Key: "roles", Value: bson.A{}}, {Key: "enabled", Value: true},
				{Key: counterKey, Value: int64(2)}, {Key: "created_ms", Value: int64(1)}, {Key: "password_changed_ms", Value: int64(1)}, {Key: "revision", Value: int64(12)}}}})
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}
	good, err := DecodeRingAdminReply(row("login_generation"))
	if err != nil {
		t.Fatalf("a row with login_generation was refused: %v", err)
	}
	if got := reflect.ValueOf(*good.Users.User).FieldByName("LoginGeneration"); !got.IsValid() || got.Int() != 2 {
		t.Errorf("LoginGeneration of the decoded row is %v, want 2", got)
	}
	encoded, err := EncodeRingAdminReply(good)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(encoded, []byte("epoch")) {
		t.Error("an encoded user row still carries an epoch key")
	}
	if _, err := DecodeRingAdminReply(row("epoch")); err == nil {
		t.Error("a row with the old epoch key was accepted")
	}
}
