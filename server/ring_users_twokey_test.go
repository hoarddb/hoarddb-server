package server

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/authscram"
	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
	"github.com/hoarddb/hoarddb-server/transport"
)

// twoKeyBody is a create_user body for name in the wire's one canonical layout, written member by
// member as a driver writes it, so these tests stay apart from the Go types of the wire package.
func twoKeyBody(t *testing.T, name string, fence int64, credential bson.D) []byte {
	t.Helper()
	body, err := bson.Marshal(bson.D{{Key: "cmd", Value: wire.AdminCreateUser}, {Key: "name", Value: name}, {Key: "expect_drop_seq", Value: fence},
		{Key: "roles", Value: bson.A{}}, {Key: "credential", Value: credential}})
	if err != nil {
		t.Fatal(err)
	}
	return body
}

// twoKeyDerivation is what a client does with a password: Argon2id at the default work factor,
// then the two keys. The salted password itself never leaves this function.
func twoKeyDerivation(t *testing.T, password string) (salt []byte, keys authscram.Keys) {
	t.Helper()
	salt = []byte("twokey-test-salt")
	keys, err := authscram.Derive([]byte(password), salt, scramParams(defaultArgon2Params()))
	if err != nil {
		t.Fatal(err)
	}
	return salt, keys
}

func twoKeyCredentialDoc(salt, storedKey, serverKey []byte) bson.D {
	return bson.D{{Key: "algo", Value: "scram-argon2id"}, {Key: "salt", Value: salt}, {Key: "stored_key", Value: storedKey}, {Key: "server_key", Value: serverKey},
		{Key: "memory", Value: int64(defaultArgon2Params().Memory)}, {Key: "iterations", Value: int64(defaultArgon2Params().Iterations)},
		{Key: "parallelism", Value: int32(defaultArgon2Params().Parallelism)}}
}

// TestACreateUserWithTheTwoKeysLogsInAndTheHashFormIsRefused: on a one-voter node a create_user
// that carries stored_key and server_key makes an account the
// password logs in to, and the staged argon2id credential, whose hash is SaltedPassword, is
// refused before anything is stored. Break: take the hash again; red.
func TestACreateUserWithTheTwoKeysLogsInAndTheHashFormIsRefused(t *testing.T) {
	qs, _, root := ringComposeServer(t)
	salt, keys := twoKeyDerivation(t, "ada-password-1")
	fence := u1DropSeq(t, root)

	frame := root.ringSend(transport.OpRingAdmin, twoKeyBody(t, "ada", fence, twoKeyCredentialDoc(salt, keys.StoredKey[:], keys.ServerKey[:])))
	if frame.Opcode != transport.OpRingReply {
		t.Fatalf("a create_user with the two keys was answered %s %q", frame.Opcode, frame.Payload)
	}
	u1Login(t, qs, "ada", "ada-password-1")

	staged := bson.D{{Key: "algo", Value: "argon2id"}, {Key: "salt", Value: salt}, {Key: "hash", Value: keys.ClientKey[:]},
		{Key: "memory", Value: int64(defaultArgon2Params().Memory)}, {Key: "iterations", Value: int64(defaultArgon2Params().Iterations)},
		{Key: "parallelism", Value: int32(defaultArgon2Params().Parallelism)}}
	refusal := ringAdminRefusal(t, root.ringSend(transport.OpRingAdmin, twoKeyBody(t, "bob", fence, staged)), cluster.CodeInvalidArgument)
	if !strings.Contains(refusal.Message, "stored_key") || !strings.Contains(refusal.Message, "scram-argon2id") {
		t.Errorf("the refusal does not name the form to send: %q", refusal.Message)
	}
	if _, exists := qs.core.auth.UserInfo("bob"); exists {
		t.Error("a create_user with a hash stored an account")
	}
}

// TestAMemberTakesTheTwoKeysAndMasksThem: the same on a cluster member, where
// the node masks both keys and proposes the row: the account logs in and the row carries no
// salted password. Break: take the hash again; red.
func TestAMemberTakesTheTwoKeysAndMasksThem(t *testing.T) {
	qs, root := clusterUsersServer(t)
	salt, keys := twoKeyDerivation(t, "ada-password-1")
	fence := u1DropSeq(t, root)
	frame := root.ringSend(transport.OpRingAdmin, twoKeyBody(t, "ada", fence, twoKeyCredentialDoc(salt, keys.StoredKey[:], keys.ServerKey[:])))
	if frame.Opcode != transport.OpRingReply {
		t.Fatalf("a create_user with the two keys was answered %s %q", frame.Opcode, frame.Payload)
	}
	u1Login(t, qs, "ada", "ada-password-1")
	for _, row := range qs.ringNode.Users().Users {
		if row.Name == "ada" && (string(row.StoredKey) == string(keys.StoredKey[:]) || string(row.ServerKey) == string(keys.ServerKey[:])) {
			t.Error("the row of a member stores a key unmasked")
		}
	}
}

// TestNoCodeOutsideAuthscramHandlesASaltedPassword: [GUARD: one package owns the derivation]
// SaltedPassword exists only inside authscram.Derive, which wipes it, and Argon2id runs on a
// password only inside authscram. No non-test file of any package of this module outside
// authscram imports golang.org/x/crypto/argon2 (so a renamed import or a new call cannot slip
// past), and none calls authscram.SaltedPassword or KeysFromSaltedPassword, so no path can
// receive a SaltedPassword from the admin wire or store one, and no second derivation can drift
// from the first. Break: add either call, or an argon2 import, to any non-test file; red.
func TestNoCodeOutsideAuthscramHandlesASaltedPassword(t *testing.T) {
	const moduleRoot = ".."
	scanned := 0
	err := filepath.WalkDir(moduleRoot, func(path string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if entry.IsDir() {
			// gen-testvectors is a build-time tool, not part of any server or client binary: it
			// writes the salted password into the vector file on purpose, so a driver's
			// arithmetic can be checked against RFC 7677 and a pinned Argon2id row.
			switch entry.Name() {
			case "authscram", "gen-testvectors", "vendor", "testdata", ".git":
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		scanned++
		parsed, err := parser.ParseFile(token.NewFileSet(), path, nil, 0)
		if err != nil {
			return fmt.Errorf("parsing %s: %w", path, err)
		}
		for _, imported := range parsed.Imports {
			if strings.Contains(imported.Path.Value, "x/crypto/argon2") {
				t.Errorf("%s imports %s: only authscram may run Argon2id on a password", path, imported.Path.Value)
			}
		}
		ast.Inspect(parsed, func(node ast.Node) bool {
			selector, ok := node.(*ast.SelectorExpr)
			if !ok {
				return true
			}
			switch selector.Sel.Name {
			case "KeysFromSaltedPassword", "SaltedPassword", "IDKey":
				t.Errorf("%s uses %s: only authscram may derive from a password", path, selector.Sel.Name)
			}
			return true
		})
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if scanned < 100 {
		t.Fatalf("scanned only %d non-test files under %s: the walk is not reaching the module", scanned, moduleRoot)
	}
}
