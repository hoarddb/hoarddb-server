package server

import (
	"encoding/base64"
	"github.com/hoarddb/hoarddb-server/authrules"
	"github.com/hoarddb/hoarddb-server/transport"
	"strings"
	"testing"
	"time"
)

// rootRecord is a valid minimal record for round-trip and validation tests. It came here from the
// users.json tests (deleted with the users.json store, cluster-always-on step A3): this file is its
// only remaining user.
func rootRecord(username string) UserRecord {
	return UserRecord{
		Username: username,
		Roles:    []Grant{{Role: "root", DB: "*"}},
		Credentials: CredentialMaterial{
			Algo:      CredentialAlgo,
			Salt:      testSalt("salt"),
			MaskNonce: base64.StdEncoding.EncodeToString(make([]byte, 16)),
			StoredKey: testHash("stored"),
			ServerKey: testHash("server"),
			Params:    defaultArgon2Params(),
			PepperKID: "deadbeef",
		},
		Enabled:           true,
		CreatedAt:         time.Unix(1_700_000_000, 0).UTC(),
		PasswordChangedAt: time.Unix(1_700_000_000, 0).UTC(),
	}
}

// workFactorCase is one credential work factor and whether the clamp must
// accept it. The bounds are the client window (authrules.MinArgon2Iterations to
// authrules.MaxArgon2Iterations).
type workFactorCase struct {
	name     string
	params   Argon2Params
	accepted bool
}

func workFactorCases(inWindow Argon2Params) []workFactorCase {
	withIterations := func(iterations uint32) Argon2Params {
		params := inWindow
		params.Iterations = iterations
		return params
	}
	return []workFactorCase{
		{"inside the window", inWindow, true},
		{"floor", withIterations(authrules.MinArgon2Iterations), true},
		{"below the floor", withIterations(authrules.MinArgon2Iterations - 1), false},
		{"at the ceiling", withIterations(authrules.MaxArgon2Iterations), true},
		{"over the ceiling", withIterations(authrules.MaxArgon2Iterations + 1), false},
		{"far over the ceiling", withIterations(1 << 30), false},
	}
}

// TestCredentialWorkFactorIsBoundedOnBothSides runs every work-factor field's
// window through each path that reaches the clamp: user create and user alter. A refusal names the field and its range.
func TestCredentialWorkFactorIsBoundedOnBothSides(t *testing.T) {
	configured := defaultArgon2Params()
	configured.Iterations = 5

	newManager := func(t *testing.T) *AuthManager {
		t.Helper()
		keyring, err := buildTestKeyring(t.TempDir(), discardLogger())
		if err != nil {
			t.Fatalf("buildTestKeyring: %v", err)
		}
		return NewAuthManager(AuthOptions{Keyring: keyring}, discardLogger())
	}
	material := func(name string, params Argon2Params) CredentialMaterial {
		return testMaterial(name, name, params)
	}
	paths := []struct {
		name string
		run  func(t *testing.T, params Argon2Params) error
	}{
		{"validator", func(_ *testing.T, params Argon2Params) error {
			return validateCredentialMaterial(material("v", params))
		}},
		{"create", func(t *testing.T, params Argon2Params) error {
			return newManager(t).CreateUser("alice", material("alice", params), []Grant{{Role: "reader", DB: "app"}}, true)
		}},
		{"alter", func(t *testing.T, params Argon2Params) error {
			am := newManager(t)
			if err := am.CreateUser("alice", material("alice", configured), []Grant{{Role: "reader", DB: "app"}}, true); err != nil {
				t.Fatalf("create alice at the configured default: %v", err)
			}
			replacement := material("alice-2", params)
			_, err := am.AlterUser(AlterSpec{Username: "alice", Credential: &replacement, Version: am.Version()})
			return err
		}},
	}

	for _, path := range paths {
		for _, tc := range workFactorCases(configured) {
			t.Run(path.name+"/"+tc.name, func(t *testing.T) {
				err := path.run(t, tc.params)
				switch {
				case tc.accepted && err != nil:
					t.Fatalf("refused, want accepted: %v", err)
				case !tc.accepted && err == nil:
					t.Fatalf("accepted iterations %d, want a refusal", tc.params.Iterations)
				case !tc.accepted && !strings.Contains(err.Error(), "iterations"):
					t.Fatalf("refusal %q does not name the field", err)
				case !tc.accepted && !strings.Contains(err.Error(), "a cluster accepts 3 to 6"):
					t.Fatalf("refusal %q does not name the permitted range 3 to 6", err)
				}
			})
		}
	}
}

// TestUserCredentialSaltMustDecodeAndMatchSaltLen pins BUG-0629: a salt the
// server cannot decode, or whose decoded length is not params.salt_len (and at
// least the 16-byte floor), is refused at create and at alter. Before the fix
// the account was stored and then could never log in.
func TestUserCredentialSaltMustDecodeAndMatchSaltLen(t *testing.T) {
	raw := func(length int) string { return base64.StdEncoding.EncodeToString(make([]byte, length)) }
	withSaltLen := func(saltLen int) func(*CredentialMaterial) {
		return func(material *CredentialMaterial) {
			material.Salt = raw(saltLen)
			material.Params.SaltLen = saltLen
		}
	}
	cases := []struct {
		name    string
		mutate  func(*CredentialMaterial)
		wantErr string // empty: accepted
	}{
		{"good", func(*CredentialMaterial) {}, ""},
		{"undecodable", func(m *CredentialMaterial) { m.Salt = "not*base64!" }, "salt must be standard base64"},
		{"decoded shorter than salt_len", func(m *CredentialMaterial) { m.Salt = raw(4) }, "decodes to 4 bytes"},
		{"decoded longer than salt_len", func(m *CredentialMaterial) { m.Salt = raw(64) }, "decodes to 64 bytes"},
		{"decoded below the floor, salt_len agrees", withSaltLen(8), "its salt is 8 bytes and a cluster accepts 16 to 64"},
	}
	newManager := func(t *testing.T) *AuthManager {
		t.Helper()
		keyring, err := buildTestKeyring(t.TempDir(), discardLogger())
		if err != nil {
			t.Fatalf("buildTestKeyring: %v", err)
		}
		return NewAuthManager(AuthOptions{Keyring: keyring}, discardLogger())
	}
	derive := func(t *testing.T, password string) CredentialMaterial {
		t.Helper()
		return legacyCredentialMaterial(testCredential(t, password))
	}
	reader := []Grant{{Role: "reader", DB: "app"}}

	for _, tc := range cases {
		t.Run("create/"+tc.name, func(t *testing.T) {
			material := derive(t, "pw")
			tc.mutate(&material)
			am := newManager(t)
			err := am.CreateUser("alice", material, reader, true)
			assertSaltRefusal(t, err, tc.wantErr)
			if _, stored := am.users["alice"]; stored != (tc.wantErr == "") {
				t.Fatalf("account stored = %v after create with wantErr %q", stored, tc.wantErr)
			}
		})
		t.Run("alter/"+tc.name, func(t *testing.T) {
			am := newManager(t)
			if err := am.CreateUser("alice", derive(t, "old-pw"), reader, true); err != nil {
				t.Fatalf("create alice: %v", err)
			}
			replacement := derive(t, "new-pw")
			tc.mutate(&replacement)
			_, err := am.AlterUser(AlterSpec{Username: "alice", Credential: &replacement, Version: am.Version()})
			assertSaltRefusal(t, err, tc.wantErr)
			if tc.wantErr == "" {
				return
			}
			ok, verifyErr := am.VerifyUser("alice", "old-pw")
			if verifyErr != nil || !ok {
				t.Fatalf("refused alter locked the account: ok=%v err=%v", ok, verifyErr)
			}
		})
	}
}

func assertSaltRefusal(t *testing.T, err error, wantErr string) {
	t.Helper()
	if wantErr == "" {
		if err != nil {
			t.Fatalf("refused, want accepted: %v", err)
		}
		return
	}
	if err == nil {
		t.Fatalf("accepted, want a refusal containing %q", wantErr)
	}
	if got := codeFor(err); got != transport.ErrInvalidArgument {
		t.Fatalf("code = %v, want INVALID_ARGUMENT: %v", got, err)
	}
	if !strings.Contains(err.Error(), wantErr) {
		t.Fatalf("refusal %q does not contain %q", err, wantErr)
	}
}
