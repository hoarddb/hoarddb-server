package server

import (
	"encoding/base64"
	"encoding/json"
	"github.com/hoarddb/hoarddb-server/authrules"
	"github.com/hoarddb/hoarddb-server/transport"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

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
// window through each path that reaches the clamp: user create, user alter and
// a file load. A refusal names the field and its range.
func TestCredentialWorkFactorIsBoundedOnBothSides(t *testing.T) {
	configured := defaultArgon2Params()
	configured.Iterations = 5

	newManager := func(t *testing.T) *AuthManager {
		t.Helper()
		keyring, err := BuildKeyring(t.TempDir(), discardLogger())
		if err != nil {
			t.Fatalf("BuildKeyring: %v", err)
		}
		return NewAuthManager(AuthOptions{Keyring: keyring}, discardLogger())
	}
	material := func(name string, params Argon2Params) CredentialMaterial {
		return testMaterial(name, name, params)
	}
	pushedConfig := func(params Argon2Params) *usersConfig {
		record := rootRecord("root")
		record.Credentials.Params = params
		return &usersConfig{FormatVersion: usersFormatVersion, Term: 3, Version: 9, Master: "m", Users: []UserRecord{record}}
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
		{"file load", func(t *testing.T, params Argon2Params) error {
			usersPath := filepath.Join(t.TempDir(), UsersFileName)
			encoded, err := json.Marshal(pushedConfig(params))
			if err != nil {
				t.Fatalf("marshal users file: %v", err)
			}
			if err := os.WriteFile(usersPath, encoded, 0o600); err != nil {
				t.Fatalf("write users file: %v", err)
			}
			_, err = newManager(t).LoadUsers(usersPath, nil)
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

// TestWorkFactorAboveDefaultSurvivesSave pins that a record at the top of the
// client window, above the default, survives a save and a reload: both judge a
// record against the window, not the default.
func TestWorkFactorAboveDefaultSurvivesSave(t *testing.T) {
	configured := defaultArgon2Params()
	configured.Iterations = authrules.MaxArgon2Iterations
	configured.Memory = authrules.MaxArgon2MemoryKiB

	dir := t.TempDir()
	usersPath := filepath.Join(dir, UsersFileName)
	keyring, err := BuildKeyring(t.TempDir(), discardLogger())
	if err != nil {
		t.Fatalf("BuildKeyring: %v", err)
	}
	newManager := func() *AuthManager {
		return NewAuthManager(AuthOptions{Keyring: keyring, UsersPath: usersPath}, discardLogger())
	}

	record := rootRecord("root")
	record.Credentials.Params = configured
	written := &usersConfig{FormatVersion: usersFormatVersion, Term: 2, Version: 5, Master: "m", Users: []UserRecord{record}}
	if err := written.Save(usersPath, usersSealing{}); err != nil {
		t.Fatalf("saving a record at the configured work factor: %v", err)
	}
	manager := newManager()
	if _, err := manager.LoadUsers(usersPath, nil); err != nil {
		t.Fatalf("loading the saved record: %v", err)
	}
	if err := manager.SnapshotConfig().Save(usersPath, usersSealing{}); err != nil {
		t.Fatalf("saving what the manager loaded: %v", err)
	}
	if _, err := newManager().LoadUsers(usersPath, nil); err != nil {
		t.Fatalf("reloading the saved config: %v", err)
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
		keyring, err := BuildKeyring(t.TempDir(), discardLogger())
		if err != nil {
			t.Fatalf("BuildKeyring: %v", err)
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

// TestAccountWithUnusableSaltDoesNotStopTheServer pins the BUG-0629 decision
// that only a write refuses a bad salt: a users file or pushed config that
// already holds one still loads (the account just cannot log in), because
// refusing would turn one stale record into a boot, save or replication outage.
func TestAccountWithUnusableSaltDoesNotStopTheServer(t *testing.T) {
	keyring, err := BuildKeyring(t.TempDir(), discardLogger())
	if err != nil {
		t.Fatalf("BuildKeyring: %v", err)
	}
	newManager := func() *AuthManager {
		return NewAuthManager(AuthOptions{Keyring: keyring}, discardLogger())
	}
	record := rootRecord("root")
	record.Credentials.Salt = "not*base64!"
	cfg := &usersConfig{FormatVersion: usersFormatVersion, Term: 3, Version: 9, Master: "m", Users: []UserRecord{record}}

	usersPath := filepath.Join(t.TempDir(), UsersFileName)
	encoded, err := json.Marshal(cfg)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if err := os.WriteFile(usersPath, encoded, 0o600); err != nil {
		t.Fatalf("write users file: %v", err)
	}
	if _, err := newManager().LoadUsers(usersPath, nil); err != nil {
		t.Fatalf("a users file with an unusable salt refused to load: %v", err)
	}
}
