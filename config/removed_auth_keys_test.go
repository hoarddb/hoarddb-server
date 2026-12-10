package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// removedAuthKeyCases are the settings that only shaped login tokens, and the work-factor
// settings. A login is a challenge-response exchange now, so none of
// them reaches anything.
var removedAuthKeyCases = []struct{ key, env, value string }{
	{"auth.token_expiry_hours", "", "24"},
	{"auth.token_ttl_seconds", "HOARDDB_TOKEN_TTL", "900"},
	{"auth.token_max_lifetime_hours", "HOARDDB_TOKEN_MAX_LIFETIME", "12"},
	{"auth.auth_skew_seconds", "HOARDDB_AUTH_SKEW", "60"},
	{"auth.auth_keyring_window_seconds", "HOARDDB_AUTH_KEYRING_WINDOW", "1800"},
	// Every credential is derived at the client's fixed work factor since final review F2: a
	// node-configured one could only make an unknown name's challenge differ from a real account's.
	{"auth.argon2_memory", "", "131072"},
	{"auth.argon2_iterations", "", "4"},
	{"auth.argon2_parallelism", "", "2"},
	{"auth.argon2_salt_length", "", "32"},
	{"auth.argon2_hash_length", "", "32"},
}

// TestRemovedTokenKeysRefusedAtStart: a file or an environment that still sets a token-era
// setting is refused at start, naming the key, what is true now and the exact fix. Before the
// first release there is no alias, so ignoring it would hide a setting the operator thinks works.
func TestRemovedTokenKeysRefusedAtStart(t *testing.T) {
	for _, removed := range removedAuthKeyCases {
		name := strings.TrimPrefix(removed.key, "auth.")
		t.Run("file "+removed.key, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "config.yaml")
			if err := os.WriteFile(path, []byte("auth:\n  "+name+": "+removed.value+"\n"), 0o600); err != nil {
				t.Fatalf("write config: %v", err)
			}
			_, err := Load(path)
			assertRemovedAuthRefusal(t, err, removed.key, "Remove it from the configuration file")
		})
		if removed.env == "" {
			continue
		}
		t.Run("env "+removed.env, func(t *testing.T) {
			t.Setenv(removed.env, removed.value)
			_, err := Load("")
			assertRemovedAuthRefusal(t, err, removed.key, "Unset "+removed.env)
			if err != nil && !strings.Contains(err.Error(), removed.env) {
				t.Errorf("refusal does not name the variable %s: %v", removed.env, err)
			}
		})
	}
}

func assertRemovedAuthRefusal(t *testing.T, err error, key, fix string) {
	t.Helper()
	if err == nil {
		t.Fatalf("Load accepted %s; it must be refused", key)
	}
	for _, want := range []string{`Key "` + key + `"`, "no longer a setting", fix} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("refusal for %s lacks %q:\n%v", key, want, err)
		}
	}
}

// TestRemovedAuthKeysAreNotFields keeps the removed keys out of the struct: a key that is both
// removed and still a field would be accepted by the YAML decoder before the refusal could run.
func TestRemovedAuthKeysAreNotFields(t *testing.T) {
	accepted := " " + strings.Join(configSections()["config.AuthConfig"].keys, " ") + " "
	for _, removed := range removedAuthKeyCases {
		if strings.Contains(accepted, " "+strings.TrimPrefix(removed.key, "auth.")+" ") {
			t.Errorf("%s is still an AuthConfig field", removed.key)
		}
	}
	for _, kept := range []string{"auth_deployment_id", "auth_max_derivations"} {
		if !strings.Contains(accepted, " "+kept+" ") {
			t.Errorf("%s is no longer an AuthConfig field; the owner kept it", kept)
		}
	}
}
