package config

import (
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"sort"
	"strings"
	"testing"
	"time"
)

// keysSourceDirs are the packages that read HOARDDB_ variables, relative to this one.
var keysSourceDirs = []string{".", "../cmd/server", "../server", "../cluster"}

// keysNotSettings are variables a source file names that Keys is right to leave out,
// each with the reason. A new entry is a decision, so it carries its why.
var keysNotSettings = map[string]string{
	"HOARDDB_CLUSTER_TOKEN":      "read only to warn that this release ignores it (cmd/server/main.go); a setting that does nothing is not one",
	"HOARDDB_CLUSTER_TOKEN_FILE": "read only to warn that this release ignores it (cmd/server/main.go); a setting that does nothing is not one",
}

var envLiteral = regexp.MustCompile(`"(HOARDDB_[A-Z0-9_]+)"`)

// sourceEnvLiterals returns every HOARDDB_ string literal in the non-test Go sources
// of keysSourceDirs, with the first file that names it.
func sourceEnvLiterals(t *testing.T) map[string]string {
	t.Helper()
	found := map[string]string{}
	for _, dir := range keysSourceDirs {
		err := filepath.WalkDir(dir, func(path string, entry fs.DirEntry, walkErr error) error {
			if walkErr != nil {
				return walkErr
			}
			if entry.IsDir() && path != dir {
				return filepath.SkipDir
			}
			if entry.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
				return nil
			}
			source, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			for _, match := range envLiteral.FindAllSubmatch(source, -1) {
				if _, seen := found[string(match[1])]; !seen {
					found[string(match[1])] = path
				}
			}
			return nil
		})
		if err != nil {
			t.Fatalf("scanning %s for HOARDDB_ variables: %v", dir, err)
		}
	}
	return found
}

// TestKeysNameEveryEnvironmentVariableTheSourceReads is the completeness gate. It
// reads the source files, not the struct tags Keys itself walks, so a variable the
// server reads by hand (HOARDDB_ROOT_PASSWORD_FILE, HOARDDB_CONFIG) cannot go
// missing from the manifest without this failing. Every HOARDDB_ literal must be a
// listed key, a removed key, or named in keysNotSettings with a reason.
func TestKeysNameEveryEnvironmentVariableTheSourceReads(t *testing.T) {
	listed := map[string]bool{}
	for _, key := range Keys() {
		if key.Env == "" {
			continue
		}
		if listed[key.Env] {
			t.Errorf("%s is listed twice", key.Env)
		}
		listed[key.Env] = true
	}
	removed := map[string]bool{}
	for _, key := range removedClusterKeys {
		removed[key.env] = true
	}
	for _, key := range removedSeedKeys {
		removed[key.env] = true
	}
	for _, key := range removedAuthKeys {
		removed[key.env] = true
	}
	for _, key := range removedTCPKeys {
		removed[key.env] = true
	}

	read := sourceEnvLiterals(t)
	var missing []string
	for env, file := range read {
		if !listed[env] && !removed[env] && keysNotSettings[env] == "" {
			missing = append(missing, env+" ("+file+")")
		}
	}
	sort.Strings(missing)
	if len(missing) > 0 {
		t.Errorf("the source reads %d variables Keys does not list, and no removed or excluded entry names them: %s",
			len(missing), strings.Join(missing, ", "))
	}
	for env := range keysNotSettings {
		if _, ok := read[env]; !ok {
			t.Errorf("keysNotSettings names %s, which no source file reads any more; delete the entry", env)
		}
		if listed[env] {
			t.Errorf("%s is both listed by Keys and excluded as not a setting", env)
		}
	}
	for env := range listed {
		if _, ok := read[env]; !ok {
			t.Errorf("Keys lists %s, which no source file names", env)
		}
	}
}

// TestKeysCarryThePathTheTypeAndTheDefault: a key reads as its yaml path, its
// environment variable, its type and the default DefaultConfig holds, so a tool
// can write the setting either way without opening the source.
func TestKeysCarryThePathTheTypeAndTheDefault(t *testing.T) {
	byEnv := map[string]Key{}
	for _, key := range Keys() {
		byEnv[key.Env] = key
	}
	maxConns, ok := byEnv["HOARDDB_MAX_CONNS"]
	if !ok {
		t.Fatal("Keys has no HOARDDB_MAX_CONNS")
	}
	if maxConns.YAML != "server.max_conns" || maxConns.Type != "integer" || maxConns.Default != "1000" {
		t.Errorf("HOARDDB_MAX_CONNS is %+v, want yaml server.max_conns, type integer, default 1000", maxConns)
	}
	// A setting only the file carries has a path and no variable.
	fileOnly := false
	for _, key := range Keys() {
		if key.YAML == "encryption.key_command" && key.Env == "" && key.Type == "list" {
			fileOnly = true
		}
	}
	if !fileOnly {
		t.Error("Keys has no file-only entry encryption.key_command of type list")
	}
	if auto := byEnv["HOARDDB_AUTO_REBALANCE"]; auto.Type != "boolean" {
		t.Errorf("HOARDDB_AUTO_REBALANCE type is %q, want boolean", auto.Type)
	}
}

// TestKeysLeaveMachineDependentDefaultsEmpty: auth_max_derivations is
// GOMAXPROCS on the machine that loads the config, so the help card must not
// pin one host's CPU count as its default.
func TestKeysLeaveMachineDependentDefaultsEmpty(t *testing.T) {
	byEnv := map[string]Key{}
	for _, key := range Keys() {
		byEnv[key.Env] = key
	}
	key, ok := byEnv["HOARDDB_AUTH_MAX_DERIVATIONS"]
	if !ok {
		t.Fatal("Keys has no HOARDDB_AUTH_MAX_DERIVATIONS")
	}
	if key.Default != "" {
		t.Errorf("HOARDDB_AUTH_MAX_DERIVATIONS carries default %q, want empty because it is worked out from the machine", key.Default)
	}
}

// TestKeysNeverCarryASecretDefault pins one fact: DefaultConfig holds no root
// password, so the manifest prints none. It does not guard the walk. Keys prints
// whatever default a field holds and has no notion of a secret, so a password given
// a default in DefaultConfig, or a new secret field with one, would pass through; a
// reviewer of such a change has to catch it, and this test fails only for the root
// password.
func TestKeysNeverCarryASecretDefault(t *testing.T) {
	for _, key := range Keys() {
		if key.Env != "HOARDDB_ROOT_PASSWORD" {
			continue
		}
		if key.Default != "" {
			t.Errorf("HOARDDB_ROOT_PASSWORD carries the default %q; a password has none", key.Default)
		}
		if key.YAML != "" {
			t.Errorf("HOARDDB_ROOT_PASSWORD has the yaml path %q; the file never carries it", key.YAML)
		}
	}
}

// TestKeyTypeNamesADurationAsADuration: a time.Duration is an int64 to reflect, but a
// file holds it as "30s", so calling it "integer" would send a reader the wrong text.
func TestKeyTypeNamesADurationAsADuration(t *testing.T) {
	type withDuration struct {
		Timeout time.Duration
		Count   int64
		Pointer *time.Duration
	}
	fields := reflect.TypeOf(withDuration{})
	for _, tc := range []struct{ field, want string }{
		{"Timeout", "duration"},
		{"Count", "integer"},
		{"Pointer", "duration"},
	} {
		field, _ := fields.FieldByName(tc.field)
		if got := keyType(field.Type); got != tc.want {
			t.Errorf("keyType(%s) = %q, want %q", tc.field, got, tc.want)
		}
	}
}

// TestKeysAreSorted: two builds print the same order.
func TestKeysAreSorted(t *testing.T) {
	keys := Keys()
	for i := 1; i < len(keys); i++ {
		a, b := keys[i-1].YAML+"\x00"+keys[i-1].Env, keys[i].YAML+"\x00"+keys[i].Env
		if a >= b {
			t.Errorf("key %d (%q) does not sort after %q", i, b, a)
		}
	}
}
