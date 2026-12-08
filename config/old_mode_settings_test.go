package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestValidateRefusesTheOldModeSettingsInACodeBuiltConfig: a configuration that selected the
// earlier replicated mode is refused by Validate, which is the check Load, cmd/server and
// server.newService all run, so a caller that builds a Config in code is told the setting and
// the ring fix rather than building the mode. Break: drop the refusal from Validate.
func TestValidateRefusesTheOldModeSettingsInACodeBuiltConfig(t *testing.T) {
	cases := []struct {
		header  string
		edit    func(*Config)
		setting string
	}{
		{
			header:  "a replication factor above one",
			edit:    func(cfg *Config) { cfg.Server.ReplicationFactor = 2 },
			setting: "HOARDDB_REPLICATION_FACTOR=2",
		},
		{
			header:  "a seed list",
			edit:    func(cfg *Config) { cfg.HashRing.SeedNodes = []string{"node-b@127.0.0.1:4433"} },
			setting: "HOARDDB_SEED_NODES",
		},
	}
	for _, tc := range cases {
		t.Run(tc.header, func(t *testing.T) {
			cfg := DefaultConfig()
			cfg.Storage.DataDir = t.TempDir()
			tc.edit(cfg)

			err := cfg.Validate()
			if err == nil {
				t.Fatalf("Validate accepted %s, which selected the old replicated mode", tc.setting)
			}
			for _, want := range []string{
				tc.setting,
				"old replicated mode",
				"HOARDDB_CLUSTER_ENABLED=true",
				"create database <name> { replication_factor:",
			} {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("refusal %q does not contain %q", err, want)
				}
			}
		})
	}
}

// TestValidateRefusesARingNodeWithAReplicationFactorAboveOne: in ring mode the factor is a
// database option, so a factor above one is refused rather than silently keeping one copy.
func TestValidateRefusesARingNodeWithAReplicationFactorAboveOne(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Storage.DataDir = t.TempDir()
	cfg.Cluster.Enabled = true
	cfg.Server.ReplicationFactor = 3

	err := cfg.Validate()
	if err == nil {
		t.Fatal("Validate accepted a ring node with a replication factor of 3")
	}
	for _, want := range []string{
		"HOARDDB_REPLICATION_FACTOR=3",
		"create database <name> { replication_factor: 3 }",
		"unset HOARDDB_REPLICATION_FACTOR",
	} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("refusal %q does not contain %q", err, want)
		}
	}
	for _, ok := range []int{0, 1} {
		cfg.Server.ReplicationFactor = ok
		if err := cfg.Validate(); err != nil {
			t.Errorf("a ring node with factor %d was refused: %v", ok, err)
		}
	}
}

// TestTheRemovedModeSettingsAreRefusedFromTheEnvironment: every setting the earlier replicated
// mode needed is refused by name from the environment with its fix, rather than accepted and
// ignored. Break: drop a row from the refusal tables.
func TestTheRemovedModeSettingsAreRefusedFromTheEnvironment(t *testing.T) {
	cases := []struct {
		env   string
		value string
		want  []string
	}{
		{
			env:   "HOARDDB_REPLICATION_FACTOR",
			value: "2",
			want:  []string{"HOARDDB_REPLICATION_FACTOR=2", "old replicated mode", "HOARDDB_CLUSTER_ENABLED=true"},
		},
		{
			env:   "HOARDDB_SEED_NODES",
			value: "node-b@127.0.0.1:4433",
			want:  []string{"HOARDDB_SEED_NODES", "old replicated mode", "HOARDDB_CLUSTER_ENABLED=true"},
		},
		{
			env:   "HOARDDB_SEED_FINGERPRINTS",
			value: "SHA256:" + strings.Repeat("ab", 32),
			want:  []string{"hash_ring.seed_fingerprints", "HOARDDB_SEED_FINGERPRINTS", "--key-id <key id>"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.env, func(t *testing.T) {
			t.Setenv(tc.env, tc.value)
			_, err := Load("")
			if err == nil {
				t.Fatalf("Load accepted %s=%s, which no code reads", tc.env, tc.value)
			}
			for _, want := range tc.want {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("refusal %q does not contain %q", err, want)
				}
			}
		})
	}
}

// TestAConfigFileWithARemovedModeSettingIsRefusedWithItsLine: the file form names the key, the
// file, the line and the fix, as the removed-key refusals do, instead of "unknown key" or a
// refusal that does not say where the key is. Break: drop a hook from describeTypeErrors.
func TestAConfigFileWithARemovedModeSettingIsRefusedWithItsLine(t *testing.T) {
	cases := []struct {
		header  string
		content string
		want    []string
	}{
		{
			header:  "seed fingerprints",
			content: "hash_ring:\n  seed_fingerprints: [\"SHA256:" + strings.Repeat("ab", 32) + "\"]\n",
			want:    []string{"hash_ring.seed_fingerprints", "HOARDDB_SEED_FINGERPRINTS", "--key-id <key id>"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.header, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "config.yaml")
			if err := os.WriteFile(path, []byte(tc.content), 0o600); err != nil {
				t.Fatalf("write config: %v", err)
			}
			_, err := Load(path)
			if err == nil {
				t.Fatal("Load accepted a key this build does not read")
			}
			want := append(tc.want, path, "line 2")
			for _, text := range want {
				if !strings.Contains(err.Error(), text) {
					t.Errorf("refusal %q does not contain %q", err, text)
				}
			}
		})
	}
}
