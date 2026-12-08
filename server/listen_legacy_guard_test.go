package server

import (
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/config"
)

// TestNewServiceRefusesTheOldReplicatedModeBeforeItWrites: [GUARD the earlier replicated mode is
// no longer supported, and the package constructor refuses it instead of building it: a factor
// above one or a seed list without cluster mode is an error naming the setting and the ring fix,
// returned before a key, the WAL or the data directory is created. Break: remove the legacyRingOn
// guard from the top of newService.
func TestNewServiceRefusesTheOldReplicatedModeBeforeItWrites(t *testing.T) {
	cases := []struct {
		header  string
		edit    func(*config.Config)
		setting string
	}{
		{
			header: "a factor above one with seed nodes",
			edit: func(cfg *config.Config) {
				cfg.Server.ReplicationFactor = 2
				cfg.HashRing.SeedNodes = []string{"node-b@127.0.0.1:4433"}
			},
			setting: "HOARDDB_REPLICATION_FACTOR=2",
		},
		{
			header:  "seed nodes alone",
			edit:    func(cfg *config.Config) { cfg.HashRing.SeedNodes = []string{"node-b@127.0.0.1:4433"} },
			setting: "HOARDDB_SEED_NODES",
		},
	}
	for _, tc := range cases {
		t.Run(tc.header, func(t *testing.T) {
			cfg := config.DefaultConfig()
			cfg.Storage.DataDir = filepath.Join(t.TempDir(), "data")
			cfg.Server.NodeID = "node-a"
			cfg.Metrics.Enabled = false
			cfg.Audit.Enabled = false
			tc.edit(cfg)

			// An empty NodeKeys is what NewService passes with encryption off, so this reaches
			// newService exactly as a library caller does and any file created here is its own.
			_, err := newService(cfg, slog.New(slog.NewTextHandler(io.Discard, nil)), &NodeKeys{})
			if err == nil {
				t.Fatalf("newService built the old replicated mode selected by %s", tc.setting)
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
			for _, path := range []string{
				cfg.Storage.DataDir,
				filepath.Join(cfg.Storage.DataDir, "wal"),
				filepath.Join(cfg.Storage.DataDir, "keys"),
				filepath.Join(cfg.Storage.DataDir, authKeyFile),
			} {
				if _, statErr := os.Stat(path); !os.IsNotExist(statErr) {
					t.Errorf("newService left %s before refusing: %v", path, statErr)
				}
			}
		})
	}
}
