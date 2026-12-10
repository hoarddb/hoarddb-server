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
// no longer supported, and the package constructor refuses it instead of
// building it: a replication factor above one is an error naming the setting and the ring fix,
// returned before a key, the WAL or the data directory is created (cluster-always-on spec 7.3, step
// A3).

func TestNewServiceRefusesTheOldReplicatedModeBeforeItWrites(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.Storage.DataDir = filepath.Join(t.TempDir(), "data")
	enableClusterForTest(t, cfg)
	cfg.Metrics.Enabled = false
	cfg.Audit.Enabled = false
	cfg.Server.ReplicationFactor = 2

	// NewService is what cmd/server and the library call; it validates the config before it creates
	// anything, so any file left here is the constructor's own.
	_, err := NewService(cfg, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err == nil {
		t.Fatalf("NewService built a node with HOARDDB_REPLICATION_FACTOR=2")
	}
	for _, want := range []string{
		"HOARDDB_REPLICATION_FACTOR=2",
		"replication_factor",
		"create database <name> { replication_factor: 2 }",
	} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("refusal %q does not contain %q", err, want)
		}
	}
	for _, path := range []string{
		cfg.Storage.DataDir,
		filepath.Join(cfg.Storage.DataDir, "wal"),
		filepath.Join(cfg.Storage.DataDir, "keys"),
	} {
		if _, statErr := os.Stat(path); !os.IsNotExist(statErr) {
			t.Errorf("NewService left %s before refusing: %v", path, statErr)
		}
	}
}
