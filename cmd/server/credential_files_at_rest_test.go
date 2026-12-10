package main

import (
	"log/slog"
	"os"
	"path/filepath"
	"testing"
)

// TestAFirstStartCreatesAMissingDataDirectoryOwnerOnly: a node started on a data
// directory that does not exist yet, parents included, creates it owner-only.
func TestAFirstStartCreatesAMissingDataDirectoryOwnerOnly(t *testing.T) {
	cfg := loadStartConfigWithRoot(t)
	cfg.Storage.DataDir = filepath.Join(t.TempDir(), "not", "yet")
	var banners, logs concurrentBuffer
	srv, err := prepare(cfg, slog.New(slog.NewJSONHandler(&logs, nil)), &banners, noTerminal())
	if err != nil {
		t.Fatalf("prepare: %v", err)
	}
	if err := srv.Stop(); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	info, err := os.Stat(cfg.Storage.DataDir)
	if err != nil {
		t.Fatalf("stat the data directory: %v", err)
	}
	if mode := info.Mode().Perm(); mode != 0o700 {
		t.Errorf("the data directory was created with mode %o, want 700", mode)
	}
}
