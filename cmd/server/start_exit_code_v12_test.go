package main

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
)

// TestAV12DirectoryExitsAsAWrongBuild: a restart cannot change what a v1.2 directory holds, so the
// refusal exits with the "wrong build, do not restart" status and a service manager does not loop.
func TestAV12DirectoryExitsAsAWrongBuild(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "ring")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "FORMAT"), []byte("hoarddb ring format 14\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	node, err := wire.OpenNode(ctx, wire.NodeConfig{Dir: dir})
	if err == nil {
		_ = node.Close()
		t.Fatal("a v1.2 directory opened")
	}
	if got := startFailureExitCode(err); got != cluster.DivergedExitCode {
		t.Errorf("a start refused for a v1.2 directory (%v) exits %d, want %d", err, got, cluster.DivergedExitCode)
	}
}
