package main

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
)

// fileFacts is what a refused start must leave unchanged about one entry of the data directory.
type fileFacts struct {
	mode    fs.FileMode
	size    int64
	modTime time.Time
	sum     [sha256.Size]byte
}

// dataDirFacts records every file and directory under dir by its path relative to dir.
func dataDirFacts(t *testing.T, dir string) map[string]fileFacts {
	t.Helper()
	facts := map[string]fileFacts{}
	err := filepath.WalkDir(dir, func(path string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(dir, path)
		if err != nil {
			return err
		}
		row := fileFacts{mode: info.Mode(), size: info.Size(), modTime: info.ModTime()}
		if info.Mode().IsRegular() {
			raw, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			row.sum = sha256.Sum256(raw)
		}
		facts[rel] = row
		return nil
	})
	if err != nil {
		t.Fatalf("walking %s: %v", dir, err)
	}
	return facts
}

// TestAStartOnADirectoryALaterReleaseFinalizedChangesNothing (rolling-upgrades contract G8, owner
// ruling 2026-11-23 on review H6): a node's data directory that this build started once, whose
// ring a later release then finalized (CLUSTER_VERSION and FORMAT both above this build's), is
// refused by the start before the node store, the keys, the credential files or anything else is
// opened or written: every file and directory under the data directory keeps its mode, size,
// modification time and content. The refusal is the cluster version's 4.4 text and the start exits
// 70, the "wrong build, do not restart" status. Against: the check left to wire.OpenNode, which
// runs only after prepare has opened store/ and rewritten its Badger files, with prepare's failure
// at exit 1.
func TestAStartOnADirectoryALaterReleaseFinalizedChangesNothing(t *testing.T) {
	cfg := loadStartConfigWithRoot(t)
	srv, err := prepare(cfg, slog.New(slog.NewTextHandler(io.Discard, nil)), io.Discard, noTerminal())
	if err != nil {
		t.Fatalf("the first start's prepare: %v", err)
	}
	if err := srv.Stop(); err != nil {
		t.Fatalf("stopping the first start: %v", err)
	}
	ringDir := filepath.Join(cfg.Storage.DataDir, "ring")
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	node, err := wire.OpenNode(ctx, wire.NodeConfig{Dir: ringDir})
	if err != nil {
		t.Fatalf("opening the ring once: %v", err)
	}
	if err := node.Close(); err != nil {
		t.Fatalf("closing the ring: %v", err)
	}
	above := cluster.BuildStateRange().Max + 1
	if err := os.WriteFile(filepath.Join(ringDir, "CLUSTER_VERSION"), fmt.Appendf(nil, "hoarddb cluster version %d\n", above), 0o600); err != nil {
		t.Fatal(err)
	}
	format, err := os.ReadFile(filepath.Join(ringDir, "FORMAT"))
	if err != nil {
		t.Fatal(err)
	}
	var number int
	if _, err := fmt.Sscanf(string(format), "hoarddb ring format %d\n", &number); err != nil {
		t.Fatalf("the ring format marker %q: %v", format, err)
	}
	if err := os.WriteFile(filepath.Join(ringDir, "FORMAT"), fmt.Appendf(nil, "hoarddb ring format %d\n", number+1), 0o600); err != nil {
		t.Fatal(err)
	}
	// Coarse file systems keep one modification time per second or more: a write in the same tick
	// would not show.
	time.Sleep(1100 * time.Millisecond)

	before := dataDirFacts(t, cfg.Storage.DataDir)
	srv, err = prepare(cfg, slog.New(slog.NewTextHandler(io.Discard, nil)), io.Discard, noTerminal())
	if err == nil {
		if stopErr := srv.Stop(); stopErr != nil {
			t.Errorf("stopping the start that should have been refused: %v", stopErr)
		}
		t.Error("prepare accepted a data directory a later release finalized")
	}
	var refusal *cluster.ClusterVersionError
	if !errors.As(err, &refusal) || refusal.Version != above || !strings.Contains(err.Error(), "the cluster was finalized past this build") {
		t.Errorf("the refusal is %v, want the cluster version's 4.4 text for version %d", err, above)
	}
	if got := startFailureExitCode(err); got != cluster.DivergedExitCode {
		t.Errorf("the refused start exits %d, want %d", got, cluster.DivergedExitCode)
	}
	if after := dataDirFacts(t, cfg.Storage.DataDir); !reflect.DeepEqual(before, after) {
		for path, was := range before {
			if now, ok := after[path]; !ok || now != was {
				t.Errorf("%s changed under the refused start: was %+v, now %+v (present %v)", path, was, now, ok)
			}
		}
		for path := range after {
			if _, ok := before[path]; !ok {
				t.Errorf("%s was created by the refused start", path)
			}
		}
	}
}
