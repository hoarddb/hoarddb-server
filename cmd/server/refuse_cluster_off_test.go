package main

import (
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/config"
)

// directoryListing is every path under dir with its size, so a test can prove a refusal left the
// directory byte-for-byte as it was (no keys/, no ring/, no new file).
func directoryListing(t *testing.T, dir string) []string {
	t.Helper()
	var lines []string
	err := filepath.Walk(dir, func(path string, info os.FileInfo, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		rel, relErr := filepath.Rel(dir, path)
		if relErr != nil {
			return relErr
		}
		lines = append(lines, rel+" "+info.Mode().String()+" "+itoa(info.Size()))
		return nil
	})
	if err != nil {
		t.Fatalf("listing %s: %v", dir, err)
	}
	sort.Strings(lines)
	return lines
}

func itoa(n int64) string {
	if n == 0 {
		return "0"
	}
	digits := []byte{}
	for ; n > 0; n /= 10 {
		digits = append([]byte{byte('0' + n%10)}, digits...)
	}
	return string(digits)
}

const clusterOffRefusal = "cluster.enabled is false: this release has no node without a cluster. " +
	"Every node is a member, and a one-node cluster is what 'hoarddb-server' starts with no arguments. " +
	"Remove the line (or unset HOARDDB_CLUSTER_ENABLED) and start again."

// TestClusterEnabledFalseIsRefusedBeforeAnyFileIsWritten: cluster.enabled false, from a file and
// from the environment, stops the start with the fix text before anything is created: Load
// refuses it, so the start never reaches prepare, and the data directory stays empty.
func TestClusterEnabledFalseIsRefusedBeforeAnyFileIsWritten(t *testing.T) {
	for _, form := range []string{"file", "environment"} {
		t.Run(form, func(t *testing.T) {
			dataDir := t.TempDir()
			t.Setenv("HOARDDB_DATA_DIR", dataDir)
			t.Setenv("HOARDDB_CLUSTER_ENABLED", "")
			path := ""
			if form == "file" {
				path = filepath.Join(t.TempDir(), "hoarddb.yaml")
				if err := os.WriteFile(path, []byte("cluster:\n  enabled: false\n"), 0o600); err != nil {
					t.Fatal(err)
				}
			} else {
				t.Setenv("HOARDDB_CLUSTER_ENABLED", "false")
			}
			_, err := config.Load(path)
			if err == nil {
				t.Fatal("config.Load accepted cluster.enabled false")
			}
			if !strings.Contains(err.Error(), clusterOffRefusal) {
				t.Errorf("refusal %q does not contain the fix text %q", err, clusterOffRefusal)
			}
			if listing := directoryListing(t, dataDir); len(listing) != 1 {
				t.Errorf("the refusal left files in the data directory: %v", listing)
			}
		})
	}
}

// TestAnOldSingleNodeDirectoryIsRefusedWithDumpAndRestore (A2a-3, A2a-4): a data directory with
// users.json or auth.token.key is refused before any file is written, with the dump-and-restore
// text; a directory with ring/ and no marker, or with auth.cluster.pepper, is not refused as one.
func TestAnOldSingleNodeDirectoryIsRefusedWithDumpAndRestore(t *testing.T) {
	refused := []struct{ marker, description string }{
		{"users.json", "the old single-node user list"},
		{"auth.token.key", "the old single-node password key file"},
	}
	for _, tc := range refused {
		t.Run(tc.marker, func(t *testing.T) {
			cfg := clusterStartConfig(t, "node-a")
			if err := os.MkdirAll(cfg.Storage.DataDir, 0o700); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(cfg.Storage.DataDir, tc.marker), []byte("old"), 0o600); err != nil {
				t.Fatal(err)
			}
			before := directoryListing(t, cfg.Storage.DataDir)
			srv, err := prepare(cfg, discardSlog(), &strings.Builder{}, terminal2("typed-root-password"))
			if srv != nil {
				t.Cleanup(func() { _ = srv.Stop() })
			}
			if err == nil {
				t.Fatalf("prepare started on a directory holding %s", tc.marker)
			}
			text := err.Error()
			for _, want := range []string{"was written by a node started without a cluster", tc.marker, tc.description,
				"dump", "restore", "--member", "Nothing was changed."} {
				if !strings.Contains(text, want) {
					t.Errorf("refusal %q does not contain %q", text, want)
				}
			}
			if strings.Contains(text, "mv ") {
				t.Errorf("refusal %q still advises mv, which leaves the node locked out", text)
			}
			after := directoryListing(t, cfg.Storage.DataDir)
			if strings.Join(before, "\n") != strings.Join(after, "\n") {
				t.Errorf("the refusal changed the data directory:\nbefore %v\nafter  %v", before, after)
			}
		})
	}
	t.Run("a ring directory and no marker starts", func(t *testing.T) {
		cfg := clusterStartConfig(t, "node-a")
		if err := os.MkdirAll(filepath.Join(cfg.Storage.DataDir, "ring"), 0o700); err != nil {
			t.Fatal(err)
		}
		srv, err := prepare(cfg, discardSlog(), &strings.Builder{}, terminal2("typed-root-password"))
		if err != nil {
			t.Fatalf("a directory with ring/ and no old marker was refused: %v", err)
		}
		t.Cleanup(func() { _ = srv.Stop() })
	})
}

// clusterMemberDirectory starts a node, waits for its auth.cluster.pepper, stops it and returns
// the configuration of the next start over the same data directory: a real cluster member's
// directory, as a v1.1 or later release left it.
func clusterMemberDirectory(t *testing.T) *config.Config {
	t.Helper()
	cfg := clusterStartConfig(t, "node-a")
	srv, err := prepare(cfg, discardSlog(), &strings.Builder{}, terminal2("typed-root-password"))
	if err != nil {
		t.Fatalf("the first start: %v", err)
	}
	if err := srv.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	pepper := filepath.Join(cfg.Storage.DataDir, "auth.cluster.pepper")
	deadline := time.Now().Add(30 * time.Second)
	for {
		if _, statErr := os.Stat(pepper); statErr == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s was not written within 30 s of the first start", pepper)
		}
		time.Sleep(50 * time.Millisecond)
	}
	if err := srv.Stop(); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	return cfg
}

// TestAClusterMemberDirectoryWithALeftoverKeyFileStarts (review F1): v1.1 and v1.2 built
// auth.token.key on every node, so a cluster member's directory can hold one beside its
// auth.cluster.pepper. It is a harmless leftover: the start succeeds and says it is not read. A
// users.json beside the pepper is refused with the move-it text, not the dump recipe, which would
// lose the cluster's users.
func TestAClusterMemberDirectoryWithALeftoverKeyFileStarts(t *testing.T) {
	cfg := clusterMemberDirectory(t)
	if err := os.WriteFile(filepath.Join(cfg.Storage.DataDir, "auth.token.key"), []byte("old"), 0o600); err != nil {
		t.Fatal(err)
	}
	logs := &lockedBuffer{}
	srv, err := prepare(cfg, slog.New(slog.NewTextHandler(logs, nil)), &strings.Builder{}, &scriptedTerminal{})
	if err != nil {
		t.Fatalf("a cluster member's directory with a leftover auth.token.key was refused: %v", err)
	}
	t.Cleanup(func() { _ = srv.Stop() })
	if !strings.Contains(logs.String(), "auth.token.key is not read by this release and may be deleted") {
		t.Errorf("the start did not say the leftover key file is not read; log:\n%s", logs.String())
	}
	if err := srv.Start(); err != nil {
		t.Fatalf("Start over a directory with a leftover auth.token.key: %v", err)
	}
}

// lockedBuffer is a log sink the server's goroutines write while the test reads.
type lockedBuffer struct {
	mu   sync.Mutex
	text strings.Builder
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.text.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.text.String()
}

func TestAUsersFileBesideAClusterPepperIsRefusedWithTheMoveItText(t *testing.T) {
	cfg := clusterMemberDirectory(t)
	if err := os.WriteFile(filepath.Join(cfg.Storage.DataDir, "users.json"), []byte("{}"), 0o600); err != nil {
		t.Fatal(err)
	}
	before := directoryListing(t, cfg.Storage.DataDir)
	srv, err := prepare(cfg, discardSlog(), &strings.Builder{}, &scriptedTerminal{})
	if srv != nil {
		t.Cleanup(func() { _ = srv.Stop() })
	}
	if err == nil {
		t.Fatal("a users.json beside auth.cluster.pepper was accepted")
	}
	for _, want := range []string{"users.json beside auth.cluster.pepper", "Move it out of the data directory", "not read"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("refusal %q does not contain %q", err, want)
		}
	}
	if strings.Contains(err.Error(), "dump") {
		t.Errorf("refusal %q sends a cluster member's directory through a dump and restore, which loses its users", err)
	}
	if after := directoryListing(t, cfg.Storage.DataDir); strings.Join(before, "\n") != strings.Join(after, "\n") {
		t.Errorf("the refusal changed the data directory")
	}
}

// TestTheOfflineVerbsRefuseAClusterOffStartToo: -export-key and -import-key run before prepare,
// so each refuses an old single-node directory itself, before it reads or writes anything.
func TestTheOfflineVerbsRefuseAClusterOffStartToo(t *testing.T) {
	t.Run("-import-key and -export-key into an old single-node directory", func(t *testing.T) {
		cfg := clusterStartConfig(t, "node-a")
		if err := os.MkdirAll(cfg.Storage.DataDir, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(cfg.Storage.DataDir, "users.json"), []byte("old"), 0o600); err != nil {
			t.Fatal(err)
		}
		before := directoryListing(t, cfg.Storage.DataDir)
		keyFile := filepath.Join(t.TempDir(), "node-master.key")
		for name, run := range map[string]func() error{
			"import": func() error { return runImportNodeMaster(cfg, keyFile, false) },
			"export": func() error { return runExportNodeMaster(cfg, keyFile) },
		} {
			err := run()
			if err == nil || !strings.Contains(err.Error(), "was written by a node started without a cluster") {
				t.Errorf("%s into an old single-node directory = %v, want the dump-and-restore refusal", name, err)
			}
		}
		if after := directoryListing(t, cfg.Storage.DataDir); strings.Join(before, "\n") != strings.Join(after, "\n") {
			t.Errorf("a refused key verb changed the data directory:\nbefore %v\nafter  %v", before, after)
		}
	})
}
