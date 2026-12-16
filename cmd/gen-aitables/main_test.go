package main

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	"github.com/hoarddb/hoarddb-server/internal/repofile"
)

// committedDir is where the generated files are committed, in either tree layout.
func committedDir(t *testing.T) string {
	t.Helper()
	dir, err := repofile.Find("docs/user/ai")
	if err != nil {
		t.Fatalf("locating the committed tables: %v", err)
	}
	return dir
}

// TestCommittedTablesMatchTheGoTables fails when the committed protocol.json or
// errors.json is stale against transport/opcodes.go and cluster/code.go: the
// files are generated, so a hand edit or a forgotten generator run shows here.
func TestCommittedTablesMatchTheGoTables(t *testing.T) {
	want, err := generate()
	if err != nil {
		t.Fatalf("generate: %v", err)
	}
	dir := committedDir(t)
	for name, content := range want {
		got, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			t.Errorf("%s: %v (run 'go run ./cmd/gen-aitables' from the module root)", name, err)
			continue
		}
		if !bytes.Equal(got, content) {
			t.Errorf("%s is stale against the Go tables: run 'go run ./cmd/gen-aitables' from the module root and commit the result", name)
		}
	}
}

// TestTablesHoldOnlyRingMode: no legacy single-engine opcode or retired code reaches the files.
func TestTablesHoldOnlyRingMode(t *testing.T) {
	want, err := generate()
	if err != nil {
		t.Fatalf("generate: %v", err)
	}
	for _, legacy := range [][]byte{[]byte(`"PUT"`), []byte(`"FIFO_PUSH"`), []byte(`"GOSSIP"`), []byte(`"CREATE_DB"`)} {
		if bytes.Contains(want["protocol.json"], legacy) {
			t.Errorf("protocol.json lists the legacy opcode %s", legacy)
		}
	}
	for _, ring := range [][]byte{[]byte(`"RING_KEYED"`), []byte(`"RING_GET_MANY"`), []byte(`"AUTH_PROOF"`)} {
		if !bytes.Contains(want["protocol.json"], ring) {
			t.Errorf("protocol.json lacks the ring opcode %s", ring)
		}
	}
	if !bytes.Contains(want["errors.json"], []byte(`"NO_QUORUM"`)) {
		t.Error("errors.json lacks NO_QUORUM")
	}
}

// TestDefaultOutDirIsTheCommittedDirectory: a run without -out writes the files
// this package checks, not a directory beside them.
func TestDefaultOutDirIsTheCommittedDirectory(t *testing.T) {
	got, err := os.Stat(defaultOutDir("../.."))
	if err != nil {
		t.Fatalf("default output directory: %v", err)
	}
	want, err := os.Stat(committedDir(t))
	if err != nil {
		t.Fatalf("committed directory: %v", err)
	}
	if !os.SameFile(got, want) {
		t.Errorf("defaultOutDir = %s, want %s", defaultOutDir("../.."), committedDir(t))
	}
}

// TestTablesNameNoUnpublishedPath: the files are public, so they may not send a
// reader to a directory only the development repository has.
func TestTablesNameNoUnpublishedPath(t *testing.T) {
	want, err := generate()
	if err != nil {
		t.Fatalf("generate: %v", err)
	}
	for name, content := range want {
		for _, private := range []string{"github.com/hoarddb/hoarddb-server/", "clients/", "make ai-tables", "docs/user/"} {
			if bytes.Contains(content, []byte(private)) {
				t.Errorf("%s names %q, which a public reader does not have", name, private)
			}
		}
	}
}
