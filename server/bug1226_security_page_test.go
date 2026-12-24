package server

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/internal/repofile"
)

// securityPageFirstFlushSection returns the "A crash during the very first flush" section
// of the security user page.
func securityPageFirstFlushSection(t *testing.T) string {
	t.Helper()
	path, err := repofile.Find("docs/user/security.md")
	if err != nil {
		t.Fatalf("locating docs/user/security.md: %v", err)
	}
	body, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading %s: %v", path, err)
	}
	const heading = "### A crash during the very first flush\n"
	start := strings.Index(string(body), heading)
	if start < 0 {
		t.Fatalf("docs/user/security.md has no section %q", strings.TrimSpace(heading))
	}
	rest := string(body)[start+len(heading):]
	if end := strings.Index(rest, "\n### "); end >= 0 {
		rest = rest[:end]
	}
	return rest
}

// TestTheFirstFlushAdviceOnTheSecurityPageIsWhatTheServerPrints: BUG-1226. Every shipped
// node is a cluster member, so an empty store beside its log is refused with the member
// advice (replace-node on another member). The security page used to tell a single node to
// move ring/badger aside and rebuild its store from its own log, which no shipped node can
// do. Red before the page is corrected: the section names the single-node rebuild and omits
// the printed member step.
func TestTheFirstFlushAdviceOnTheSecurityPageIsWhatTheServerPrints(t *testing.T) {
	dataDir := t.TempDir()
	ringRunOnce(t, dataDir, ringKEKEdit(t, ringFirstKEK, "on"))
	storeDir := filepath.Join(dataDir, ringDirName, "badger")
	if err := os.RemoveAll(storeDir); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(storeDir, 0o700); err != nil {
		t.Fatal(err)
	}
	_, err := ringStartAt(t, dataDir, ringKEKEdit(t, ringFirstKEK, "on"))
	if err == nil {
		t.Fatal("starting a node with an empty store beside its log was not refused")
	}
	refusal := err.Error()
	for _, step := range []string{"keep " + filepath.Join(dataDir, ringDirName), "empty ring directory", "replace-node"} {
		if !strings.Contains(refusal, step) {
			t.Fatalf("the refusal does not print the member step %q:\n%v", step, err)
		}
	}

	section := securityPageFirstFlushSection(t)
	for _, impossible := range []string{
		"single node is told to move",
		"move `ring/badger` aside",
		"rebuilds its store from its own log",
	} {
		if strings.Contains(section, impossible) {
			t.Errorf("docs/user/security.md tells the operator %q, which no shipped node can do: every node is a cluster member:\n%s", impossible, section)
		}
	}
	for _, step := range []string{"keep `ring/`", "empty ring directory", "replace-node"} {
		if !strings.Contains(section, step) {
			t.Errorf("docs/user/security.md's first-flush section does not name %q, which the server's refusal prints:\n%s", step, section)
		}
	}
}
