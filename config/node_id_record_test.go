package config

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// fakeHostname makes Load read name as this machine's host name for the test.
func fakeHostname(t *testing.T, name string, err error) {
	t.Helper()
	previous := hostnameFunc
	hostnameFunc = func() (string, error) { return name, err }
	t.Cleanup(func() { hostnameFunc = previous })
}

func recordNodeID(t *testing.T, dir, id string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, NodeIDFileName), []byte(id+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
}

// TestADefaultedNodeIDFollowsTheRecordedOne: a node that took its id from the host name keeps it
// when the host name changes, because its cluster state is keyed by it; it says so once.
func TestADefaultedNodeIDFollowsTheRecordedOne(t *testing.T) {
	clearClusterModeEnv(t)
	t.Setenv("HOARDDB_NODE_ID", "")
	dir := t.TempDir()
	t.Setenv("HOARDDB_DATA_DIR", dir)
	recordNodeID(t, dir, "host-a")
	fakeHostname(t, "host-b", nil)
	cfg, err := Load("")
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.Server.NodeID != "host-a" || cfg.Server.NodeIDHostname != "host-b" || cfg.Server.NodeIDDefaulted {
		t.Errorf("id %q (host name now %q, defaulted %v), want the recorded host-a, host-b recorded as the new host name, not defaulted",
			cfg.Server.NodeID, cfg.Server.NodeIDHostname, cfg.Server.NodeIDDefaulted)
	}
}

// TestAnExplicitNodeIDThatDiffersFromTheRecordedOneIsRefused: the refusal names both ids and the fix.
func TestAnExplicitNodeIDThatDiffersFromTheRecordedOneIsRefused(t *testing.T) {
	clearClusterModeEnv(t)
	dir := t.TempDir()
	t.Setenv("HOARDDB_DATA_DIR", dir)
	recordNodeID(t, dir, "host-a")
	fakeHostname(t, "host-b", nil)
	t.Setenv("HOARDDB_NODE_ID", "other")
	_, err := Load("")
	for _, want := range []string{`"host-a"`, `"other"`, "HOARDDB_NODE_ID=host-a"} {
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("Load = %v, want a refusal containing %s", err, want)
		}
	}
	t.Setenv("HOARDDB_NODE_ID", "host-a")
	if _, err := Load(""); err != nil {
		t.Errorf("an explicit id equal to the recorded one: Load = %v, want no error", err)
	}
}

// TestAnUnreadableHostNameIsRefusedWithTheFix: no host name and no node id leaves the node nameless.
func TestAnUnreadableHostNameIsRefusedWithTheFix(t *testing.T) {
	clearClusterModeEnv(t)
	t.Setenv("HOARDDB_NODE_ID", "")
	t.Setenv("HOARDDB_DATA_DIR", t.TempDir())
	for name, err := range map[string]error{"error": errors.New("no such device"), "empty name": nil} {
		fakeHostname(t, "", err)
		_, loadErr := Load("")
		if loadErr == nil || !strings.Contains(loadErr.Error(), "HOARDDB_NODE_ID=<unique name>") {
			t.Errorf("%s: Load = %v, want a refusal that says to set HOARDDB_NODE_ID", name, loadErr)
		}
	}
}
