package config

import (
	"strings"
	"testing"
)

// captureStderr runs fn with the retired-key notices redirected to a buffer and returns what
// fn wrote there; the notices go to the process's stderr in production.
func captureStderr(t *testing.T, fn func()) string {
	t.Helper()
	var notices strings.Builder
	original := retiredKeyNotices
	retiredKeyNotices = &notices
	defer func() { retiredKeyNotices = original }()
	fn()
	return notices.String()
}

// TestClusterEnabledTrueInAFileIsAcceptedWithOneStderrLine (A4-2a): a configuration file from an
// earlier release says cluster.enabled true; it still starts, and the start says once, on
// stderr, that the line is gone and can be deleted.
func TestClusterEnabledTrueInAFileIsAcceptedWithOneStderrLine(t *testing.T) {
	clearClusterModeEnv(t)
	path := writeYAML(t, "server:\n  node_id: node-a\ncluster:\n  enabled: true\n")
	var loadErr error
	stderr := captureStderr(t, func() { _, loadErr = Load(path) })
	if loadErr != nil {
		t.Fatalf("Load refused cluster.enabled true: %v", loadErr)
	}
	lines := strings.Split(strings.TrimSpace(stderr), "\n")
	if len(lines) != 1 || lines[0] == "" {
		t.Fatalf("stderr holds %d lines, want exactly one:\n%q", len(lines), stderr)
	}
	for _, want := range []string{"cluster.enabled is gone", "every node is a cluster member", "can be deleted"} {
		if !strings.Contains(lines[0], want) {
			t.Errorf("the line %q does not say %q", lines[0], want)
		}
	}
}

// TestClusterEnabledAbsentWritesNothingToStderr: the line is for a configuration that still
// carries the key, not for every start.
func TestClusterEnabledAbsentWritesNothingToStderr(t *testing.T) {
	clearClusterModeEnv(t)
	path := writeYAML(t, "server:\n  node_id: node-a\n")
	var loadErr error
	stderr := captureStderr(t, func() { _, loadErr = Load(path) })
	if loadErr != nil {
		t.Fatalf("Load: %v", loadErr)
	}
	if strings.Contains(stderr, "cluster.enabled") || strings.Contains(stderr, "CLUSTER_ENABLED") {
		t.Errorf("a configuration without the key was told about it: %q", stderr)
	}
}

// TestClusterEnabledFalseInAFileIsRefusedWithTheFixText (A4-2b): false in a file is refused by
// Load with the text that says every node is a member and what to remove.
func TestClusterEnabledFalseInAFileIsRefusedWithTheFixText(t *testing.T) {
	clearClusterModeEnv(t)
	path := writeYAML(t, "server:\n  node_id: node-a\ncluster:\n  enabled: false\n")
	_, err := Load(path)
	if err == nil {
		t.Fatal("Load accepted cluster.enabled false")
	}
	want := "cluster.enabled is false: this release has no node without a cluster. " +
		"Every node is a member, and a one-node cluster is what 'hoarddb-server' starts with no arguments. " +
		"Remove the line (or unset HOARDDB_CLUSTER_ENABLED) and start again."
	if err.Error() != want {
		t.Errorf("refusal %q, want %q", err, want)
	}
}

// TestClusterEnabledInTheEnvironmentFollowsTheFileRule (A4-2c): HOARDDB_CLUSTER_ENABLED true
// starts with one line naming the variable; false is refused with the same fix text.
func TestClusterEnabledInTheEnvironmentFollowsTheFileRule(t *testing.T) {
	clearClusterModeEnv(t)
	t.Setenv("HOARDDB_NODE_ID", "node-a")
	t.Setenv(envClusterEnabled, "true")
	var loadErr error
	stderr := captureStderr(t, func() { _, loadErr = Load("") })
	if loadErr != nil {
		t.Fatalf("Load refused HOARDDB_CLUSTER_ENABLED=true: %v", loadErr)
	}
	lines := strings.Split(strings.TrimSpace(stderr), "\n")
	if len(lines) != 1 || !strings.Contains(lines[0], "HOARDDB_CLUSTER_ENABLED is gone") || !strings.Contains(lines[0], "can be unset") {
		t.Errorf("stderr for the variable = %q, want one line naming HOARDDB_CLUSTER_ENABLED and saying it can be unset", stderr)
	}

	t.Setenv(envClusterEnabled, "false")
	if _, err := Load(""); err == nil || !strings.Contains(err.Error(), "cluster.enabled is false: this release has no node without a cluster") {
		t.Errorf("HOARDDB_CLUSTER_ENABLED=false: Load = %v, want the cluster-off refusal", err)
	}
}
