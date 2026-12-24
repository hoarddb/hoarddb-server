package config

import (
	"errors"
	"os/exec"
	"strings"
	"testing"
)

// removedEnvNames returns every environment variable Load refuses by name. A launcher
// that still sets one starts a node that refuses to start.
func removedEnvNames() []string {
	var names []string
	for _, removed := range removedClusterKeys {
		names = append(names, removed.env)
	}
	for _, removed := range removedSeedKeys {
		names = append(names, removed.env)
	}
	for _, removed := range removedTCPKeys {
		names = append(names, removed.env)
	}
	for _, removed := range removedAuthKeys {
		if removed.env != "" {
			names = append(names, removed.env)
		}
	}
	return names
}

// TestNoLauncherSetsARemovedVariable fails when a tracked script, compose file or
// Dockerfile assigns a variable that Load refuses. Removing a setting must update its
// in-repo callers in the same change: a drill that still sets the removed node-to-node
// listen address cannot start its server. A name inside quotes (a selftest's negative
// grep) is not an assignment and does not count.
func TestNoLauncherSetsARemovedVariable(t *testing.T) {
	root, err := exec.Command("git", "rev-parse", "--show-toplevel").Output()
	if err != nil {
		t.Skipf("not inside a git checkout (git rev-parse: %v); this test reads the tracked tree", err)
	}
	args := []string{"-C", strings.TrimSpace(string(root)), "grep", "-n", "-E"}
	for _, name := range removedEnvNames() {
		args = append(args, "-e", `(^|[[:space:];])`+name+`=`)
	}
	args = append(args, "--", "*.sh", "*.yml", "*.yaml", "*Dockerfile*")
	matches, err := exec.Command("git", args...).Output()
	// git grep exits 1 when nothing matches, which is the passing case.
	var exitErr *exec.ExitError
	if err != nil && (!errors.As(err, &exitErr) || exitErr.ExitCode() != 1) {
		t.Fatalf("git grep for removed variables: %v", err)
	}
	if hits := strings.TrimSpace(string(matches)); hits != "" {
		t.Errorf("these tracked lines set a variable the server refuses at start-up, so the node they launch never starts; "+
			"delete the assignment (config/removed_keys.go says what replaced each one):\n%s", hits)
	}
}
