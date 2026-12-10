package main

import (
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/server"
)

// The offline password reset of a one-voter cluster (cluster-always-on spec, step A2b): the
// command asks for the password only after the stopped-node checks and the Raft-only open have
// passed. The full reset runs in the server package's tests; here the command's wiring is checked.

// startedOnce starts srv and stops it, so its data directory is a real node's.
func startedOnce(t *testing.T, srv *server.Service) {
	t.Helper()
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}
	if err := srv.Stop(); err != nil {
		t.Fatal(err)
	}
}

// TestResetPasswordOnAOneVoterClusterReachesThePromptAndCreatesNoUsersFile: a one-node cluster is
// no longer refused: the command gets as far as the prompt (a test has no terminal, so the prompt
// fails with another error than the multi-voter refusal) and writes no users.json. Break: refuse
// every cluster member again; red.
func TestResetPasswordOnAOneVoterClusterReachesThePromptAndCreatesNoUsersFile(t *testing.T) {
	cfg := clusterStartConfig(t, "node-a")
	cfg.Server.RootPassword = startRootPassword
	srv, err := prepare(cfg, discardSlog(), io.Discard, noTerminal())
	if err != nil {
		t.Fatal(err)
	}
	startedOnceWithRoot(t, srv, "admin", startRootPassword)

	err = runResetPassword(cfg, "admin", false, discardSlog())
	if err == nil || errors.Is(err, server.ErrResetPasswordInCluster) {
		t.Fatalf("--reset-password on a one-node cluster answered %v, want the prompt's own error (no terminal)", err)
	}
	if !strings.Contains(err.Error(), "read password: EOF") {
		t.Fatalf("--reset-password stopped with %v, want the prompt's no-terminal error (\"read password: EOF\"): it never reached the prompt", err)
	}
	for _, name := range []string{"users.json", "auth.token.key"} {
		if _, statErr := os.Stat(filepath.Join(cfg.Storage.DataDir, name)); !errors.Is(statErr, fs.ErrNotExist) {
			t.Errorf("the reset left %s behind (stat: %v): users live in the cluster", name, statErr)
		}
	}
}
