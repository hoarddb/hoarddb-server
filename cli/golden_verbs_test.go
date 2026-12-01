package cli

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// The standalone verbs (dump, restore, ingest) print a summary and return an
// exit code that scripts branch on, so both are pinned in a golden: the exit
// code, what reached stdout, and what reached stderr. Three verbs, three
// goldens, each holding several invocations in order.

// verbInvocation is one run of a verb and what it produced.
type verbInvocation struct {
	command string
	code    int
	stdout  string
	stderr  string
}

// String renders the invocation the way the goldens record it. The connection
// flags (address, credentials) are elided from the command line: they differ
// per run and one of them is a password.
func (v verbInvocation) String() string {
	return fmt.Sprintf("$ %s\nexit: %d\n--- stdout ---\n%s--- stderr ---\n%s", v.command, v.code, v.stdout, v.stderr)
}

// captureProcessStreams runs fn with os.Stdout and os.Stderr redirected to
// files, because RunDumpCommand and RunRestoreCommand write to the process's
// own streams. Nothing in this package runs in parallel with it: no test here
// calls t.Parallel.
func captureProcessStreams(t *testing.T, fn func() int) (code int, stdout, stderr string) {
	t.Helper()
	dir := t.TempDir()
	stdoutFile, err := os.Create(filepath.Join(dir, "stdout"))
	if err != nil {
		t.Fatalf("creating the stdout capture: %v", err)
	}
	stderrFile, err := os.Create(filepath.Join(dir, "stderr"))
	if err != nil {
		t.Fatalf("creating the stderr capture: %v", err)
	}
	realStdout, realStderr := os.Stdout, os.Stderr
	os.Stdout, os.Stderr = stdoutFile, stderrFile
	func() {
		defer func() { os.Stdout, os.Stderr = realStdout, realStderr }()
		code = fn()
	}()
	for _, file := range []*os.File{stdoutFile, stderrFile} {
		if err := file.Close(); err != nil {
			t.Fatalf("closing %s: %v", file.Name(), err)
		}
	}
	stdoutBytes, err := os.ReadFile(stdoutFile.Name())
	if err != nil {
		t.Fatalf("reading the stdout capture: %v", err)
	}
	stderrBytes, err := os.ReadFile(stderrFile.Name())
	if err != nil {
		t.Fatalf("reading the stderr capture: %v", err)
	}
	return code, string(stdoutBytes), string(stderrBytes)
}

// runProcessVerb runs RunDumpCommand or RunRestoreCommand. flags come before
// positionals because the verbs use Go's flag package, which stops at the
// first non-flag; connection is spliced in ahead of both unless the case
// supplies its own (a dead address, a wrong password).
func runProcessVerb(t *testing.T, name string, run func([]string) int, connection, flags, positionals []string) verbInvocation {
	t.Helper()
	args := append(append(append([]string{}, connection...), flags...), positionals...)
	code, stdout, stderr := captureProcessStreams(t, func() int { return run(args) })
	command := strings.Join(append(append([]string{"hoarddb", name, "<connection flags>"}, flags...), positionals...), " ")
	return verbInvocation{command: command, code: code, stdout: stdout, stderr: stderr}
}

func closedAddressFlags(deadAddr string) []string {
	return []string{"--address", deadAddr, "--insecure", "--user", "admin", "--password", goldenPassword}
}

func wrongPasswordFlags(session *goldenSession) []string {
	return []string{"--address", session.addr, "--insecure", "--user", "admin", "--password", "wrong-password-golden"}
}
