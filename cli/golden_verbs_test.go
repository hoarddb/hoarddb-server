package cli

import (
	"os"
	"path/filepath"
	"testing"
)

// captureProcessStreams runs fn with os.Stdout and os.Stderr redirected to
// files, because the verbs write to the process's own streams. Nothing in
// this package runs in parallel with it: no test here calls t.Parallel.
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

func closedAddressFlags(deadAddr string) []string {
	return []string{"--address", deadAddr, "--insecure", "--user", "admin", "--password", goldenPassword}
}

func wrongPasswordFlags(session *goldenSession) []string {
	return []string{"--address", session.addr, "--insecure", "--user", "admin", "--password", "wrong-password-golden"}
}
