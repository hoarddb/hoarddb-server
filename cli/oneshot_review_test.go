package cli

import (
	"bytes"
	"strings"
	"testing"
)

// runBare runs the binary path with no credential flags and a closed address, so any dial is exit 6.
func runBare(t *testing.T, stdin string, args ...string) oneShotRun {
	t.Helper()
	addr, err := reserveLoopbackPort()
	if err != nil {
		t.Fatal(err)
	}
	var out, errOut bytes.Buffer
	status := RunMain(Invocation{Args: append([]string{"-insecure", "-address", addr}, args...), Stdin: strings.NewReader(stdin),
		Stdout: &out, Stderr: &errOut, Getenv: func(string) string { return "" }})
	return oneShotRun{status: status, stdout: out.String(), err: errOut.String()}
}

// An all-offline run builds a session with no server behind it; --db must not try to 'use' on it.
func TestDBFlagWithOfflineRunDoesNotPanic(t *testing.T) {
	got := runBare(t, "", "--db", "app", "-c", "help")
	if got.status != 0 || got.stdout == "" {
		t.Fatalf("status %d stdout %q stderr %q", got.status, got.stdout, got.err)
	}
}

// `-c exit` runs nothing, so it needs neither credentials nor a server.
func TestExitAloneNeedsNoCredentialsOrServer(t *testing.T) {
	got := runBare(t, "", "-c", "exit")
	if got.status != 0 {
		t.Fatalf("status %d stderr %q", got.status, got.err)
	}
}

// A run that needs a server and has no credentials is a usage error, never a dial (exit 6).
func TestMissingCredentialRefusesBeforeDial(t *testing.T) {
	got := runBare(t, "show databases\n", "-f", "-")
	if got.status != ExitUsage || !strings.Contains(got.err, "no credentials") {
		t.Fatalf("status %d stderr %q", got.status, got.err)
	}
}

func TestReadSourcesSkipsAByteOrderMark(t *testing.T) {
	path := writeStatements(t, "\xef\xbb\xbfshow databases\nshow users\n")
	var sources statementSources
	if err := sources.flag(sourceFile).Set(path); err != nil {
		t.Fatal(err)
	}
	got, err := readSources(strings.NewReader(""), sources)
	if err != nil || len(got) != 2 || got[0].Text != "show databases" {
		t.Fatalf("got %+v, %v", got, err)
	}
	var piped statementSources
	_ = piped.flag(sourceFile).Set("-")
	got, err = readSources(strings.NewReader("\xef\xbb\xbfshow databases\n"), piped)
	if err != nil || len(got) != 1 || got[0].Text != "show databases" {
		t.Fatalf("stdin: got %+v, %v", got, err)
	}
}

// A `use` that fails under --continue-on-error leaves the session where it was: the statement
// after it that names its database still runs, and the exit code is the first failure's.
func TestContinueOnErrorAfterFailedUse(t *testing.T) {
	addr := u52LiveServer(t)
	got := runOneShotArgs(t, addr, "", "--continue-on-error", "-c", "create database app", "-c", "use nope",
		"-c", "create bucket B in app { Name string }", "-c", "show buckets in app")
	if got.status != ExitRefused || !strings.Contains(got.stdout, "created bucket app.B") {
		t.Fatalf("status %d\nstdout %q\nstderr %q", got.status, got.stdout, got.err)
	}
}
