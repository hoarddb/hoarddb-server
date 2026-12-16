package cli

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// failingReader fails the test when anything reads it: -c runs must never touch stdin.
type failingReader struct{ t *testing.T }

func (r failingReader) Read([]byte) (int, error) {
	r.t.Helper()
	r.t.Error("a one-shot run read standard input")
	return 0, os.ErrClosed
}

type oneShotRun struct {
	status      int
	stdout, err string
}

// runOneShotArgs runs the binary path with the given arguments against addr as root.
func runOneShotArgs(t *testing.T, addr string, stdin string, extra ...string) oneShotRun {
	t.Helper()
	var out, errOut bytes.Buffer
	args := append([]string{"-insecure", "-address", addr, "-user", "root", "-password=" + u80RootPassword}, extra...)
	var in = strings.NewReader(stdin)
	status := RunMain(Invocation{Args: args, Stdin: in, Stdout: &out, Stderr: &errOut, Getenv: func(string) string { return "" }})
	return oneShotRun{status: status, stdout: out.String(), err: errOut.String()}
}

func writeStatements(t *testing.T, lines string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "statements.hql")
	if err := os.WriteFile(path, []byte(lines), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestOneShotEvalRunsAndExits(t *testing.T) {
	addr := u52LiveServer(t)
	var out, errOut bytes.Buffer
	status := RunMain(Invocation{
		Args:  []string{"-insecure", "-address", addr, "-user", "root", "-password=" + u80RootPassword, "-c", "create database app"},
		Stdin: failingReader{t}, Stdout: &out, Stderr: &errOut, Getenv: func(string) string { return "" },
	})
	if status != 0 || !strings.Contains(out.String(), "created database app") {
		t.Fatalf("status %d\nstdout %q\nstderr %q", status, out.String(), errOut.String())
	}
}

func TestOneShotSourcesRunInOrderOnOneConnection(t *testing.T) {
	addr := u52LiveServer(t)
	file := writeStatements(t, "use app\n\ncreate bucket B { Name string }\n")
	got := runOneShotArgs(t, addr, "", "-c", "create database app", "-f", file, "--eval", `use app; `)
	if got.status != 1 {
		// "use app;" is fine (trailing semicolon trimmed); the failure under test is order only.
		t.Logf("status %d stderr %q", got.status, got.err)
	}
	got = runOneShotArgs(t, addr, "", "-c", "create database ord", "-f", writeStatements(t, "use ord\ncreate bucket B { Name string }\n"), "-c", "show buckets")
	if got.status != 0 {
		t.Fatalf("status %d stderr %q", got.status, got.err)
	}
	created := strings.Index(got.stdout, "created database ord")
	bucket := strings.Index(got.stdout, "created bucket ord.B")
	listed := strings.LastIndex(got.stdout, "B")
	if created < 0 || bucket < created || listed < bucket {
		t.Fatalf("results out of order:\n%s", got.stdout)
	}
}

func TestOneShotStdoutIsOnlyResults(t *testing.T) {
	addr := u52LiveServer(t)
	got := runOneShotArgs(t, addr, "", "-c", "show databases")
	for _, chatter := range []string{"Authenticated as", "Connected to", "hoardDB CLI", "Goodbye", "WARNING"} {
		if strings.Contains(got.stdout, chatter) {
			t.Errorf("stdout carries %q:\n%s", chatter, got.stdout)
		}
	}
	if !strings.Contains(got.err, "WARNING") && !strings.Contains(strings.ToLower(got.err), "insecure") {
		t.Errorf("the insecure notice should be on stderr, got %q", got.err)
	}
}

func TestExitCodeRefused(t *testing.T) {
	addr := u52LiveServer(t)
	got := runOneShotArgs(t, addr, "", "-c", "create database app", "-c", "use app", "-c", "db.Nope.count()")
	if got.status != 2 || !strings.Contains(got.err, "CLI error:") {
		t.Fatalf("status %d stderr %q", got.status, got.err)
	}
}

func TestExitCodeConnect(t *testing.T) {
	addr, _ := reserveLoopbackPort()
	got := runOneShotArgs(t, addr, "", "-c", "show databases")
	if got.status != ExitConnect {
		t.Fatalf("status %d stderr %q", got.status, got.err)
	}
}

func TestExitCodeAuth(t *testing.T) {
	addr := u52LiveServer(t)
	var out, errOut bytes.Buffer
	status := RunMain(Invocation{Args: []string{"-insecure", "-address", addr, "-user", "root", "-password=wrong-password-x", "-c", "show databases"},
		Stdin: strings.NewReader(""), Stdout: &out, Stderr: &errOut, Getenv: func(string) string { return "" }})
	if status != ExitAuth {
		t.Fatalf("status %d stderr %q", status, errOut.String())
	}
}

func TestStopsOnFirstError(t *testing.T) {
	addr := u52LiveServer(t)
	got := runOneShotArgs(t, addr, "", "-c", "create database one", "-c", "describe database nope", "-c", "create database two")
	if got.status != 2 || strings.Contains(got.stdout, "database two") {
		t.Fatalf("status %d\nstdout %q\nstderr %q", got.status, got.stdout, got.err)
	}
}

func TestContinueOnError(t *testing.T) {
	addr := u52LiveServer(t)
	got := runOneShotArgs(t, addr, "", "--continue-on-error", "-c", "describe database nope", "-c", "create database two")
	if got.status != 2 || !strings.Contains(got.stdout, "created database two") {
		t.Fatalf("status %d\nstdout %q\nstderr %q", got.status, got.stdout, got.err)
	}
}

func TestParseAllBeforeConnect(t *testing.T) {
	// The address is closed: a connect attempt would be exit 6. A parse error is exit 1, first.
	addr, _ := reserveLoopbackPort()
	got := runOneShotArgs(t, addr, "", "-c", "create database app", "-c", "this is not a statement")
	if got.status != ExitUsage || !strings.Contains(got.err, "statement 2") {
		t.Fatalf("status %d stderr %q", got.status, got.err)
	}
	live := u52LiveServer(t)
	got = runOneShotArgs(t, live, "", "-c", "create database app", "-c", "this is not a statement")
	if got.status != ExitUsage {
		t.Fatalf("status %d", got.status)
	}
	if shown := runOneShotArgs(t, live, "", "-c", "show databases"); strings.Contains(shown.stdout, "app") {
		t.Fatalf("statement 1 ran although statement 2 does not parse:\n%s", shown.stdout)
	}
}

func TestOneShotNeverPrompts(t *testing.T) {
	addr := u52LiveServer(t)
	pw := u80Passwords(t, "some-new-password")
	cases := []struct {
		name  string
		extra []string
	}{
		{"password statement without a source", []string{"-c", "create user bob roles [reader@*]"}},
		{"two password statements with --password-stdin", []string{"--password-stdin", "-c", "create user bob", "-c", "create user eve"}},
		{"-f - with --password-stdin", []string{"--password-stdin", "-f", "-"}},
		{"-f - twice", []string{"-f", "-", "-f", "-"}},
		{"password-file and password-stdin", []string{"--password-file", pw, "--password-stdin", "-c", "show users"}},
	}
	for _, c := range cases {
		got := runOneShotArgs(t, addr, "bob-new-password\nbob-new-password\n", c.extra...)
		if got.status != ExitUsage {
			t.Errorf("%s: status %d stdout %q stderr %q", c.name, got.status, got.stdout, got.err)
		}
	}
	// No credentials at all is a usage error before any dial.
	var errOut bytes.Buffer
	status := RunMain(Invocation{Args: []string{"-insecure", "-address", addr, "-c", "show databases"}, Stdin: failingReader{t},
		Stdout: &bytes.Buffer{}, Stderr: &errOut, Getenv: func(string) string { return "" }})
	if status != ExitUsage {
		t.Errorf("no credentials: status %d stderr %q", status, errOut.String())
	}
	// With a source it proceeds.
	got := runOneShotArgs(t, addr, "", "--password-file", pw, "-c", "create user bob roles [reader@*]")
	if got.status != 0 {
		t.Errorf("create user with --password-file: status %d stderr %q", got.status, got.err)
	}
}

func TestEmptyStatementListIsUsageError(t *testing.T) {
	addr := u52LiveServer(t)
	for name, extra := range map[string][]string{
		"empty -c":     {"-c", ""},
		"empty file":   {"-f", writeStatements(t, "\n\n")},
		"newline -c":   {"-c", "show databases\nshow databases"},
		"missing file": {"-f", filepath.Join(t.TempDir(), "absent")},
	} {
		if got := runOneShotArgs(t, addr, "", extra...); got.status != ExitUsage {
			t.Errorf("%s: status %d stderr %q", name, got.status, got.err)
		}
	}
	if got := runOneShotArgs(t, addr, "", "-f", "-"); got.status != ExitUsage {
		t.Errorf("empty stdin: status %d", got.status)
	}
}

func TestOneShotFileFromStdin(t *testing.T) {
	addr := u52LiveServer(t)
	got := runOneShotArgs(t, addr, "create database piped\nshow databases\n", "-f", "-")
	if got.status != 0 || !strings.Contains(got.stdout, "piped") {
		t.Fatalf("status %d stdout %q stderr %q", got.status, got.stdout, got.err)
	}
}

func TestOneShotDBFlag(t *testing.T) {
	addr := u52LiveServer(t)
	if got := runOneShotArgs(t, addr, "", "-c", "create database app"); got.status != 0 {
		t.Fatal(got.err)
	}
	got := runOneShotArgs(t, addr, "", "--db", "app", "-c", "create bucket B { Name string }")
	if got.status != 0 || !strings.Contains(got.stdout, "app.B") {
		t.Fatalf("status %d stdout %q stderr %q", got.status, got.stdout, got.err)
	}
	if got = runOneShotArgs(t, addr, "", "--db", "missing", "-c", "show buckets"); got.status != ExitRefused {
		t.Fatalf("--db missing: status %d stderr %q", got.status, got.err)
	}
}

func TestOfflineStatementsDoNotDial(t *testing.T) {
	addr, _ := reserveLoopbackPort()
	got := runOneShotArgs(t, addr, "", "-c", "help")
	if got.status != 0 || got.stdout == "" {
		t.Fatalf("status %d stdout %q stderr %q", got.status, got.stdout, got.err)
	}
	// Offline needs no credentials either.
	var out, errOut bytes.Buffer
	status := RunMain(Invocation{Args: []string{"-c", "help"}, Stdin: failingReader{t}, Stdout: &out, Stderr: &errOut, Getenv: func(string) string { return "" }})
	if status != 0 {
		t.Fatalf("no-credential help: status %d stderr %q", status, errOut.String())
	}
}

func TestOneShotExitStopsWithZero(t *testing.T) {
	addr := u52LiveServer(t)
	got := runOneShotArgs(t, addr, "", "-c", "create database a", "-c", "exit", "-c", "create database b")
	if got.status != 0 || strings.Contains(got.stdout, "database b") {
		t.Fatalf("status %d stdout %q", got.status, got.stdout)
	}
}
