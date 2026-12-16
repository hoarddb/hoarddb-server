package cli

import (
	"errors"
	"flag"
	"io"
	"net"
	"strings"
	"sync/atomic"
	"testing"
)

// countingProxy forwards TCP to target and counts the connections it accepted.
func countingProxy(t *testing.T, target string) (addr string, accepted *atomic.Int64) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	accepted = new(atomic.Int64)
	t.Cleanup(func() { _ = listener.Close() })
	go func() {
		for {
			client, err := listener.Accept()
			if err != nil {
				return
			}
			accepted.Add(1)
			go func() {
				server, err := net.Dial("tcp", target)
				if err != nil {
					_ = client.Close()
					return
				}
				go func() { _, _ = io.Copy(server, client); _ = server.Close() }()
				_, _ = io.Copy(client, server)
				_ = client.Close()
			}()
		}
	}()
	return listener.Addr().String(), accepted
}

// T2: the statements of one run share the connections the first statement opened; the number
// of connections does not grow with the number of statements.
func TestOneShotSourcesUseOneConnectionSet(t *testing.T) {
	server := u52LiveServer(t)
	addr, accepted := countingProxy(t, server)
	if got := runOneShotArgs(t, addr, "", "-c", "show databases"); got.status != 0 {
		t.Fatalf("one statement: %d %q", got.status, got.err)
	}
	one := accepted.Load()
	accepted.Store(0)
	args := []string{}
	for range 8 {
		args = append(args, "-c", "show databases")
	}
	if got := runOneShotArgs(t, addr, "", args...); got.status != 0 {
		t.Fatalf("eight statements: %d %q", got.status, got.err)
	}
	if many := accepted.Load(); many != one || one == 0 {
		t.Fatalf("one statement opened %d connections and eight opened %d", one, many)
	}
}

// T14: a write the server answers with a transient refusal is exit 8, not 2.
func TestUnavailableIsExit8(t *testing.T) {
	addr := u52LiveServer(t)
	got := runOneShotArgs(t, addr, "", "-c", "create database app", "-c", "create database app")
	if got.status != ExitUnavailable {
		t.Fatalf("status %d stderr %q", got.status, got.err)
	}
}

// The exit code of a --continue-on-error run is the FIRST failure's: 8 (CONFLICT) then 2 (NOT_FOUND).
func TestContinueOnErrorExitsWithTheFirstFailure(t *testing.T) {
	addr := u52LiveServer(t)
	got := runOneShotArgs(t, addr, "", "--continue-on-error", "-c", "create database app", "-c", "create database app",
		"-c", "describe database nope", "-c", "show databases")
	if got.status != ExitUnavailable || !strings.Contains(got.stdout, "app") {
		t.Fatalf("status %d\nstdout %q\nstderr %q", got.status, got.stdout, got.err)
	}
	if strings.Count(got.err, "CLI error:") != 2 {
		t.Fatalf("both failures should be reported: %q", got.err)
	}
}

// Each refusal is named in its own words, so an exit 1 from some other cause cannot pass for it.
// The stdin holds valid statements, so only the refusal itself can produce the usage error.
func TestOneShotRefusalsAreNamed(t *testing.T) {
	addr := u52LiveServer(t)
	cases := []struct {
		name  string
		extra []string
		want  string
	}{
		{"-f - twice", []string{"-f", "-", "-f", "-"}, "-f - was given twice"},
		{"-f - with --password-stdin", []string{"--password-stdin", "-f", "-"}, "both read standard input"},
		{"bare -password", []string{"-password", "-c", "show databases"}, "never prompts"},
		{"password statement without a source", []string{"-c", "create user bob"}, "never prompts for one"},
	}
	for _, c := range cases {
		args := c.extra
		if c.name == "bare -password" {
			// -password replaces -password=VALUE, so it is run without the helper's credential flag.
			var errOut strings.Builder
			status := RunMain(Invocation{Args: append([]string{"-insecure", "-address", addr, "-user", "root"}, args...),
				Stdin: strings.NewReader("show databases\n"), Stdout: io.Discard, Stderr: &errOut, Getenv: func(string) string { return "" }})
			if status != ExitUsage || !strings.Contains(errOut.String(), c.want) {
				t.Errorf("%s: status %d stderr %q", c.name, status, errOut.String())
			}
			continue
		}
		got := runOneShotArgs(t, addr, "show databases\n", args...)
		if got.status != ExitUsage || !strings.Contains(got.err, c.want) {
			t.Errorf("%s: status %d stderr %q", c.name, got.status, got.err)
		}
	}
}

func TestOneShotConnectSpecNeverPrompts(t *testing.T) {
	fs := flag.NewFlagSet("t", flag.ContinueOnError)
	flags := registerGlobalFlags(fs)
	if !oneShotConnectSpec(Invocation{}, fs, flags).NoPrompt {
		t.Fatal("a one-shot run must resolve its connection with NoPrompt")
	}
	options, err := resolveConnection(oneShotConnectSpec(Invocation{Getenv: func(string) string { return "" }}, fs, flags))
	if err != nil {
		t.Skipf("resolveConnection: %v", err)
	}
	if !NewCLI(options...).noPrompt {
		t.Fatal("NoPrompt did not reach the CLI")
	}
}

func TestConfiguredOneShotSessionRefusesToPrompt(t *testing.T) {
	session := NewRingSession(nil)
	configureOneShotSession(session, Invocation{Stdin: strings.NewReader("")}, &globalFlags{})
	_, err := session.promptPassword()
	var refused *RingError
	if !errors.As(err, &refused) || refused.Exit != ExitUsage {
		t.Fatalf("got %v", err)
	}
	stdin := &globalFlags{passwordStdin: true}
	piped := NewRingSession(nil)
	configureOneShotSession(piped, Invocation{Stdin: strings.NewReader("secret-line\n")}, stdin)
	if line, err := piped.script(); err != nil || line != "secret-line" {
		t.Fatalf("--password-stdin line: %q %v", line, err)
	}
}

func TestReadSourcesOriginsAndBlankLines(t *testing.T) {
	file := writeStatements(t, "\nshow databases\n\n  \nshow users\n")
	var sources statementSources
	_ = sources.flag(sourceEval).Set("status")
	_ = sources.flag(sourceFile).Set(file)
	_ = sources.flag(sourceEval).Set("nodes")
	_ = sources.flag(sourceFile).Set("-")
	got, err := readSources(strings.NewReader("help\n"), sources)
	if err != nil {
		t.Fatal(err)
	}
	want := []struct{ origin, text string }{
		{"-c#1", "status"}, {file + ":2", "show databases"}, {file + ":5", "show users"}, {"-c#2", "nodes"}, {"stdin:1", "help"},
	}
	if len(got) != len(want) {
		t.Fatalf("got %+v", got)
	}
	for i, w := range want {
		if got[i].Origin != w.origin || got[i].Text != w.text || got[i].Index != i+1 {
			t.Errorf("statement %d: %+v, want %+v", i+1, got[i], w)
		}
	}
	var single statementSources
	_ = single.flag(sourceEval).Set("status")
	if one, err := readSources(nil, single); err != nil || one[0].Origin != "-c" {
		t.Fatalf("a lone -c is origin -c: %+v %v", one, err)
	}
}

func TestReadSourcesRefusesAnEmbeddedNewline(t *testing.T) {
	var sources statementSources
	_ = sources.flag(sourceEval).Set("show databases\nshow users")
	if _, err := readSources(nil, sources); err == nil || !strings.Contains(err.Error(), "newline") {
		t.Fatalf("got %v", err)
	}
}
