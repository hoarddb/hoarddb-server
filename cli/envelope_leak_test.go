package cli

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// runJSONWith runs the binary with --json and an environment, standard input and terminal flag of
// the test's choosing. The address is closed on purpose: every case here fails before a dial.
func runJSONWith(t *testing.T, env map[string]string, stdin string, args ...string) jsonRunResult {
	t.Helper()
	out := &countingWriter{}
	var errOut bytes.Buffer
	status := RunMain(Invocation{Args: args, Stdin: strings.NewReader(stdin), Stdout: out, Stderr: &errOut,
		Getenv: func(key string) string { return env[key] }})
	return jsonRunResult{status: status, stdout: out, stderr: errOut.String()}
}

// TestPreflightParseErrorNeverEchoesAnyCredential: the pre-flight parse error quotes the statement
// and runs before the dial, so every source of a credential must already be known to the redactor.
func TestPreflightParseErrorNeverEchoesAnyCredential(t *testing.T) {
	passwordFile := filepath.Join(t.TempDir(), "new-password")
	if err := os.WriteFile(passwordFile, []byte("newpass-SECRET-22\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	base := []string{"-insecure", "-address", "127.0.0.1:1", "-user", "root", "--json"}
	cases := []struct {
		name   string
		secret string
		env    map[string]string
		stdin  string
		extra  []string
	}{
		{"flag", "flagpass-SECRET-0", nil, "", []string{"-password=flagpass-SECRET-0"}},
		{"environment", "envpass-SECRET-1", map[string]string{"HOARDDB_ROOT_PASSWORD": "envpass-SECRET-1"}, "", nil},
		{"password file", "newpass-SECRET-22", map[string]string{"HOARDDB_ROOT_PASSWORD": "login-pass-unrelated"}, "", []string{"--password-file", passwordFile}},
		{"password stdin", "stdinpass-SECRET-3", map[string]string{"HOARDDB_ROOT_PASSWORD": "login-pass-unrelated"}, "stdinpass-SECRET-3\n", []string{"--password-stdin"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			// config.Load reads the process environment, so the password goes there.
			t.Setenv("HOARDDB_ROOT_PASSWORD", tc.env["HOARDDB_ROOT_PASSWORD"])
			args := append(append([]string{}, base...), tc.extra...)
			args = append(args, "-c", "show "+tc.secret)
			got := runJSONWith(t, tc.env, tc.stdin, args...)
			if got.status != ExitUsage {
				t.Fatalf("status %d, want %d; stderr %q", got.status, ExitUsage, got.stderr)
			}
			if len(got.stdout.writes) != 1 {
				t.Fatalf("want one object, got %q", got.stdout.writes)
			}
			assertNoCanary(t, "stdout", strings.Join(got.stdout.writes, ""), []string{tc.secret})
			assertNoCanary(t, "stderr", got.stderr, []string{tc.secret})
			if !strings.Contains(got.stdout.writes[0], redactedMark) {
				t.Errorf("the echoed statement was not redacted: %q", got.stdout.writes[0])
			}
		})
	}
}

// TestDialFailureMessageIsTheWholeText: the object carries every line the dial printed, not the last.
func TestDialFailureMessageIsTheWholeText(t *testing.T) {
	t.Setenv("HOARDDB_ROOT_PASSWORD", "")
	got := runJSONArgs(t, []string{"-insecure", "-address", u52LiveServer(t), "-user", "root", "--json", "-c", "show databases"}, "", false)
	if got.status != ExitUsage {
		t.Fatalf("status %d, stderr %q", got.status, got.stderr)
	}
	objects := decodeObjects(t, got.stdout)
	failure, _ := objects[0]["error"].(map[string]any)
	message, _ := failure["message"].(string)
	lines := strings.Split(strings.TrimSpace(got.stderr), "\n")
	if len(lines) < 2 {
		t.Fatalf("this case needs a multi-line refusal, got %q", got.stderr)
	}
	for _, line := range lines {
		if !strings.Contains(message, strings.TrimSpace(line)) {
			t.Errorf("message %q lacks the stderr line %q", message, line)
		}
	}
}

// TestFlagErrorsAreInvocationObjects: a refused flag or flag combination writes the index 0 object and
// keeps its text on stderr; a terminal with no source (T19) and a run of only exit stay quiet on stdout.
func TestFlagErrorsAreInvocationObjects(t *testing.T) {
	cases := []struct {
		name string
		args []string
	}{
		{"unknown flag", []string{"--json", "-bogus"}},
		{"unknown flag first", []string{"-bogus", "--json"}},
		{"password sources", []string{"--json", "--password-file", "x", "--password-stdin", "-c", "show databases"}},
		{"leftover word", []string{"--json", "show databases"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := runJSONWith(t, nil, "", tc.args...)
			if got.status != ExitUsage {
				t.Fatalf("status %d", got.status)
			}
			objects := decodeObjects(t, got.stdout)
			if len(objects) != 1 || objects[0]["index"] != float64(0) || objects[0]["origin"] != "invocation" {
				t.Fatalf("want one invocation object, got %q", got.stdout.writes)
			}
			failure, _ := objects[0]["error"].(map[string]any)
			if failure["class"] != "usage" || strings.TrimSpace(got.stderr) == "" {
				t.Fatalf("error %v stderr %q", failure, got.stderr)
			}
		})
	}
	only := runJSONWith(t, nil, "", "--json", "-c", "exit")
	if only.status != ExitOK || len(only.stdout.writes) != 0 {
		t.Fatalf("a run of only exit: status %d stdout %q", only.status, only.stdout.writes)
	}
}

// TestObjectStaysBelowPipeBuf: an echoed statement of any size cannot make an object a pipe reader
// sees in pieces.
func TestObjectStaysBelowPipeBuf(t *testing.T) {
	huge := "show " + strings.Repeat("x", 2<<20) + "\n"
	t.Setenv("HOARDDB_ROOT_PASSWORD", "login-pass-unrelated")
	got := runJSONWith(t, nil, huge,
		"-insecure", "-address", "127.0.0.1:1", "--json")
	if got.status != ExitUsage || len(got.stdout.writes) != 1 {
		t.Fatalf("status %d, writes %d", got.status, len(got.stdout.writes))
	}
	if n := len(got.stdout.writes[0]); n > 2048 {
		t.Fatalf("the object is %d bytes, over the cap plus overhead", n)
	}
	var object map[string]any
	if err := json.Unmarshal([]byte(got.stdout.writes[0]), &object); err != nil {
		t.Fatal(err)
	}
}
