package cli

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// runWithProcessStreams runs RunMain with the process's stdout and stderr sent to files, because
// the verbs still write to os.Stdout and os.Stderr rather than to the Invocation's streams.
func runWithProcessStreams(t *testing.T, args ...string) (code int, output string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "output")
	captured, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	realStdout, realStderr := os.Stdout, os.Stderr
	os.Stdout, os.Stderr = captured, captured
	defer func() { os.Stdout, os.Stderr = realStdout, realStderr }()
	code, stdout, stderr := runMainCapturing(t, args...)
	if err := captured.Close(); err != nil {
		t.Fatal(err)
	}
	written, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return code, stdout + stderr + string(written)
}

// TestTheRetiredTokenFlagNeverEchoesItsValue (final review F7): the value given to the
// retired -auth-token flag is a credential, so its refusal names the fix and never prints the
// value, in either spelling, on the session or on a verb. The flag package's own refusal of a
// bad flag value quotes the value; the retired flag must not reach it.
func TestTheRetiredTokenFlagNeverEchoesItsValue(t *testing.T) {
	const secret = "s3cret-login-token"
	for _, verb := range [][]string{nil, {"dump"}, {"restore"}, {"ingest"}, {"seed"}, {"plan"}} {
		for _, spelling := range [][]string{{"-auth-token=" + secret}, {"--auth-token=" + secret}, {"-auth-token", secret}} {
			args := append(append(append([]string{}, verb...), spelling...), "-address", "127.0.0.1:1")
			t.Run(strings.Join(args[:len(args)-2], " "), func(t *testing.T) {
				code, output := runWithProcessStreams(t, args...)
				if code == ExitOK {
					t.Fatalf("hoarddb %v exited 0: the retired flag was accepted", args)
				}
				if strings.Contains(output, secret) {
					t.Fatalf("hoarddb %v printed the flag's value:\n%s", args, output)
				}
				if !strings.Contains(output, "no longer") {
					t.Fatalf("hoarddb %v did not say why the flag is refused:\n%s", args, output)
				}
			})
		}
	}
}
