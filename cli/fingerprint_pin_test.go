package cli

import (
	"bytes"
	"context"
	"io"
	"strings"
	"testing"
	"time"
)

// pinArgs are the session flags that reach a ring server as root, without a pin.
func pinArgs(addr string) []string {
	return []string{"-address", addr, "-user", "root", "-password=live-test-password"}
}

// runSessionWith runs the session with no statements on stdin and returns the exit code and stderr.
func runSessionWith(t *testing.T, args []string) (int, string) {
	t.Helper()
	// An empty known_servers: a pin must work with no trust on file.
	t.Setenv("HOME", t.TempDir())
	var stderr bytes.Buffer
	status := RunMain(Invocation{
		Args: args, Stdin: strings.NewReader(""), Stdout: io.Discard, Stderr: &stderr,
		Getenv: func(string) string { return "" },
	})
	return status, stderr.String()
}

// TestFingerprintPin (T11): the pin is the whole trust decision. A right pin connects with no
// known_servers entry and no prompt; a wrong pin is exit 6 and names both fingerprints and the
// flag. Threat blocked: a machine in the path that presents its own certificate.
func TestFingerprintPin(t *testing.T) {
	addr := u52LiveServer(t)
	right := liveServerFingerprint(t, addr)
	wrong := "SHA256:" + strings.Repeat("00", 32)

	status, stderr := runSessionWith(t, append(pinArgs(addr), "-fingerprint", right))
	if status != ExitOK {
		t.Fatalf("the right pin exited %d, want %d: %q", status, ExitOK, stderr)
	}

	status, stderr = runSessionWith(t, append(pinArgs(addr), "-fingerprint", wrong))
	if status != ExitConnect {
		t.Fatalf("a wrong pin exited %d, want ExitConnect (%d): %q", status, ExitConnect, stderr)
	}
	for _, want := range []string{right, wrong, "-fingerprint"} {
		if !strings.Contains(stderr, want) {
			t.Errorf("the mismatch text lacks %q: %q", want, stderr)
		}
	}
	for _, banned := range []string{"internode", "seed_fingerprints"} {
		if strings.Contains(stderr, banned) {
			t.Errorf("the mismatch text uses server wording %q: %q", banned, stderr)
		}
	}
}

// TestFingerprintFlagRefusals: each malformed or contradictory use is a usage error (exit 1)
// before any dial. The address is closed, so a missing check shows as exit 6 instead.
// Threats blocked: a "host=fp" value (the internode syntax) silently becoming a per-host pin;
// --insecure silently overriding a pin, which would look pinned and verify nothing.
func TestFingerprintFlagRefusals(t *testing.T) {
	valid := "SHA256:" + strings.Repeat("ab", 32)
	cases := []struct {
		name string
		args []string
		want string
	}{
		{"host form", []string{"-fingerprint", "127.0.0.1:7433=" + valid}, "bare fingerprint"},
		{"malformed", []string{"-fingerprint", "SHA256:abc"}, "SHA256:<64 hex"},
		{"with insecure", []string{"-fingerprint", valid, "-insecure"}, "-insecure"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			args := append([]string{"-address", "127.0.0.1:1", "-user", "root", "-password=pw"}, tc.args...)
			status, stderr := runSessionWith(t, args)
			if status != ExitUsage {
				t.Fatalf("exit %d, want ExitUsage (%d): %q", status, ExitUsage, stderr)
			}
			if !strings.Contains(stderr, tc.want) {
				t.Errorf("stderr lacks %q: %q", tc.want, stderr)
			}
		})
	}
}

// TestFingerprintFlagRefusalsOnVerbs: dump, restore and ingest share the flag block, so the same
// refusals hold there. Against a live server a pin plus -insecure would otherwise connect.
func TestFingerprintFlagRefusalsOnVerbs(t *testing.T) {
	addr := u52LiveServer(t)
	right := liveServerFingerprint(t, addr)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for _, extra := range [][]string{
		{"-fingerprint", addr + "=" + right},
		{"-fingerprint", right, "-insecure"},
	} {
		fs, connection := verbDialFlags(t, append(pinArgs(addr), extra...)...)
		var stderr bytes.Buffer
		client, exit := dialDriverForVerb(ctx, &stderr, fs, connection)
		if client != nil {
			_ = client.Close()
			t.Fatalf("%v connected", extra)
		}
		if exit != ExitUsage {
			t.Errorf("%v exited %d, want ExitUsage: %q", extra, exit, stderr.String())
		}
	}
}

// TestTrustRefusalNamesTheFingerprintVerb: the refusal for an unpinned server names the verb that
// prints the pin, so a script author can finish the job without reading the source.
func TestTrustRefusalNamesTheFingerprintVerb(t *testing.T) {
	status, stderr := runSessionWith(t, []string{"-address", "127.0.0.1:1", "-user", "root", "-password=pw"})
	if status != ExitConnect {
		t.Fatalf("exit %d, want ExitConnect: %q", status, stderr)
	}
	if !strings.Contains(stderr, "hoarddb fingerprint") {
		t.Fatalf("the refusal does not name 'hoarddb fingerprint': %q", stderr)
	}
}
