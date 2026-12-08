package cli

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/tls"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-go/ring"

	"github.com/hoarddb/hoarddb-server/transport"
)

// verbDialFlags parses a verb's connection flags the way a verb runner does,
// and keeps the flag set so the dial can tell an explicit -address from the
// configuration file's.
func verbDialFlags(t *testing.T, args ...string) (*flag.FlagSet, *connectionFlags) {
	t.Helper()
	fs := flag.NewFlagSet("hoarddb ingest", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	connection := registerConnectionFlags(fs)
	if err := fs.Parse(args); err != nil {
		t.Fatalf("parsing the connection flags: %v", err)
	}
	return fs, connection
}

// TestVerbDialRefusesWithoutFingerprintOrInsecure: a verb refuses a ring it
// cannot trust before it dials, with the session's own text and exit code, so
// the two entry points cannot drift apart.
func TestVerbDialRefusesWithoutFingerprintOrInsecure(t *testing.T) {
	fs, connection := verbDialFlags(t, "-address", "127.0.0.1:1", "-user", "root", "-password=pw")
	var stderr bytes.Buffer
	client, exit := dialDriverForVerb(context.Background(), &stderr, fs, connection)
	if client != nil {
		t.Fatal("a dial that trusts nothing returned a client")
	}
	if exit != ExitConnect {
		t.Fatalf("the verb refused with exit %d, want ExitConnect (%d): %q", exit, ExitConnect, stderr.String())
	}
	if !strings.Contains(stderr.String(), "-fingerprint SHA256:<hex>") || !strings.Contains(stderr.String(), "-insecure") {
		t.Fatalf("the refusal names neither fix: %q", stderr.String())
	}

	// The session's own text, driven through RunMain with no server needed:
	// the trust rule refuses before any dial.
	var sessionErr bytes.Buffer
	status := RunMain(Invocation{
		Args:   []string{"-address", "127.0.0.1:1", "-user", "root", "-password=pw"},
		Stdin:  strings.NewReader(""),
		Stdout: io.Discard, Stderr: &sessionErr,
		Getenv: func(string) string { return "" },
	})
	if status != ExitConnect {
		t.Fatalf("the session refused with exit %d, want ExitConnect (%d): %q", status, ExitConnect, sessionErr.String())
	}
	if stderr.String() != sessionErr.String() {
		t.Fatalf("the verb says %q, the session says %q", stderr.String(), sessionErr.String())
	}
}

// TestVerbDialUsesCredentialsFromTheFlags: the verb dial honours -address,
// -user, -password and -insecure from its own flag set, and prints the
// insecure warning on the stream it was given.
func TestVerbDialUsesCredentialsFromTheFlags(t *testing.T) {
	addr := u52LiveServer(t)
	fs, connection := verbDialFlags(t, "-address", addr, "-user", "root", "-password=live-test-password", "-insecure")
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	var stderr bytes.Buffer
	client, exit := dialDriverForVerb(ctx, &stderr, fs, connection)
	if client == nil {
		t.Fatalf("the verb dial failed with exit %d: %q", exit, stderr.String())
	}
	if exit != ExitOK {
		t.Fatalf("a working dial returned exit %d, want ExitOK (%d)", exit, ExitOK)
	}
	t.Cleanup(func() {
		if err := client.Close(); err != nil {
			t.Errorf("closing the client: %v", err)
		}
	})
	if _, err := client.ShowDatabases(ctx, ring.PageRequest{Limit: 10}); err != nil {
		t.Fatalf("the client the verb dial returned does not answer: %v", err)
	}
	if !strings.Contains(stderr.String(), "TLS certificate verification is disabled") {
		t.Fatalf("the insecure dial printed no warning: %q", stderr.String())
	}
}

// TestRedialReturnsAWorkingClientAfterTheFirstIsClosed: a connection that died
// mid-run is replaced by a new dial with the same flags, and the replacement
// answers.
func TestRedialReturnsAWorkingClientAfterTheFirstIsClosed(t *testing.T) {
	addr := u52LiveServer(t)
	fs, connection := verbDialFlags(t, "-address", addr, "-user", "root", "-password=live-test-password", "-insecure")
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	var stderr bytes.Buffer
	first, exit := dialDriverForVerb(ctx, &stderr, fs, connection)
	if first == nil {
		t.Fatalf("the verb dial failed with exit %d: %q", exit, stderr.String())
	}
	if err := first.Close(); err != nil {
		t.Fatalf("closing the first client: %v", err)
	}
	second, exit := dialDriverForVerb(ctx, &stderr, fs, connection)
	if second == nil {
		t.Fatalf("redial after the first client closed: exit %d: %q", exit, stderr.String())
	}
	t.Cleanup(func() {
		if err := second.Close(); err != nil {
			t.Errorf("closing the redialed client: %v", err)
		}
	})
	if second == first {
		t.Fatal("redial returned the closed client")
	}
	if _, err := second.ShowDatabases(ctx, ring.PageRequest{Limit: 10}); err != nil {
		t.Fatalf("the redialed client does not answer: %v", err)
	}
}

// liveServerFingerprint reads the fingerprint a ring server presents, the value
// the server prints when it starts, so a test can pin the right key and a wrong one.
func liveServerFingerprint(t *testing.T, addr string) string {
	t.Helper()
	conn, err := tls.Dial("tcp", addr, &tls.Config{InsecureSkipVerify: true}) //nolint:gosec // reading the presented key to pin it, in a test
	if err != nil {
		t.Fatalf("reading the server's key: %v", err)
	}
	defer func() { _ = conn.Close() }()
	pub, ok := conn.ConnectionState().PeerCertificates[0].PublicKey.(ed25519.PublicKey)
	if !ok {
		t.Fatal("the server presented no ed25519 key")
	}
	return transport.Fingerprint(pub)
}

// TestVerbDialHonoursFingerprint: a verb dial pins the server by -fingerprint. A
// wrong pin is ExitConnect and no client; the right pin connects, with no
// insecure warning; a pin given twice is refused as usage, as in the session.
func TestVerbDialHonoursFingerprint(t *testing.T) {
	addr := u52LiveServer(t)
	right := liveServerFingerprint(t, addr)
	wrong := "SHA256:" + strings.Repeat("00", 32)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	base := []string{"-address", addr, "-user", "root", "-password=live-test-password"}

	var wrongErr bytes.Buffer
	fs, connection := verbDialFlags(t, append(base, "-fingerprint", wrong)...)
	client, exit := dialDriverForVerb(ctx, &wrongErr, fs, connection)
	if client != nil {
		t.Fatal("a wrong pin returned a client")
	}
	if exit != ExitConnect {
		t.Fatalf("a wrong pin exited %d, want ExitConnect (%d): %q", exit, ExitConnect, wrongErr.String())
	}

	var rightErr bytes.Buffer
	fs, connection = verbDialFlags(t, append(base, "-fingerprint", right)...)
	client, exit = dialDriverForVerb(ctx, &rightErr, fs, connection)
	if client == nil || exit != ExitOK {
		t.Fatalf("the right pin did not connect: exit %d: %q", exit, rightErr.String())
	}
	opened := client
	t.Cleanup(func() {
		if err := opened.Close(); err != nil {
			t.Errorf("closing the client: %v", err)
		}
	})
	if strings.Contains(rightErr.String(), "TLS certificate verification is disabled") {
		t.Fatalf("a pinned dial printed the insecure warning: %q", rightErr.String())
	}

	// A verb takes one -fingerprint per member: a second pin is a second member, not a
	// refusal, so the same server still connects with both pins given.
	var twiceErr bytes.Buffer
	fs, connection = verbDialFlags(t, append(base, "-fingerprint", right, "-fingerprint", wrong)...)
	client, exit = dialDriverForVerb(ctx, &twiceErr, fs, connection)
	if client == nil || exit != ExitOK {
		t.Fatalf("a pin per member: exit %d, want ExitOK (%d): %q", exit, ExitOK, twiceErr.String())
	}
	t.Cleanup(func() {
		if err := client.Close(); err != nil {
			t.Errorf("closing the client: %v", err)
		}
	})
}

// The driver dial tests below read the process-wide slog handler through stderr, so none of them
// calls t.Parallel.

// TestDriverDialRefusesWithoutFingerprintOrInsecure: a dial that trusts no server is refused with
// the session's text and ExitConnect before any byte is sent.
func TestDriverDialRefusesWithoutFingerprintOrInsecure(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	accepted := make(chan struct{}, 1)
	go func() {
		if conn, err := listener.Accept(); err == nil {
			accepted <- struct{}{}
			_ = conn.Close()
		}
	}()
	fs, connection := verbDialFlags(t, "-address", listener.Addr().String(), "-user", "root", "-password=pw")
	var stderr bytes.Buffer
	client, exit := dialDriverForVerb(context.Background(), &stderr, fs, connection)
	if client != nil || exit != ExitConnect {
		t.Fatalf("a dial that trusts nothing: client %v, exit %d, want nil and ExitConnect", client, exit)
	}
	if !strings.Contains(stderr.String(), ringTrustRefusal) {
		t.Fatalf("the refusal says %q, want ringTrustRefusal", stderr.String())
	}
	select {
	case <-accepted:
		t.Fatal("the refused dial opened a connection")
	case <-time.After(200 * time.Millisecond):
	}
}

// TestDriverDialNamesTheFingerprintFlagOnAMismatch: a wrong pin says what the server presented and
// names -fingerprint, never the driver's Options fields.
func TestDriverDialNamesTheFingerprintFlagOnAMismatch(t *testing.T) {
	addr := u52LiveServer(t)
	wrong := "SHA256:" + strings.Repeat("00", 32)
	fs, connection := verbDialFlags(t, "-address", addr, "-user", "root", "-password=live-test-password", "-fingerprint", wrong)
	var stderr bytes.Buffer
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	client, exit := dialDriverForVerb(ctx, &stderr, fs, connection)
	if client != nil || exit != ExitConnect {
		t.Fatalf("a wrong pin: client %v, exit %d, want nil and ExitConnect", client, exit)
	}
	text := stderr.String()
	if !strings.Contains(text, "Failed to connect to "+addr+":") || !strings.Contains(text, "-fingerprint") || strings.Contains(text, "Options.") {
		t.Fatalf("the mismatch text is %q", text)
	}
	if !strings.Contains(text, liveServerFingerprint(t, addr)) {
		t.Fatalf("the mismatch text does not give the fingerprint the server presented: %q", text)
	}
}

// TestDriverDialRefusedLoginIsExitAuth: a wrong password is ExitAuth, names the user and the flags,
// and carries neither Options nor the driver's own prefix a second time.
func TestDriverDialRefusedLoginIsExitAuth(t *testing.T) {
	addr := u52LiveServer(t)
	fs, connection := verbDialFlags(t, "-address", addr, "-user", "root", "-password=not-the-password", "-insecure")
	var stderr bytes.Buffer
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	client, exit := dialDriverForVerb(ctx, &stderr, fs, connection)
	if client != nil || exit != ExitAuth {
		t.Fatalf("a wrong password: client %v, exit %d, want nil and ExitAuth (%d): %q", client, exit, ExitAuth, stderr.String())
	}
	text := stderr.String()
	if !strings.Contains(text, `refused the scram-argon2id login for "root"`) || !strings.Contains(text, "HOARDDB_ROOT_PASSWORD") {
		t.Fatalf("the refusal text is %q", text)
	}
	if strings.Contains(text, "Options") || strings.Contains(text, "ring: ") {
		t.Fatalf("the refusal leaks driver wording: %q", text)
	}
}

// TestALoginReplyThatNeverCameIsExitConnect: only a refused login is ExitAuth; a reply that never
// arrived may be the server's per-host connection limit, which a retry can clear.
func TestALoginReplyThatNeverCameIsExitConnect(t *testing.T) {
	lost := errors.New("ring: reading the login reply from a:1: EOF. If the server closed the connection without a word it may be refusing connections from this host past its limit")
	if exit := ringConnectExit(lost); exit != ExitConnect {
		t.Fatalf("a lost login reply exited %d, want ExitConnect (%d)", exit, ExitConnect)
	}
	for name, refused := range map[string]error{
		"refused exchange": errors.New(`ring: a:1: the server refused the scram-argon2id login for "root" (CREDENTIALS): invalid username or password`),
		"older client":     errors.New(`ring: a:1 rejected the login of user "root": wrong user or password`),
		"password changed": fmt.Errorf("login ended: %w", ring.ErrPasswordChanged),
		"server proof":     fmt.Errorf("login ended: %w", ring.ErrServerProofFailed),
	} {
		if exit := ringConnectExit(refused); exit != ExitAuth {
			t.Errorf("%s exited %d, want ExitAuth (%d)", name, exit, ExitAuth)
		}
	}
	rateLimited := errors.New(`ring: a:1: the server refused the scram-argon2id login for "root" (RATE_LIMITED): too many logins`)
	if exit := ringConnectExit(rateLimited); exit != ExitConnect {
		t.Errorf("a rate limited login exited %d, want ExitConnect (%d): a retry clears it", exit, ExitConnect)
	}
}

// TestDriverConnectTextRewritesTheLimitHint: the driver's connection-limit advice names
// Options.PoolSize, which a CLI user cannot set.
func TestDriverConnectTextRewritesTheLimitHint(t *testing.T) {
	driverText := "ring: reading the login reply from a:1: EOF. If the server closed the connection without a word it may be refusing connections " +
		"from this host past its limit (HOARDDB_TCP_MAX_CONNS_PER_IP, 64 by default): To fix it, lower Options.PoolSize (a Client opens up to 8 connections " +
		"to each member by default), share one Client across goroutines instead of dialling one per worker, " +
		"or raise HOARDDB_TCP_MAX_CONNS_PER_IP (tcp.max_conns_per_ip) on the server"
	text := driverConnectText(errors.New(driverText), "a:1")
	if strings.Contains(text, "Options") || strings.Contains(text, "ring: ") || !strings.Contains(text, "raise HOARDDB_TCP_MAX_CONNS_PER_IP (tcp.max_conns_per_ip)") {
		t.Fatalf("the limit hint reads %q", text)
	}
}

// TestTheSessionTakesOneFingerprintPerMember: -fingerprint given once per member dials, whichever
// pin comes first, where the old session refused the second.
func TestTheSessionTakesOneFingerprintPerMember(t *testing.T) {
	addr := u52LiveServer(t)
	right := liveServerFingerprint(t, addr)
	other := "SHA256:" + strings.Repeat("11", 32)
	for _, pins := range [][]string{{right, other}, {other, right}} {
		var stderr, notice bytes.Buffer
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		flags := &globalFlags{fingerprints: fingerprintFlag(pins)}
		client, gotAddr, user, exit := dialDriverSession(ctx, &stderr, &notice, flags,
			[]CLIOption{WithAddress(addr), WithCredentials("root", "live-test-password")})
		if client == nil || exit != ExitOK || gotAddr != addr || user != "root" {
			cancel()
			t.Fatalf("pins %v: client %v, exit %d, addr %q, user %q: %q", pins, client, exit, gotAddr, user, stderr.String())
		}
		if _, err := client.ShowDatabases(ctx, ring.PageRequest{Limit: 10}); err != nil {
			t.Errorf("pins %v: the client does not answer: %v", pins, err)
		}
		_ = client.Close()
		cancel()
	}
}

// TestInsecureWarningIsPrintedOnce: -insecure prints the CLI's warning once and the driver's own
// record about it never reaches the command's stderr.
func TestInsecureWarningIsPrintedOnce(t *testing.T) {
	addr := u52LiveServer(t)
	var stderr, notice bytes.Buffer
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	flags := &globalFlags{insecure: true}
	client, _, _, exit := dialDriverSession(ctx, &stderr, &notice, flags,
		[]CLIOption{WithAddress(addr), WithCredentials("root", "live-test-password")})
	if client == nil || exit != ExitOK {
		t.Fatalf("an insecure dial: exit %d: %q", exit, stderr.String())
	}
	if _, err := client.ShowDatabases(ctx, ring.PageRequest{Limit: 10}); err != nil {
		t.Fatal(err)
	}
	_ = client.Close()
	if count := strings.Count(notice.String(), "TLS certificate verification is disabled"); count != 1 {
		t.Fatalf("the CLI warning was printed %d times, want 1: %q", count, notice.String())
	}
	if strings.Contains(stderr.String(), "verification disabled by an explicit") || strings.Contains(stderr.String(), "ring.Options") {
		t.Fatalf("the driver's insecure record reached stderr: %q", stderr.String())
	}
}
