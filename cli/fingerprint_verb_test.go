package cli

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/transport"
)

func runFingerprint(args ...string) (int, string, string) {
	var stdout, stderr bytes.Buffer
	code := runFingerprintVerb(args, &stdout, &stderr)
	return code, stdout.String(), stderr.String()
}

// TestFingerprintVerbMatchesServer (T12): the verb prints exactly what the server logs and what a
// client sees in a handshake, and it works with the key file unreadable, so it can only have read
// the certificate. Threat blocked: a verb that opened server.key would put private key material
// in reach of a CI job that only needs the public pin.
func TestFingerprintVerbMatchesServer(t *testing.T) {
	keyDir := t.TempDir()
	paths, logged, err := transport.GenerateEd25519Keys(keyDir)
	if err != nil {
		t.Fatal(err)
	}
	tlsConfig, err := transport.LoadTLSConfig(paths, "")
	if err != nil {
		t.Fatal(err)
	}
	listener, err := tls.Listen("tcp", "127.0.0.1:0", tlsConfig)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go func() { _ = conn.(*tls.Conn).Handshake(); _ = conn.Close() }()
		}
	}()
	handshake := liveServerFingerprint(t, listener.Addr().String())

	if err := os.Chmod(paths.Key, 0); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(paths.Key, 0o600) })
	if _, readErr := os.ReadFile(paths.Key); readErr == nil {
		t.Skip("the key file is still readable (running as root)")
	}

	code, stdout, stderr := runFingerprint(paths.Cert)
	if code != ExitOK || stderr != "" {
		t.Fatalf("exit %d, stderr %q", code, stderr)
	}
	if got := strings.TrimSuffix(stdout, "\n"); got != logged || got != handshake || !strings.HasSuffix(stdout, "\n") {
		t.Fatalf("verb printed %q; server logged %q; handshake showed %q", stdout, logged, handshake)
	}
}

// TestFingerprintVerbRefusals: every refusal is exit 1 and names the fix. Threat blocked: printing
// a fingerprint for something that is not the server's certificate (a key file, a non-ed25519
// certificate) that the user would then pin.
func TestFingerprintVerbRefusals(t *testing.T) {
	dir := t.TempDir()
	notPEM := filepath.Join(dir, "notes.txt")
	if err := os.WriteFile(notPEM, []byte("hello"), 0o600); err != nil {
		t.Fatal(err)
	}
	paths, _, err := transport.GenerateEd25519Keys(filepath.Join(dir, "keys"))
	if err != nil {
		t.Fatal(err)
	}
	// A PEM block that is not a certificate: the key file must be refused, never read for its key.
	keyAsInput := paths.Key
	ecdsaCert := writeECDSACert(t, dir)

	cases := []struct {
		name string
		args []string
		want string
	}{
		{"no argument", nil, "hoarddb fingerprint <path"},
		{"two arguments", []string{paths.Cert, paths.Cert}, "hoarddb fingerprint <path"},
		{"missing file", []string{filepath.Join(dir, "absent.crt")}, "server.crt"},
		{"not PEM", []string{notPEM}, "PEM"},
		{"a key file", []string{keyAsInput}, "certificate"},
		{"not ed25519", []string{ecdsaCert}, "ed25519"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			code, stdout, stderr := runFingerprint(tc.args...)
			if code != ExitUsage || stdout != "" {
				t.Fatalf("exit %d, stdout %q, stderr %q", code, stdout, stderr)
			}
			if !strings.Contains(stderr, tc.want) {
				t.Errorf("stderr lacks %q: %q", tc.want, stderr)
			}
		})
	}
}

// writeECDSACert writes a self-signed certificate whose key is not ed25519.
func writeECDSACert(t *testing.T, dir string) string {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "not-ed25519"}}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "ecdsa.crt")
	if err := os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// TestFingerprintVerbIsRegistered: RunMain dispatches the verb before flag parsing, with no server.
func TestFingerprintVerbIsRegistered(t *testing.T) {
	paths, logged, err := transport.GenerateEd25519Keys(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	var stdout, stderr bytes.Buffer
	inv := Invocation{Args: []string{"fingerprint", paths.Cert}, Stdout: &stdout, Stderr: &stderr, Getenv: func(string) string { return "" }}
	if code := RunMain(inv); code != ExitOK {
		t.Fatalf("RunMain fingerprint %s (%s) exited %d: %s", paths.Cert, logged, code, stderr.String())
	}
	if got := strings.TrimSpace(stdout.String()); got != logged {
		t.Fatalf("the verb printed %q through the Invocation, want the server's logged %q", got, logged)
	}
}

// TestFingerprintVerbRefusesAKeyFile: a private key handed to the verb is refused with the message
// that names the certificate and says never server.key, and nothing is printed. Threat blocked:
// the verb parsing server.key for its public part, or a user pinning a fingerprint computed from
// the wrong file. The message is the only guide a user has, so its wording is asserted here.
func TestFingerprintVerbRefusesAKeyFile(t *testing.T) {
	paths, _, err := transport.GenerateEd25519Keys(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	code, stdout, stderr := runFingerprint(paths.Key)
	if code != ExitUsage || stdout != "" {
		t.Fatalf("exit %d, stdout %q, stderr %q", code, stdout, stderr)
	}
	for _, want := range []string{"not a certificate", "never server.key"} {
		if !strings.Contains(stderr, want) {
			t.Errorf("stderr lacks %q: %q", want, stderr)
		}
	}
}
