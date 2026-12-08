package server

import (
	"crypto/tls"
	"os"
	"testing"

	"github.com/hoarddb/hoarddb-server/config"
	"github.com/hoarddb/hoarddb-server/transport"
)

// Internode TLS pinning tests. The acceptance test is
// TestInternodeRejectsUnpinnedCertificate: it must fail on the pre-fix code
// (where every internode dial passed a nil known-servers store and therefore
// accepted any certificate) and pass after the fix.

// TestFingerprintFormatUnified: the value computed from a PEM certificate and
// the value computed from the parsed public key are the same canonical
// string, and ParseFingerprint accepts it. A mismatch here fails every join
// in a confusing way.
func TestFingerprintFormatUnified(t *testing.T) {
	dir := t.TempDir()
	paths, _, err := transport.GenerateEd25519Keys(dir)
	if err != nil {
		t.Fatalf("GenerateEd25519Keys: %v", err)
	}
	certPEM, err := os.ReadFile(paths.Cert)
	if err != nil {
		t.Fatalf("read certificate: %v", err)
	}
	got, err := FingerprintFromCert(certPEM)
	if err != nil {
		t.Fatalf("FingerprintFromCert: %v", err)
	}
	cert, err := tls.LoadX509KeyPair(paths.Cert, paths.Key)
	if err != nil {
		t.Fatalf("load key pair: %v", err)
	}
	pub, err := transport.ParseEd25519PublicKey(cert)
	if err != nil {
		t.Fatalf("parse public key: %v", err)
	}
	if want := transport.Fingerprint(pub); got != want {
		t.Fatalf("FingerprintFromCert = %q, transport.Fingerprint = %q", got, want)
	}
	if _, err := transport.ParseFingerprint(got); err != nil {
		t.Fatalf("ParseFingerprint rejects the canonical value %q: %v", got, err)
	}
}

// TestSingleNodeUnaffected: no seeds means no pinning, no new failure mode,
// and no cluster state (the common case).
func TestSingleNodeUnaffected(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.Storage.DataDir = t.TempDir()
	cfg.Server.Listen = "127.0.0.1:0"
	cfg.TCP.Listen = "127.0.0.1:0"
	cfg.TCP.InternodeListen = "127.0.0.1:0"
	cfg.Metrics.Enabled = false
	cfg.Audit.Enabled = false
	cfg.Logging.Output = "stderr"
	if err := cfg.Validate(); err != nil {
		t.Fatalf("single-node config rejected: %v", err)
	}
	srv, err := NewService(cfg, discardLogger())
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	t.Cleanup(func() { _ = srv.Stop() })
	if err := srv.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
}
