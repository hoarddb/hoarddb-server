package server

import (
	"crypto/tls"
	"os"
	"testing"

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

// TestSingleNodeUnaffected: no seeds means no pinning and no new failure mode, and a node that
// declares no peers still starts as a cluster of one (cluster-always-on spec 7.3, step A3).
func TestSingleNodeUnaffected(t *testing.T) {
	if _, err := startOneNodeClusterForTest(t); err != nil {
		t.Fatalf("a one-member cluster with no seeds: %v", err)
	}
}
