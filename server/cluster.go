package server

import (
	"crypto/ed25519"
	"crypto/x509"
	"encoding/pem"
	"fmt"

	"github.com/hoarddb/hoarddb-server/transport"
)

// FingerprintFromCert computes the canonical fingerprint of a PEM-encoded
// TLS certificate. It returns the same format as transport.Fingerprint, so a
// value recorded from a certificate and a value learned from a live
// handshake compare equal. The certificate key must be ed25519:
// hoardDB uses only self-signed ed25519 certificates, and a comparison that
// silently accepted another key type would be a trust hole.
func FingerprintFromCert(pemCert []byte) (string, error) {
	block, _ := pem.Decode(pemCert)
	if block == nil {
		return "", fmt.Errorf("decode PEM block")
	}
	cert, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		return "", fmt.Errorf("parse certificate: %w", err)
	}
	pub, ok := cert.PublicKey.(ed25519.PublicKey)
	if !ok {
		return "", fmt.Errorf("certificate key is not ed25519 (type: %T)", cert.PublicKey)
	}
	return transport.Fingerprint(pub), nil
}

// KnownNodes returns a snapshot of all known cluster nodes. The records are
// value copies taken under the lock, so a caller may read or encode them after
// releasing it while gossip still rewrites the table in place.
func (s *Server) KnownNodes() map[string]NodeInfo {
	s.knownNodesMu.RLock()
	defer s.knownNodesMu.RUnlock()
	snapshot := make(map[string]NodeInfo, len(s.knownNodes))
	for k, v := range s.knownNodes {
		snapshot[k] = *v
	}
	return snapshot
}
