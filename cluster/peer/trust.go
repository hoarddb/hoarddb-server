package peer

import (
	"crypto/ed25519"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"sync"

	"github.com/hoarddb/hoarddb-server/transport"
)

// Trust is how a node proves itself to its peers and decides whom to believe at the TLS layer:
// the node's own certificate, the keys the cluster committed for its members (BindCommitted), and
// the ed25519 fingerprints it was started with, which are all a node knows before it has applied
// any cluster state. A connection is accepted only when the other side presents a certificate
// whose key is one of those, in either direction (mutual TLS), because the HDPX handshake carries
// no secret and an internode port open to a network must not take a stranger's frames. Which
// member a key belongs to is decided after the handshake, by the node's admission
// (cluster.Raft.AdmitPeer). The one dial that verifies no key is ClientConfigAny, for a node the
// cluster does not know yet.
type Trust struct {
	server *tls.Config
	pins   *transport.FingerprintSet
	mu     sync.RWMutex
	set    map[string]struct{}
	// idPin is the id=key map a dial to a named member is held to; nil leaves a dial
	// to any known key (BindIDs, BindCommitted).
	idPin func(id string) (string, bool)
	// committed reports a key the cluster's state knows: a member's, or a joiner's in flight.
	// Nil until the node's cluster state is open.
	committed func(keyID string) bool
	// receptive reports whether the node takes any key at the TLS layer, to hear a pushed ledger
	// on the identity channel (cluster.Raft.Receptive). Nil until the cluster state is open.
	receptive func() bool
}

// BindIDs makes a dial to a named member (ClientConfigFor) accept only that member's
// key, so a known key of another member presented at its address is refused.
func (t *Trust) BindIDs(pinOf func(id string) (string, bool)) {
	t.mu.Lock()
	t.idPin = pinOf
	t.mu.Unlock()
}

// BindCommitted makes the cluster's state the source of whose key is whose: keyOf is the key a
// member id must present (cluster.Raft.KeyOf) and known reports whether a key is any member's
// (cluster.Raft.KnownKey). From then on a key the state commits is accepted without a restart,
// and a dial to a named member is held to the committed key. receptive reports whether the node
// accepts any key inbound for now (cluster.Raft.Receptive): a node the cluster has not reached
// since it opened, which must hear the leader that joins it or cannot reach it. What such a
// connection may do is the node's admission's business: only the identity channel, and only
// with a ledger that names the key.
func (t *Trust) BindCommitted(keyOf func(id string) (string, bool), known func(keyID string) bool, receptive func() bool) {
	t.mu.Lock()
	t.idPin, t.committed, t.receptive = keyOf, known, receptive
	t.mu.Unlock()
}

// knows reports whether fp may complete a TLS handshake with this node: a key it was started
// with, or one the cluster's state knows.
func (t *Trust) knows(fp string) bool {
	t.mu.RLock()
	_, pinned := t.set[fp]
	committed, receptive := t.committed, t.receptive
	t.mu.RUnlock()
	return pinned || committed != nil && committed(fp) || receptive != nil && receptive()
}

// peerKey reads the ed25519 key of the certificate a TLS peer presented.
func peerKey(rawCerts [][]byte) (ed25519.PublicKey, error) {
	if len(rawCerts) == 0 {
		return nil, errors.New("the peer presented no certificate; every internode connection must present its certificate")
	}
	leaf, err := x509.ParseCertificate(rawCerts[0])
	if err != nil {
		return nil, fmt.Errorf("parsing the peer certificate: %w", err)
	}
	pub, ok := leaf.PublicKey.(ed25519.PublicKey)
	if !ok {
		return nil, fmt.Errorf("the peer key is %T, not ed25519", leaf.PublicKey)
	}
	return pub, nil
}

// AddPin makes fingerprint fp acceptable at the TLS layer from now on. It widens only the
// inbound set (what Listener accepts): a dial still checks the pins NewTrust was given, or the
// member's pin under BindIDs. A pin proves a key,
// not an identity: whose key it is, is the node's business (see the node's peer admission).
func (t *Trust) AddPin(fp string) error {
	parsed, err := transport.ParseFingerprint(fp)
	if err != nil {
		return fmt.Errorf("pinning %q: %w", fp, err)
	}
	t.mu.Lock()
	t.set[parsed] = struct{}{}
	t.mu.Unlock()
	return nil
}

// NewTrust builds the trust of a node whose own certificate is in server (the config
// transport.MakeServerTLSConfig returns) and which pins the given fingerprints, in the
// forms seed_fingerprints accepts: a bare SHA256:<hex>, or addr=SHA256:<hex>.
func NewTrust(server *tls.Config, pins []string) (*Trust, error) {
	if server == nil || len(server.Certificates) == 0 {
		return nil, errors.New("pinned TLS needs the node's own certificate: load or create the node's key with transport.MakeServerTLSConfig first")
	}
	set, err := transport.NewFingerprintSet(pins, nil)
	if err != nil {
		return nil, fmt.Errorf("reading the pinned fingerprints: %w", err)
	}
	bare := make(map[string]struct{}, len(pins))
	for _, pin := range pins {
		_, value, _ := cutMapped(pin)
		fp, err := transport.ParseFingerprint(value)
		if err != nil {
			return nil, fmt.Errorf("reading the pinned fingerprints: %w", err)
		}
		bare[fp] = struct{}{}
	}
	return &Trust{server: server, pins: set, set: bare}, nil
}

func cutMapped(entry string) (host, value string, ok bool) {
	for i := range len(entry) {
		if entry[i] == '=' {
			return entry[:i], entry[i+1:], true
		}
	}
	return "", entry, false
}

// Listener wraps ln so every connection runs TLS 1.3 and must present a pinned client
// certificate.
func (t *Trust) Listener(ln net.Listener) net.Listener {
	conf := t.server.Clone()
	conf.ClientAuth = tls.RequireAnyClientCert
	conf.VerifyPeerCertificate = t.verifyClient
	// VerifyPeerCertificate is not called on a resumed session, so a key accepted once while
	// the node was receptive could resume after it stopped accepting unknown keys. Peer
	// connections are long-lived, so session resumption buys nothing here.
	conf.SessionTicketsDisabled = true
	// Counting only: a failed handshake raises the internode series; nothing is verified or
	// returned differently.
	return transport.CountInternodeHandshakes(tls.NewListener(ln, conf))
}

func (t *Trust) verifyClient(rawCerts [][]byte, _ [][]*x509.Certificate) error {
	pub, err := peerKey(rawCerts)
	if err != nil {
		return err
	}
	if fp := transport.Fingerprint(pub); !t.knows(fp) {
		return fmt.Errorf("the peer presented %s, which is not the key of a member of this node's cluster nor a key this node was started with", fp)
	}
	return nil
}

// clientConfig is the TLS config of every dial: this node's certificate, and verify in place of
// Go's chain check, which cannot verify a self-signed ed25519 certificate.
func (t *Trust) clientConfig(verify func(rawCerts [][]byte, _ [][]*x509.Certificate) error) *tls.Config {
	return &tls.Config{
		MinVersion: tls.VersionTLS13, NextProtos: []string{transport.ALPNFor(transport.ProtocolMajor)},
		Certificates:          t.server.Certificates,
		InsecureSkipVerify:    true, //nolint:gosec // VerifyPeerCertificate replaces the chain check and is always installed
		VerifyPeerCertificate: verify,
	}
}

// ClientConfig is the TLS config for a dial to addr that names no member: it presents this
// node's certificate and accepts a server whose key the cluster's state knows, or one this node
// was started with for that address.
func (t *Trust) ClientConfig(addr string) (*tls.Config, error) {
	pinned := t.pins.Verify(addr)
	return t.clientConfig(func(rawCerts [][]byte, chains [][]*x509.Certificate) error {
		pub, err := peerKey(rawCerts)
		if err != nil {
			return err
		}
		t.mu.RLock()
		committed := t.committed
		t.mu.RUnlock()
		if committed != nil && committed(transport.Fingerprint(pub)) {
			return nil
		}
		return pinned(rawCerts, chains)
	}), nil
}

// ClientConfigAny is the TLS config for a dial to a node the cluster does not know yet: the node
// an operator names in a join, or the machine that answers for a member being replaced. It
// accepts any ed25519 key and so verifies nobody; the caller reads the key the node presented
// (transport.ConnPublicKey) and decides what to do with it. The handshake still proves the node
// holds that key.
func (t *Trust) ClientConfigAny() *tls.Config {
	return t.clientConfig(func(rawCerts [][]byte, _ [][]*x509.Certificate) error {
		_, err := peerKey(rawCerts)
		return err
	})
}

// ClientConfigFor is the TLS config for a dial to member id at addr. With BindIDs set and id
// known, the server must present exactly id's pinned fingerprint: a pinned key of another
// member at id's address is refused. An empty id (a dial that does not know who answers) is
// refused once ids are bound: it would accept any pinned key, which is the one hole the pinned
// model leaves. Without BindIDs it is held to the pinned set, as ClientConfig is.
func (t *Trust) ClientConfigFor(id, addr string) (*tls.Config, error) {
	t.mu.RLock()
	idPin := t.idPin
	t.mu.RUnlock()
	if idPin == nil {
		return t.ClientConfig(addr)
	}
	if id == "" {
		return nil, fmt.Errorf("refused to build a TLS config for %s with no node id: a dial that names no peer would accept any known key. A join registers the address first", addr)
	}
	want, ok := idPin(id)
	if !ok {
		return nil, fmt.Errorf("no key is known for member %q, so a dial to %s cannot be verified: the cluster has committed none for it, and this node was started with none", id, addr)
	}
	want, err := transport.ParseFingerprint(want)
	if err != nil {
		return nil, fmt.Errorf("the pinned fingerprint of member %q: %w", id, err)
	}
	conf, err := t.ClientConfig(addr)
	if err != nil {
		return nil, err
	}
	conf.VerifyPeerCertificate = func(rawCerts [][]byte, _ [][]*x509.Certificate) error {
		if len(rawCerts) == 0 {
			return fmt.Errorf("no server certificate presented for member %q at %s", id, addr)
		}
		leaf, err := x509.ParseCertificate(rawCerts[0])
		if err != nil {
			return fmt.Errorf("parsing the certificate of member %q at %s: %w", id, addr, err)
		}
		pub, ok := leaf.PublicKey.(ed25519.PublicKey)
		if !ok {
			return fmt.Errorf("the key at %s is %T, not ed25519", addr, leaf.PublicKey)
		}
		if got := transport.Fingerprint(pub); got != want {
			return fmt.Errorf("%s presented %s, but member %q is pinned to %s: another member's key at this address is refused", addr, got, id, want)
		}
		return nil
	}
	return conf, nil
}
