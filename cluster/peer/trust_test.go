package peer

import (
	"crypto/tls"
	"net"
	"path/filepath"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/transport"
)

// trustServer serves TLS on loopback with the key made in a fresh directory and returns its
// address and fingerprint. Its listener refuses nothing: the test is of the dialer.
func trustServer(t *testing.T) (addr, fingerprint string, serverCfg *tls.Config) {
	t.Helper()
	cfg, fp, err := transport.MakeServerTLSConfig(filepath.Join(t.TempDir(), "keys"))
	if err != nil {
		t.Fatal(err)
	}
	cfg = cfg.Clone()
	cfg.ClientAuth = tls.NoClientCert
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	tlsLn := tls.NewListener(ln, cfg)
	t.Cleanup(func() { _ = tlsLn.Close() })
	go func() {
		for {
			conn, err := tlsLn.Accept()
			if err != nil {
				return
			}
			go func() {
				_ = conn.SetDeadline(time.Now().Add(time.Second))
				_, _ = conn.Read(make([]byte, 1))
				_ = conn.Close()
			}()
		}
	}()
	return ln.Addr().String(), fp, cfg
}

func trustDial(t *testing.T, conf *tls.Config, addr string) error {
	t.Helper()
	raw, err := net.DialTimeout("tcp", addr, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = raw.Close() }()
	return tls.Client(raw, conf).Handshake()
}

// TestClientConfigForHoldsADialToTheMembersOwnKey: [GUARD a dial to member B accepts B's pinned
// key and refuses another member's pinned key presented at B's address; without BindIDs, or with
// no id, any pinned key is accepted as before].
func TestClientConfigForHoldsADialToTheMembersOwnKey(t *testing.T) {
	addrB, fpB, _ := trustServer(t)
	addrC, fpC, _ := trustServer(t)
	own, _, err := transport.MakeServerTLSConfig(filepath.Join(t.TempDir(), "keys"))
	if err != nil {
		t.Fatal(err)
	}
	trust, err := NewTrust(own, []string{fpB, fpC})
	if err != nil {
		t.Fatal(err)
	}
	pins := map[string]string{"B": fpB, "C": fpC}
	trust.BindIDs(func(id string) (string, bool) { fp, ok := pins[id]; return fp, ok })

	conf, err := trust.ClientConfigFor("B", addrB)
	if err != nil {
		t.Fatal(err)
	}
	if err := trustDial(t, conf, addrB); err != nil {
		t.Fatalf("a dial to B at B's address was refused: %v", err)
	}
	// C's pinned key answers at "B's" address: the redirect the pin map exists to stop.
	conf, err = trust.ClientConfigFor("B", addrC)
	if err != nil {
		t.Fatal(err)
	}
	if err := trustDial(t, conf, addrC); err == nil {
		t.Fatal("a dial to B accepted C's pinned key")
	}
	if _, err := trust.ClientConfigFor("D", addrB); err == nil {
		t.Fatal("a dial to a member with no pin was given a config")
	}
	// An unnamed dial is refused once ids are bound. [BREAK: fall through to
	// t.ClientConfig(addr) for an empty id].
	if _, err := trust.ClientConfigFor("", addrC); err == nil {
		t.Fatal("a dial with no id was given a config that accepts any pinned key")
	}
	unbound, err := NewTrust(own, []string{fpB, fpC})
	if err != nil {
		t.Fatal(err)
	}
	conf, err = unbound.ClientConfigFor("", addrC)
	if err != nil {
		t.Fatal(err)
	}
	if err := trustDial(t, conf, addrC); err != nil {
		t.Fatalf("without BindIDs a dial with no id, held to the pinned set, refused a pinned key: %v", err)
	}
}

// TestACommittedKeyIsBelievedWithoutBeingPinned: [GUARD admission spec S2a at the TLS layer. A
// trust that was started with no peer key refuses a dial to B; once the cluster's state is bound
// and names B's key, the same trust dials B, holds a dial to B to B's committed key and no other
// member's, and accepts B inbound. A key the state does not name is still refused. Only
// ClientConfigAny, the dial to a node the cluster does not know yet, takes any key].
func TestACommittedKeyIsBelievedWithoutBeingPinned(t *testing.T) {
	addrB, fpB, _ := trustServer(t)
	addrC, fpC, _ := trustServer(t)
	addrStranger, fpStranger, _ := trustServer(t)
	own, fpOwn, err := transport.MakeServerTLSConfig(filepath.Join(t.TempDir(), "keys"))
	if err != nil {
		t.Fatal(err)
	}
	trust, err := NewTrust(own, []string{fpOwn})
	if err != nil {
		t.Fatal(err)
	}
	conf, err := trust.ClientConfig(addrB)
	if err != nil {
		t.Fatal(err)
	}
	if err := trustDial(t, conf, addrB); err == nil {
		t.Fatal("a trust started with no peer key dialled B before any state named its key")
	}

	committed := map[string]string{"B": fpB, "C": fpC}
	trust.BindCommitted(
		func(id string) (string, bool) { fp, ok := committed[id]; return fp, ok },
		func(keyID string) bool { return keyID == fpB || keyID == fpC },
		func() bool { return false },
	)
	for name, dial := range map[string]struct {
		id, addr string
		ok       bool
	}{
		"B at B's address":             {"B", addrB, true},
		"C at C's address":             {"C", addrC, true},
		"B at C's address":             {"B", addrC, false},
		"a member no row names":        {"D", addrB, false},
		"B at a stranger's address":    {"B", addrStranger, false},
		"no member id, at B's address": {"", addrB, false},
	} {
		conf, err := trust.ClientConfigFor(dial.id, dial.addr)
		if err == nil {
			err = trustDial(t, conf, dial.addr)
		}
		if (err == nil) != dial.ok {
			t.Errorf("dial to %s: %v, want success %v", name, err, dial.ok)
		}
	}
	// A dial that names no member is held to the keys the state knows.
	for addr, ok := range map[string]bool{addrB: true, addrStranger: false} {
		conf, err := trust.ClientConfig(addr)
		if err != nil {
			t.Fatal(err)
		}
		if err := trustDial(t, conf, addr); (err == nil) != ok {
			t.Errorf("a dial with no member id to %s: %v, want success %v", addr, err, ok)
		}
	}
	if !trust.knows(fpB) || !trust.knows(fpOwn) || trust.knows(fpStranger) {
		t.Errorf("inbound: B known %v, own key known %v, the stranger known %v; want true, true, false", trust.knows(fpB), trust.knows(fpOwn), trust.knows(fpStranger))
	}
	// The one dial that verifies nobody, and still demands an ed25519 certificate.
	if err := trustDial(t, trust.ClientConfigAny(), addrStranger); err != nil {
		t.Errorf("ClientConfigAny refused a node the cluster does not know: %v", err)
	}
	// When the row goes, so does the key: nothing was cached.
	delete(committed, "B")
	if conf, err := trust.ClientConfigFor("B", addrB); err == nil && trustDial(t, conf, addrB) == nil {
		t.Error("a dial to B succeeded after the state stopped naming its key")
	}
}
