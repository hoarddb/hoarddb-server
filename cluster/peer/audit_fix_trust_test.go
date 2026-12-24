package peer

import (
	"crypto/tls"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/transport"
)

// TestAuditFix02PeerListenerRefusesResumedUnknownKey: once the node stops accepting unknown
// keys at the TLS layer, a key that completed one handshake while it did accept them must not
// get back in by resuming a TLS session.
func TestAuditFix02PeerListenerRefusesResumedUnknownKey(t *testing.T) {
	serverCfg, _, err := transport.MakeServerTLSConfig(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	trust, err := NewTrust(serverCfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	var receptive atomic.Bool
	receptive.Store(true)
	trust.BindCommitted(func(string) (string, bool) { return "", false }, func(string) bool { return false }, receptive.Load)

	raw, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ln := trust.Listener(raw)
	defer func() {
		if err := ln.Close(); err != nil {
			t.Logf("close listener: %v", err)
		}
	}()
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer func() {
					if err := c.Close(); err != nil {
						t.Logf("close conn: %v", err)
					}
				}()
				tc := c.(*tls.Conn)
				if err := tc.Handshake(); err != nil {
					return
				}
				_, _ = c.Write([]byte("x"))
				time.Sleep(200 * time.Millisecond)
			}(conn)
		}
	}()

	strangerCfg, _, err := transport.MakeServerTLSConfig(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	cache := tls.NewLRUClientSessionCache(4)
	dial := func(withCache bool) (*tls.Conn, bool, error) {
		cfg := &tls.Config{MinVersion: tls.VersionTLS13, Certificates: strangerCfg.Certificates, InsecureSkipVerify: true, NextProtos: []string{transport.ALPNFor(transport.ProtocolMajor)}}
		if withCache {
			cfg.ClientSessionCache = cache
		}
		c, err := tls.DialWithDialer(&net.Dialer{Timeout: 2 * time.Second}, "tcp", raw.Addr().String(), cfg)
		if err != nil {
			return nil, false, err
		}
		_ = c.SetReadDeadline(time.Now().Add(2 * time.Second))
		one := make([]byte, 1)
		if _, err := c.Read(one); err != nil {
			_ = c.Close()
			return nil, false, err
		}
		return c, c.ConnectionState().DidResume, nil
	}

	first, resumed, err := dial(true)
	if err != nil {
		t.Fatalf("stranger while receptive: %v", err)
	}
	_ = first.Close()
	t.Logf("stranger while receptive: resumed=%v", resumed)
	receptive.Store(false)
	if c, _, err := dial(false); err == nil {
		_ = c.Close()
		t.Fatal("a fresh handshake with an unknown key succeeded after the receptive window")
	}
	c, resumed, err := dial(true)
	if err == nil {
		_ = c.Close()
		if resumed {
			t.Fatal("a TLS session resumed with an unknown key after the receptive window closed")
		}
		t.Fatal("a connection with an unknown key succeeded after the receptive window closed without resuming")
	}
	t.Logf("stranger after the window with a cached session: err=%v resumed=%v", err, resumed)
}
