package server

import (
	"bytes"
	"log/slog"
	"net"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/config"
)

// TestRingNodeWarnsWhenItPublishesNoClientAddress: [GUARD BUG-1126: a ring node that commits no
// client address says so once at start and names HOARDDB_TCP_ADVERTISE; one with an advertise
// address says nothing].
func TestRingNodeWarnsWhenItPublishesNoClientAddress(t *testing.T) {
	for _, c := range []struct {
		name, advertise string
		wantWarnings    int
	}{
		{"wildcard listen, no advertise", "", 1},
		{"advertise set", "192.0.2.5:7433", 0},
	} {
		t.Run(c.name, func(t *testing.T) {
			cfg := config.DefaultConfig()
			cfg.TCP.Listen = "0.0.0.0:7433"
			cfg.TCP.Advertise = c.advertise
			cfg.Cluster.Advertise = "192.0.2.5:5433"
			var logged bytes.Buffer
			logger := slog.New(slog.NewTextHandler(&logged, nil))
			warnIfNoClientAddr(logger, cfg, ringNodeConfig(cfg).ClientAddr)
			got := strings.Count(logged.String(), "publishes no client address")
			if got != c.wantWarnings {
				t.Fatalf("warnings = %d, want %d; log:\n%s", got, c.wantWarnings, logged.String())
			}
			if c.wantWarnings == 1 && (!strings.Contains(logged.String(), "HOARDDB_TCP_ADVERTISE=") || !strings.Contains(logged.String(), "0.0.0.0:7433")) {
				t.Fatalf("the warning must name tcp.listen and HOARDDB_TCP_ADVERTISE=<host:port>; log:\n%s", logged.String())
			}
		})
	}
}

// TestRingNodeStartsAndPublishesOnALocalhostLoopbackMix: [GUARD BUG-1126 rejection: a node whose
// cluster listener is named localhost and whose tcp.listen is 127.0.0.1 (and the mirror, and the
// warning's own remedy, a 127.0.0.1 tcp.advertise beside a localhost cluster address) starts and
// commits its loopback client address: localhost and a loopback IP are one host].
func TestRingNodeStartsAndPublishesOnALocalhostLoopbackMix(t *testing.T) {
	for _, c := range []struct{ name, clusterHost, tcpListenHost, tcpAdvertiseHost string }{
		{"localhost cluster, 127.0.0.1 tcp.listen", "localhost", "127.0.0.1", ""},
		{"127.0.0.1 cluster, localhost tcp.listen", "127.0.0.1", "localhost", ""},
		{"localhost cluster, 127.0.0.1 tcp.advertise", "localhost", "127.0.0.1", "127.0.0.1"},
	} {
		t.Run(c.name, func(t *testing.T) {
			peer := ringClusterPeerPort(t)
			_, peerPort, err := net.SplitHostPort(peer.addr)
			if err != nil {
				t.Fatal(err)
			}
			clientPort := freeLoopbackPort(t)
			want := net.JoinHostPort(c.tcpListenHost, clientPort)
			qs := ringClusterService(t, peer, nil, func(cfg *config.Config) {
				cfg.Server.Listen = net.JoinHostPort(c.clusterHost, peerPort)
				cfg.TCP.Listen = want
				if c.tcpAdvertiseHost != "" {
					cfg.TCP.Advertise = net.JoinHostPort(c.tcpAdvertiseHost, clientPort)
				}
			})
			if c.tcpAdvertiseHost != "" {
				want = net.JoinHostPort(c.tcpAdvertiseHost, clientPort)
			}
			ringClusterStart(t, qs)
			if got := qs.ringNode.State().Members[0].ClientAddr; got != want {
				t.Fatalf("committed client address %q, want %q", got, want)
			}
		})
	}
}

// freeLoopbackPort returns a loopback port that was free a moment ago.
func freeLoopbackPort(t *testing.T) string {
	t.Helper()
	probe, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	_, port, err := net.SplitHostPort(probe.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	if err := probe.Close(); err != nil {
		t.Fatal(err)
	}
	return port
}

// TestRingNodeWarningRemedyStarts: [GUARD BUG-1126: for each kind of node that warns it publishes no
// client address, the warning's remedy (tcp.advertise on this node's host) starts the node and
// commits that address].
func TestRingNodeWarningRemedyStarts(t *testing.T) {
	for _, c := range []struct {
		name, tcpListen, clusterAdvertise, advertiseHost string
		wildcardPeer                                     bool
	}{
		{"wildcard tcp.listen on a loopback ring", "0.0.0.0:0", "", "127.0.0.1", false},
		{"wildcard tcp.listen, localhost remedy", "0.0.0.0:0", "", "localhost", false},
		{"wildcard cluster listener", "127.0.0.1:0", "", "127.0.0.1", true},
		{"loopback tcp.listen on a routable ring", "127.0.0.1:0", "node-a.example.test:4433", "node-a.example.test", true},
	} {
		t.Run(c.name, func(t *testing.T) {
			peer := ringClusterPeerPort
			if c.wildcardPeer {
				peer = ringClusterWildcardPeerPort
			}
			before := config.DefaultConfig()
			before.TCP.Listen, before.Cluster.Advertise = c.tcpListen, c.clusterAdvertise
			if c.wildcardPeer && c.clusterAdvertise == "" {
				before.Cluster.Listen = "0.0.0.0:5433"
			}
			if got := ringNodeConfig(before).ClientAddr; got != "" {
				t.Fatalf("without tcp.advertise the node publishes %q; this case does not warn", got)
			}
			want := net.JoinHostPort(c.advertiseHost, freeLoopbackPort(t))
			qs := ringClusterService(t, peer(t), nil, func(cfg *config.Config) {
				cfg.TCP.Listen = c.tcpListen
				cfg.Cluster.Advertise = c.clusterAdvertise
				cfg.TCP.Advertise = want
			})
			ringClusterStart(t, qs)
			if got := qs.ringNode.State().Members[0].ClientAddr; got != want {
				t.Fatalf("committed client address %q, want the remedy's %q", got, want)
			}
		})
	}
}
