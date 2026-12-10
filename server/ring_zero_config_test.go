package server

import (
	"context"
	"net"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/cluster/wire"
	"github.com/hoarddb/hoarddb-server/config"
)

// loadZeroConfigCluster loads the configuration a no-argument start with the cluster on reads:
// no node id, no seeds, and only the data directory (and, when listen is set, the ports) named.
func loadZeroConfigCluster(t *testing.T, listen string) *config.Config {
	return loadZeroConfigClusterIn(t, listen, t.TempDir())
}

// loadZeroConfigClusterIn is loadZeroConfigCluster on a given data directory.
func loadZeroConfigClusterIn(t *testing.T, listen, dataDir string) *config.Config {
	t.Helper()
	for _, name := range []string{
		"HOARDDB_NODE_ID", "HOARDDB_SEED_NODES", "HOARDDB_LISTEN", "HOARDDB_TCP_LISTEN", "HOARDDB_TCP_INTERNODE_LISTEN",
		"HOARDDB_METRICS_LISTEN", "HOARDDB_CLUSTER_LISTEN", "HOARDDB_CLUSTER_ADVERTISE", "HOARDDB_TCP_ADVERTISE",
	} {
		t.Setenv(name, "")
	}
	t.Setenv("HOARDDB_CLUSTER_ENABLED", "true")
	t.Setenv("HOARDDB_DATA_DIR", dataDir)
	if listen != "" {
		t.Setenv("HOARDDB_LISTEN", listen)
		t.Setenv("HOARDDB_TCP_LISTEN", "127.0.0.1:0")
	}
	cfg, err := config.Load("")
	if err != nil {
		t.Fatalf("config.Load of a zero-config cluster node: %v", err)
	}
	return cfg
}

// requireLoopback fails when an address names anything but this machine.
func requireLoopback(t *testing.T, what, addr string) {
	t.Helper()
	if !config.ListensOnLoopbackOnly(addr) {
		t.Errorf("%s is %s, which another machine could reach: a zero-config node must bind loopback only", what, addr)
	}
}

// TestZeroConfigClusterStartBindsLoopbackOnly (A1a-1): the start reads its settings through
// config.Load, with the cluster on and no node id, and every socket it opens is loopback.
func TestZeroConfigClusterStartBindsLoopbackOnly(t *testing.T) {
	defaults := loadZeroConfigCluster(t, "")
	requireLoopback(t, "server.listen (the peer listener)", defaults.Server.Listen)
	requireLoopback(t, "tcp.listen (the driver listener)", defaults.TCP.Listen)
	requireLoopback(t, "metrics.listen", defaults.Metrics.Listen)
	if defaults.TCP.InternodeListen != "" {
		requireLoopback(t, "tcp.internode_listen", defaults.TCP.InternodeListen)
	}
	if !defaults.Server.NodeIDDefaulted {
		t.Errorf("the node id was not defaulted: the zero-config start takes the hostname")
	}

	peer := ringClusterPeerPort(t)
	cfg := loadZeroConfigCluster(t, peer.addr)
	// The test is about the addresses a zero-config start binds, so metrics stay
	// on as the default leaves them; port 0 keeps this start off the fixed
	// default port another test on this host may hold.
	cfg.Metrics.Listen = "127.0.0.1:0"
	qs, err := NewService(cfg, discardLogger())
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	qs.peerListener = peer.listener
	if err := qs.BootstrapUsers("root", rootTestPassword, true, "HOARDDB_ROOT_PASSWORD"); err != nil {
		t.Fatalf("BootstrapUsers: %v", err)
	}
	ringClusterStart(t, qs)
	requireLoopback(t, "the driver listener", qs.tcpListener.Addr().String())
	requireLoopback(t, "the internode listener", qs.internodeTCPLn.Addr().String())
	requireLoopback(t, "the peer listener's address", qs.ringNode.Identity().DataAddr)
	members := qs.ringNode.State().Members
	if len(members) != 1 || members[0].ID != cfg.Server.NodeID {
		t.Errorf("committed members %+v, want one: this node, %q", members, cfg.Server.NodeID)
	}
}

// TestPortInUseNamesTheKeyAndTheFix (A1a-6): a taken port is named with its key and the variable
// that moves it, in either order of the two listeners, and a failed start leaves nothing bound.
func TestPortInUseNamesTheKeyAndTheFix(t *testing.T) {
	held := func(t *testing.T) string {
		t.Helper()
		taken, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = taken.Close() })
		return taken.Addr().String()
	}
	cases := []struct {
		name     string
		edit     func(cfg *config.Config, free, taken string)
		wantKey  string
		wantFix  string
		wantFree []string
	}{
		{
			name:    "the peer port is taken and the driver port is free",
			edit:    func(cfg *config.Config, free, taken string) { cfg.Server.Listen, cfg.TCP.Listen = taken, free },
			wantKey: "(server.listen)", wantFix: "HOARDDB_LISTEN=127.0.0.1:<free port>",
		},
		{
			name:    "the driver port is taken and the peer port is free",
			edit:    func(cfg *config.Config, free, taken string) { cfg.Server.Listen, cfg.TCP.Listen = free, taken },
			wantKey: "(tcp.listen)", wantFix: "HOARDDB_TCP_LISTEN=127.0.0.1:<free port>",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			taken := held(t)
			peer := ringClusterPeerPort(t)
			qs := newCapacityService(t, func(cfg *config.Config) {
				cfg.Server.NodeID = "node-a"
				cfg.Cluster.Enabled = true
				tc.edit(cfg, peer.addr, taken)
			}, discardLogger())
			if qs.config.Server.Listen == peer.addr {
				qs.peerListener = peer.listener
			} else {
				// This case spends the free address on the driver port, so nothing is held on it
				// and the probe below must be able to bind it.
				_ = peer.listener.Close()
			}
			err := qs.Start()
			t.Cleanup(func() { _ = qs.Stop() })
			if err == nil {
				t.Fatal("Start succeeded on a port another process holds")
			}
			text := err.Error()
			for _, want := range []string{"the port is in use", "Is another hoardDB running?", tc.wantKey, tc.wantFix} {
				if !strings.Contains(text, want) {
					t.Errorf("error %q does not contain %q", text, want)
				}
			}
			if strings.Contains(text, "bind:") {
				t.Errorf("error %q carries the library's raw bind text", text)
			}
			for _, addr := range []string{peer.addr} {
				probe, probeErr := net.Listen("tcp", addr)
				if probeErr != nil {
					t.Errorf("%s is still bound after the failed start: %v", addr, probeErr)
					continue
				}
				_ = probe.Close()
			}
		})
	}
}

// TestALoneNodeKeepsItsIDWhenTheHostNameChanges: a zero-config node names itself after the host
// name, and its cluster state is keyed by that name. A container without --hostname gets a new
// one on every run, so the second start must keep the first start's id, its members, its
// leadership and its data, and say why.
func TestALoneNodeKeepsItsIDWhenTheHostNameChanges(t *testing.T) {
	dir := t.TempDir()
	peer := ringClusterPeerPort(t)
	first := loadZeroConfigClusterIn(t, peer.addr, dir)
	first.Server.NodeID, first.Server.NodeIDDefaulted = "host-a", true
	// This start is about the recorded node id, not the metrics endpoint; leave
	// it off so it cannot hold or contend for the package's default port.
	first.Metrics.Enabled = false
	qs, err := NewService(first, discardLogger())
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	qs.peerListener = peer.listener
	if err := qs.Start(); err != nil {
		t.Fatalf("first Start: %v", err)
	}
	ctx := context.Background()
	if _, err := qs.ringNode.CreateDatabaseRF(ctx, "app", 1); err != nil {
		t.Fatalf("creating the database: %v", err)
	}
	for range 50 {
		if _, err = qs.ringNode.CreateBucket(ctx, "app", "users", wire.Field{Name: "name", Type: "string"}); err == nil {
			break
		}
	}
	if err != nil {
		t.Fatalf("creating the bucket: %v", err)
	}
	if _, err := qs.ringNode.Insert(ctx, "app", "users", bson.D{{Key: "_id_", Value: "ada"}, {Key: "name", Value: "Ada"}}); err != nil {
		t.Fatalf("writing: %v", err)
	}
	if err := qs.Stop(); err != nil {
		t.Fatalf("Stop: %v", err)
	}

	// The same directory under another host name: Load reads this machine's real one, which is
	// not "host-a".
	second := loadZeroConfigClusterIn(t, peer.addr, dir)
	if second.Server.NodeID != "host-a" || second.Server.NodeIDHostname == "" {
		t.Fatalf("the second start's id is %q (host name %q), want the recorded host-a", second.Server.NodeID, second.Server.NodeIDHostname)
	}
	second.Metrics.Enabled = false
	again, err := NewService(second, discardLogger())
	if err != nil {
		t.Fatalf("second NewService: %v", err)
	}
	ringClusterStart(t, again)
	members := again.ringNode.State().Members
	if len(members) != 1 || members[0].ID != "host-a" || !again.ringNode.IsLeader() {
		t.Fatalf("after the rename members %+v, leader %v, want host-a alone and leading", members, again.ringNode.IsLeader())
	}
	if _, err := again.ringNode.Get(ctx, "app", "users", "ada"); err != nil {
		t.Errorf("the write is gone after the rename: %v", err)
	}
}

// TestADriverListenerIsClosedWhenTheInternodeListenerCannotBind: the driver listener is up by
// the time the internode bind fails, so the start must close it again.
func TestADriverListenerIsClosedWhenTheInternodeListenerCannotBind(t *testing.T) {
	taken, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = taken.Close() })
	peer := ringClusterPeerPort(t)
	driver, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	driverAddr := driver.Addr().String()
	if err := driver.Close(); err != nil {
		t.Fatal(err)
	}
	qs := newCapacityService(t, func(cfg *config.Config) {
		cfg.Server.NodeID = "node-a"
		cfg.Cluster.Enabled = true
		cfg.Server.Listen, cfg.TCP.Listen, cfg.TCP.InternodeListen = peer.addr, driverAddr, taken.Addr().String()
	}, discardLogger())
	qs.peerListener = peer.listener
	startErr := qs.Start()
	t.Cleanup(func() { _ = qs.Stop() })
	if startErr == nil || !strings.Contains(startErr.Error(), "tcp.internode_listen") {
		t.Fatalf("Start = %v, want a refusal naming tcp.internode_listen", startErr)
	}
	probe, err := net.Listen("tcp", driverAddr)
	if err != nil {
		t.Fatalf("the driver listener %s is still bound after the failed start: %v", driverAddr, err)
	}
	_ = probe.Close()
}
