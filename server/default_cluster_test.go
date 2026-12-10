package server

import (
	"context"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-go/ring"

	"github.com/hoarddb/hoarddb-server/config"
)

// defaultStartConfig is the configuration a no-argument start runs, as the code defaults give it
// (cluster-always-on spec 7.4, step A2a): nothing here sets Cluster.Enabled, because the default
// is the thing under test. Only the data directory, the node id and the addresses are the test's
// own, so two tests on one host do not share ports.
func defaultStartConfig(t *testing.T, peerListen, driverListen string) *config.Config {
	t.Helper()
	cfg := config.DefaultConfig()
	cfg.Storage.DataDir = t.TempDir()
	cfg.Server.NodeID = "node-a"
	cfg.Server.Listen = peerListen
	cfg.TCP.Listen = driverListen
	cfg.Metrics.Enabled, cfg.Audit.Enabled = false, false
	return cfg
}

// TestDefaultStartIsAOneMemberClusterWithNoUsersFile (A2a-1): the default configuration starts a
// cluster of one node: one committed member, membership commands wired, root logs in, and the
// old single-node files are never created.
func TestDefaultStartIsAOneMemberClusterWithNoUsersFile(t *testing.T) {
	ports := reserveNodePorts(t)
	cfg := defaultStartConfig(t, ports.ringAddr, ports.driverAddr)
	qs, err := NewService(cfg, discardLogger())
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	t.Cleanup(func() { _ = qs.Stop() })
	qs.driverListener, qs.internodeListener = ports.driver, ports.internode
	if err := qs.BootstrapUsers("root", rootTestPassword, true, "HOARDDB_ROOT_PASSWORD"); err != nil {
		t.Fatalf("BootstrapUsers: %v", err)
	}
	if err := qs.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if members := qs.ringNode.State().Members; len(members) != 1 || members[0].ID != "node-a" {
		t.Errorf("committed members %+v, want one: node-a", members)
	}
	if qs.core.ringMembershipFacts.Load() == nil {
		t.Error("membership is not wired: 'join' would be refused on a default start")
	}
	deadline := time.Now().Add(30 * time.Second)
	for {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		client, dialErr := ring.Dial(ctx, ring.Options{Addr: ports.driverAddr, User: "root", Password: rootTestPassword, Insecure: true})
		cancel()
		if dialErr == nil {
			_ = client.Close()
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("root could not log in on a default start: %v", dialErr)
		}
		time.Sleep(50 * time.Millisecond)
	}
	for _, name := range []string{"users.json", "auth.token.key"} {
		if _, statErr := os.Stat(filepath.Join(cfg.Storage.DataDir, name)); !os.IsNotExist(statErr) {
			t.Errorf("a default start wrote %s (stat: %v): users live in the cluster now", name, statErr)
		}
	}
}

// TestAContainerStyleWildcardStartComesUp (A2a-5): wildcard listeners, no advertise and no seeds,
// on the default configuration: the node starts and commits a loopback address on the peer
// listener's own port (a cluster-off node commits an ephemeral one).
func TestAContainerStyleWildcardStartComesUp(t *testing.T) {
	wildcard := ringClusterWildcardPeerPort(t)
	_, port, err := net.SplitHostPort(wildcard.addr)
	if err != nil {
		t.Fatal(err)
	}
	ports := reserveNodePorts(t)
	cfg := defaultStartConfig(t, wildcard.addr, ports.driverAddr)
	qs, err := NewService(cfg, discardLogger())
	if err != nil {
		t.Fatalf("NewService with wildcard listeners: %v", err)
	}
	t.Cleanup(func() { _ = qs.Stop() })
	qs.driverListener = ports.driver
	qs.peerListener = wildcard.listener
	if err := qs.Start(); err != nil {
		t.Fatalf("Start with wildcard listeners: %v", err)
	}
	members := qs.ringNode.State().Members
	if len(members) != 1 {
		t.Fatalf("committed members %+v, want one", members)
	}
	if want := net.JoinHostPort("127.0.0.1", port); members[0].DataAddr != want {
		t.Errorf("committed data address %q, want the loopback seat %q on the peer listener's port", members[0].DataAddr, want)
	}
}
