package server

import (
	"context"
	"crypto/tls"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/config"
	"github.com/hoarddb/hoarddb-server/transport"
)

const ringPlanSelf = "127.0.0.1:4433"

// ringPlanFixture is the node's own identity for planRingPeers and a config of node-a in
// cluster mode, listening on ringPlanSelf, with edit applied.
func ringPlanFixture(t *testing.T, edit func(*config.Config)) (*config.Config, *tls.Config, string) {
	t.Helper()
	identity, fingerprint, err := transport.MakeServerTLSConfig(filepath.Join(t.TempDir(), "keys"))
	if err != nil {
		t.Fatal(err)
	}
	cfg := config.DefaultConfig()
	cfg.Server.NodeID = "node-a"
	cfg.Server.Listen = ringPlanSelf
	cfg.Cluster.Enabled = true
	if edit != nil {
		edit(cfg)
	}
	return cfg, identity, fingerprint
}

// TestRingClusterBootstrapsOnlyWithNoOtherSeed: [GUARD a node bootstraps when its seed list is
// empty or names only itself, and joins when it names any other node; the documented "list the
// nodes that already exist" rule].
func TestRingClusterBootstrapsOnlyWithNoOtherSeed(t *testing.T) {
	for _, tc := range []struct {
		name  string
		seeds []string
		join  bool
	}{
		{"no seeds", nil, false},
		{"only itself", []string{"node-a@" + ringPlanSelf}, false},
		{"itself and another", []string{"node-a@" + ringPlanSelf, "node-b@127.0.0.1:4443"}, true},
		{"only another", []string{"node-b@127.0.0.1:4443"}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg, identity, fingerprint := ringPlanFixture(t, func(cfg *config.Config) {
				cfg.HashRing.SeedNodes = tc.seeds
			})
			plan, err := planRingPeers(cfg, fingerprint, identity)
			if err != nil {
				t.Fatal(err)
			}
			if plan.join != tc.join {
				t.Fatalf("seeds %v: join = %v, want %v", tc.seeds, plan.join, tc.join)
			}
		})
	}
}

// TestRingClusterBootstrapAndJoinLeaveDifferentState: [GUARD the decision reaches the node: a
// bootstrapping node commits a cluster of one, a joining node commits nothing and waits].
func TestRingClusterBootstrapAndJoinLeaveDifferentState(t *testing.T) {
	bootstrapped := ringClusterService(t, ringClusterPeerPort(t), nil, nil)
	ringClusterStart(t, bootstrapped)
	if members := bootstrapped.ringNode.State().Members; len(members) != 1 {
		t.Fatalf("a node with no seeds committed members %+v, want itself", members)
	}
	if notice, _, _ := ringStartNotice(false, bootstrapped.ringNode.MintedAtOpen(), len(bootstrapped.ringNode.State().Members), len(bootstrapped.config.HashRing.SeedNodes), "node-a", ringPlanSelf); notice == "" {
		t.Fatalf("a freshly minted cluster (state_seq %d) gets no notice", bootstrapped.ringNode.State().StateSeq)
	}
	joining := ringClusterService(t, ringClusterPeerPort(t), nil, func(cfg *config.Config) {
		cfg.HashRing.SeedNodes = []string{"node-b@127.0.0.1:1"}
	})
	ringClusterStart(t, joining)
	if members := joining.ringNode.State().Members; len(members) != 0 {
		t.Fatalf("a joining node committed members %+v before anyone added it", members)
	}
}

// TestRingClusterRefusesASelfSeedAtAnotherAddress: [GUARD a seed that names this node's id at an
// address other than cluster.advertise is refused naming both, not treated as another node].
func TestRingClusterRefusesASelfSeedAtAnotherAddress(t *testing.T) {
	cfg, identity, fingerprint := ringPlanFixture(t, func(cfg *config.Config) {
		cfg.HashRing.SeedNodes = []string{"node-a@localhost:4433"}
	})
	_, err := planRingPeers(cfg, fingerprint, identity)
	if err == nil {
		t.Fatal("a seed naming this node at localhost:4433 while it advertises " + ringPlanSelf + " was accepted")
	}
	for _, want := range []string{"localhost:4433", ringPlanSelf, "node-a"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("refusal %q does not name %q", err, want)
		}
	}
}

// TestRingClusterRefusesAWitnessThatWouldBootstrap: [GUARD a witness with no other seed is refused
// naming hash_ring.seed_nodes].
func TestRingClusterRefusesAWitnessThatWouldBootstrap(t *testing.T) {
	for _, seeds := range [][]string{nil, {"node-a@" + ringPlanSelf}} {
		cfg, identity, fingerprint := ringPlanFixture(t, func(cfg *config.Config) {
			cfg.Cluster.Witness = true
			cfg.HashRing.SeedNodes = seeds
		})
		_, err := planRingPeers(cfg, fingerprint, identity)
		if err == nil || !strings.Contains(err.Error(), "hash_ring.seed_nodes") {
			t.Fatalf("witness with seeds %v: error %v, want one naming hash_ring.seed_nodes", seeds, err)
		}
	}
}

// TestRingClusterModeRunsNoLegacyRing: [GUARD with cluster.enabled the seed list drives the
// entry-ring cluster only: the earlier hash ring, its log and its gossip are not built]. It reads
// what an operator can see of that ring: its files in the data directory, the node listing, the
// write-ahead-log block of the health answer and, once the node runs, its log lines.
func TestRingClusterModeRunsNoLegacyRing(t *testing.T) {
	assertNoEarlierRing := func(t *testing.T, qs *Service) {
		t.Helper()
		for _, name := range []string{"wal", "membership.json", "cluster.token"} {
			if _, err := os.Stat(filepath.Join(qs.config.Storage.DataDir, name)); err == nil {
				t.Errorf("cluster mode left %s in the data directory: the earlier ring's file", name)
			}
		}
		reply, err := qs.handler(context.Background(), transport.NewFrame(transport.OpListNodes, nil))
		if err != nil {
			t.Fatalf("node listing: %v", err)
		}
		var listing NodeListResponse
		if err := bson.Unmarshal(reply.Payload, &listing); err != nil {
			t.Fatalf("decoding the node listing %s %q: %v", reply.Opcode, reply.Payload, err)
		}
		if !listing.Standalone || listing.MemberCount != 0 || listing.Epoch != 0 {
			t.Errorf("cluster mode built the earlier hash ring from the same seed list: the node listing says standalone=%v, %d members, epoch %d",
				listing.Standalone, listing.MemberCount, listing.Epoch)
		}
		health, err := qs.core.HealthCheck()
		if err != nil {
			t.Fatalf("HealthCheck: %v", err)
		}
		if health.WAL != nil {
			t.Errorf("cluster mode opened the earlier ring's write-ahead log: health reports %+v", health.WAL)
		}
		if health.Membership != "" {
			t.Errorf("cluster mode reports the earlier ring's membership line %q", health.Membership)
		}
		// The earlier ring kept its gauges in a registry of its own, gathered only when it was built.
		for family := range exposedMetricFamilies(t, qs.core) {
			if !slices.Contains(ringNodeSeries, family) {
				t.Errorf("cluster mode exposes the metric family %s, which no ring node has: the earlier ring's registry is gathered", family)
			}
		}
	}

	t.Run("a seed list naming another node, built", func(t *testing.T) {
		qs := ringClusterService(t, ringClusterPeerPort(t), nil, func(cfg *config.Config) {
			cfg.HashRing.SeedNodes = []string{"node-b@127.0.0.1:1"}
		})
		assertNoEarlierRing(t, qs)
	})
	t.Run("a seed list naming itself, started", func(t *testing.T) {
		peer := ringClusterPeerPort(t)
		logs := &ringClusterBuffer{}
		qs := ringClusterService(t, peer, logs, func(cfg *config.Config) {
			cfg.HashRing.SeedNodes = []string{"node-a@" + peer.addr}
		})
		ringClusterStart(t, qs)
		assertNoEarlierRing(t, qs)
		if err := qs.Stop(); err != nil {
			t.Fatalf("Stop: %v", err)
		}
		for _, line := range strings.Split(logs.String(), "\n") {
			if strings.Contains(strings.ToLower(line), "gossip") {
				t.Errorf("cluster mode logged the earlier ring's gossip: %s", line)
			}
		}
		if logs.String() == "" {
			t.Error("the started node logged nothing; the test no longer reads its log")
		}
	})
}

// TestRingClusterSeedListNamingOnlyItselfBootstraps: [GUARD the headline rule through Start: a
// seed list that names only this node starts a cluster of one, it does not wait to be joined].
func TestRingClusterSeedListNamingOnlyItselfBootstraps(t *testing.T) {
	peer := ringClusterPeerPort(t)
	qs := ringClusterService(t, peer, nil, func(cfg *config.Config) {
		cfg.HashRing.SeedNodes = []string{"node-a@" + peer.addr}
	})
	ringClusterStart(t, qs)
	if members := qs.ringNode.State().Members; len(members) != 1 {
		t.Fatalf("a node whose seed list names only itself committed members %+v, want itself", members)
	}
	if qs.ringJoin {
		t.Fatal("a node whose seed list names only itself planned to join")
	}
}
