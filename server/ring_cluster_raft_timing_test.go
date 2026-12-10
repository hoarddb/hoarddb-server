package server

import (
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/config"
)

// TestTheServerCarriesTheConfiguredRaftTimings: cluster.raft_heartbeat_ms,
// cluster.raft_election_ms and cluster.raft_leader_lease_ms reach the timers the cluster opens
// with, so an operator who tunes failover for a slow or distant network gets what was set.
// [BREAK: drop the RaftHeartbeat, RaftElection and RaftLease lines of
// ringPeerPlan.clusterOptions]
func TestTheServerCarriesTheConfiguredRaftTimings(t *testing.T) {
	peer := ringClusterPeerPort(t)
	cfg, identity, fingerprint := ringPlanFixture(t, func(cfg *config.Config) {
		cfg.Server.Listen = peer.addr
		cfg.Cluster.RaftHeartbeatMS = 3000
		cfg.Cluster.RaftElectionMS = 4000
		cfg.Cluster.RaftLeaderLeaseMS = 1500
	})
	plan, err := planRingPeers(cfg, fingerprint, identity)
	if err != nil {
		t.Fatal(err)
	}
	options, listener, err := plan.clusterOptions(cfg, peer.listener, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	want := [3]time.Duration{3 * time.Second, 4 * time.Second, 1500 * time.Millisecond}
	got := [3]time.Duration{options.RaftHeartbeat, options.RaftElection, options.RaftLease}
	if got != want {
		t.Errorf("the cluster opens with Raft heartbeat/election/lease %v, want the configured %v", got, want)
	}
}

// TestANodeThatSetsNoRaftTimingKeepsTheClustersOwn: with no setting the three reach the cluster
// as the 200/200/100 ms it has always run at, so a node that sets nothing behaves exactly as
// before. [BREAK: change a default in DefaultClusterConfig]
func TestANodeThatSetsNoRaftTimingKeepsTheClustersOwn(t *testing.T) {
	peer := ringClusterPeerPort(t)
	cfg, identity, fingerprint := ringPlanFixture(t, func(cfg *config.Config) {
		cfg.Server.Listen = peer.addr
	})
	plan, err := planRingPeers(cfg, fingerprint, identity)
	if err != nil {
		t.Fatal(err)
	}
	options, listener, err := plan.clusterOptions(cfg, peer.listener, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	want := [3]time.Duration{200 * time.Millisecond, 200 * time.Millisecond, 100 * time.Millisecond}
	got := [3]time.Duration{options.RaftHeartbeat, options.RaftElection, options.RaftLease}
	if got != want {
		t.Errorf("a node that sets no Raft timing opens with %v, want the cluster's own %v", got, want)
	}
}
