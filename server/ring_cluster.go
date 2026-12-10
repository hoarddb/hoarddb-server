package server

import (
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"path/filepath"
	"strings"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	ringpeer "github.com/hoarddb/hoarddb-server/cluster/peer"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
	"github.com/hoarddb/hoarddb-server/config"
	"github.com/hoarddb/hoarddb-server/transport"
)

// ringPeerPlan is what cluster.enabled comes to before anything is bound: the node's trust (its
// own key) and whether this node starts a cluster or waits to be joined.
// It is built first so a refusal leaves no port bound and no directory created.
type ringPeerPlan struct {
	trust     *ringpeer.Trust
	join      bool
	listen    string
	advertise string
}

// clusterListenAddr is the address the peer listener binds: cluster.listen, else server.listen.
func clusterListenAddr(cfg *config.Config) string {
	if cfg.Cluster.Listen != "" {
		return cfg.Cluster.Listen
	}
	if cfg.Server.Listen != "" {
		return cfg.Server.Listen
	}
	return "127.0.0.1:4433"
}

// clusterAdvertiseAddr is the address peers are told to dial: cluster.advertise, else the
// address the peer listener binds. A wildcard bind with no advertise is refused at config
// load, so the bound address is never committed as 0.0.0.0 by a validated config.
func clusterAdvertiseAddr(cfg *config.Config) string {
	if cfg.Cluster.Advertise != "" {
		return cfg.Cluster.Advertise
	}
	return clusterListenAddr(cfg)
}

// ClusterRootPromptAllowed reports whether a start of this cluster member may ask for a root
// password on a terminal (ring user store spec 6.5): only a data node that starts a new cluster
// (its seed list names no other node, the rule planRingPeers applies) and has no Raft state yet.
// A joiner's and a witness's administrator comes from the cluster, and a restarted member's is in
// its Raft state, so neither prompts, nor refuses to start for want of a password.
func ClusterRootPromptAllowed(cfg *config.Config) (bool, error) {
	if cfg.Cluster.Witness {
		return false, nil
	}
	listen, advertise := clusterListenAddr(cfg), clusterAdvertiseAddr(cfg)
	for _, entry := range cfg.HashRing.SeedNodes {
		member, err := parseMember(entry)
		if err != nil {
			return false, fmt.Errorf("hash_ring.seed_nodes entry %q: %w", entry, err)
		}
		if member.Addr != listen && member.Addr != advertise {
			return false, nil
		}
	}
	state, err := cluster.RaftStateOnDisk(filepath.Join(cfg.Storage.DataDir, ringDirName))
	if err != nil {
		return false, fmt.Errorf("check this node's cluster state before asking for a root password: %w", err)
	}
	return !state, nil
}

// planRingPeers reads hash_ring.seed_nodes into the plan. A node is started with its own key only:
// what it believes of its peers comes from the cluster, through the ledger a leader pushes it and
// then the committed member rows (replication admission spec 4.5). selfFingerprint is this node's
// own key, which it admits without being told: a node must be able to admit itself.
//
// One rule decides bootstrap or join: a node bootstraps a new cluster when its seed list is
// empty or names only itself, and joins when it names any other node. So the first node lists
// nobody else, and every later node lists nodes that already exist.
func planRingPeers(cfg *config.Config, selfFingerprint string, serverTLS *tls.Config) (*ringPeerPlan, error) {
	selfFP, err := transport.ParseFingerprint(selfFingerprint)
	if err != nil {
		return nil, fmt.Errorf("reading this node's own fingerprint: %w", err)
	}
	plan := &ringPeerPlan{listen: clusterListenAddr(cfg), advertise: clusterAdvertiseAddr(cfg)}
	others, err := plan.readSeeds(cfg)
	if err != nil {
		return nil, err
	}
	plan.join = others > 0
	if cfg.Cluster.Witness && !plan.join {
		return nil, errors.New("cluster.witness is true but hash_ring.seed_nodes names no other node: a witness joins an existing cluster, it cannot start one. " +
			"List the cluster's nodes as <node-id>@<address> in hash_ring.seed_nodes, or set cluster.witness to false")
	}
	plan.trust, err = ringpeer.NewTrust(serverTLS, []string{selfFP})
	if err != nil {
		return nil, fmt.Errorf("build this node's peer trust: %w", err)
	}
	return plan, nil
}

// readSeeds classifies hash_ring.seed_nodes into this node and the others and returns how many
// others there are.
func (plan *ringPeerPlan) readSeeds(cfg *config.Config) (int, error) {
	selfID := cfg.Server.NodeID
	others := 0
	for _, entry := range cfg.HashRing.SeedNodes {
		member, err := parseMember(entry)
		if err != nil {
			return 0, fmt.Errorf("hash_ring.seed_nodes entry %q: %w", entry, err)
		}
		hasID := strings.Contains(entry, "@")
		atSelf := member.Addr == plan.advertise || member.Addr == plan.listen
		switch {
		case hasID && member.ID == selfID && !atSelf:
			return 0, fmt.Errorf("hash_ring.seed_nodes lists this node (%s) at %s, but this node's address is %s (cluster.advertise, else cluster.listen). "+
				"Write the seed with that address so the node knows it is itself, then restart", selfID, member.Addr, plan.advertise)
		case atSelf && hasID && member.ID != selfID:
			return 0, fmt.Errorf("hash_ring.seed_nodes lists %s at %s, which is this node's own address (%s is this node's id). "+
				"Correct the id or the address, then restart", member.ID, member.Addr, selfID)
		case atSelf:
			continue
		}
		others++
	}
	return others, nil
}

// clusterOptions binds the peer listener and returns the options the node opens with. The
// listener is bound last, after every refusal that can be known without it. held, when non-nil,
// is a listener the caller already bound on that address (Service.peerListener): it is used
// instead of a bind, so a test harness can keep the port from reservation to serve. Production
// passes nil and the address is bound here.
func (plan *ringPeerPlan) clusterOptions(cfg *config.Config, held net.Listener, onError func(error)) (*wire.ClusterOptions, net.Listener, error) {
	listener := held
	if listener == nil {
		bound, err := net.Listen("tcp", plan.listen)
		if err != nil {
			key, env := "server.listen", "HOARDDB_LISTEN"
			if cfg.Cluster.Listen != "" {
				key, env = "cluster.listen", "HOARDDB_CLUSTER_LISTEN"
			}
			return nil, nil, listenBindError("peer listener", plan.listen, key, env, err)
		}
		listener = bound
	}
	return &wire.ClusterOptions{
		Listener: plan.trust.Listener(listener),
		TLS:      plan.trust.ClientConfigFor,
		TLSAny:   plan.trust.ClientConfigAny,
		// Once the node's cluster state is open it says whose key is whose: the ledger a leader
		// pushed, then the committed member rows. Before that a node knows its own key only.
		BindTrust:       plan.trust.BindCommitted,
		Join:            plan.join,
		ClusterIdentity: cfg.Cluster.Identity,
		// cluster.allow_membership false locks every membership statement on this node.
		MembershipLocked: !cfg.Cluster.MembershipAllowed(),
		WCTimeout:        time.Duration(cfg.Replication.WCTimeoutMS) * time.Millisecond,
		StopDrain:        time.Duration(cfg.Replication.StopDrainMS) * time.Millisecond,
		// cluster.raft_*_ms are the cluster's own three timers: a node that sets none keeps the
		// 200/200/100 ms the cluster has always run.
		RaftHeartbeat: time.Duration(cfg.Cluster.RaftHeartbeatMS) * time.Millisecond,
		RaftElection:  time.Duration(cfg.Cluster.RaftElectionMS) * time.Millisecond,
		RaftLease:     time.Duration(cfg.Cluster.RaftLeaderLeaseMS) * time.Millisecond,
		OnError:       onError,
		Seed: wire.SeedOptions{
			WindowBytes: cfg.Replication.SeedWindowBytes, ChunkBytes: cfg.Replication.SeedChunkBytes,
			ChunkEntries:     cfg.Replication.SeedChunkEntries,
			ResumeHold:       time.Duration(cfg.Replication.SeedResumeHoldSeconds) * time.Second,
			Idle:             time.Duration(cfg.Replication.SeedIdleSeconds) * time.Second,
			DiskHighWaterPct: cfg.Replication.SeedDiskHighWaterPct, IncomingMax: cfg.Replication.IncomingSeedsMax,
			BytesPerSecond: int64(cfg.Replication.SeedBytesPerSecond),
		},
	}, listener, nil
}
