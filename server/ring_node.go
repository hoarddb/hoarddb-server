package server

import (
	"context"
	"crypto/ed25519"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster/wire"
	"github.com/hoarddb/hoarddb-server/config"
	"github.com/hoarddb/hoarddb-server/storage"
	"github.com/hoarddb/hoarddb-server/transport"
)

// ringDirName is the entry-ring node's directory under the data directory. It sits beside
// the legacy node store (nodeStoreDirName), the WAL and the blob tree and shares nothing
// with them: the ring node keeps its own raft, badger and wal directories under it, so the
// legacy layout checks and the legacy store never see its files.
const ringDirName = "ring"

// RefuseFinalizedRing refuses a data directory whose ring a later release finalized, reading files
// only. The start runs it before the node store, the keys or any credential file is opened or
// written, so the refusal leaves every file under the data directory as it was: the node store is
// opened before the ring, and its Badger rewrites files at open.
func RefuseFinalizedRing(cfg *config.Config) error {
	return wire.RefuseFinalizedRingDir(filepath.Join(cfg.Storage.DataDir, ringDirName))
}

// advertiseFor is the data address this node commits as its own.
func advertiseFor(cfg *config.Config) string {
	// A wildcard bind with no advertise (a container's 0.0.0.0) is left empty: the node seats a
	// founder at loopback on the same port (cluster/wire Node.dataAddr), and a joiner is refused
	// there with the fix named. Committing "0.0.0.0:port" would abort the open.
	if cfg.Cluster.Advertise == "" && config.ListensOnWildcard(clusterListenAddr(cfg)) {
		return ""
	}
	return clusterAdvertiseAddr(cfg)
}

// ringNodeConfig is how the server opens the entry-ring node. Every knob is one the server
// already has: the table-sync mode is storage.badger_table_sync, the log zero fill is
// storage.wal_preallocate, the dedupe window is replication.dedupe_window, the retention
// tick is replication.retention_check_seconds and the node's name is server.node_id. The
// cluster keys add the advertised address and the witness flag, and query.nearest_max_elements
// is the nearest ceiling.
// The peer transport itself is added by ringNodeSettings, which binds the listener.
func ringNodeConfig(cfg *config.Config) wire.NodeConfig {
	blockCacheMB, indexCacheMB := ringCacheSizesMB(cfg, hostMemoryLimit)
	return wire.NodeConfig{
		MemoryCapMB:    ringMemoryCapMB(cfg, hostMemoryLimit),
		Dir:            filepath.Join(cfg.Storage.DataDir, ringDirName),
		NodeID:         cfg.Server.NodeID,
		TableSync:      cfg.Storage.BadgerTableSync,
		WALPreallocate: ringWALMode(cfg).On,
		ClientAddr:     wire.ClientAddrFor(cfg.TCP.Advertise, cfg.TCP.Listen, clusterAdvertiseAddr(cfg)),
		DedupeWindow:   uint64(cfg.Replication.DedupeWindow),
		ReplWindow:     cfg.Replication.ReplWindow,
		Advertise:      advertiseFor(cfg),
		Witness:        cfg.Cluster.Witness,
		Voters:         cfg.Cluster.Voters,
		BlockCacheMB:   blockCacheMB,
		IndexCacheMB:   indexCacheMB,

		DocumentCacheMB: cfg.Storage.DocumentCacheMB,

		ReclaimKeysPerSecond: cfg.Storage.ReclaimKeysPerSecond,
		RetentionCheck:       time.Duration(cfg.Replication.RetentionCheckSeconds) * time.Second,
		LogPolicy: &wire.LogPolicy{
			Window:   cfg.RetainedLogWindow(),
			MaxBytes: cfg.Replication.LogMaxBytes,
		},
		NearestMaxElements: cfg.Query.NearestMaxElements,
		DumpSnapshots: wire.DumpPinOptions{
			Max: cfg.Query.DumpSnapshotsMax, MaxAge: time.Duration(cfg.Query.DumpSnapshotMaxAgeSeconds) * time.Second,
			Idle: time.Duration(cfg.Query.DumpSnapshotIdleSeconds) * time.Second, MaxWrites: uint64(cfg.Query.DumpSnapshotMaxWrites),
		},
		GuardObserved:     observeGuard,
		DrainObserved:     observeDrain,
		StoreManyObserved: observeStoreMany,
		ClassObserved:     observeRingClass,
		RefusalObserved:   observeRingRefusal,

		BufferedFlushObserved: bufferedFlushesTotal.Inc,
		BufferedFlushFailed:   bufferedFlushFailuresTotal.Inc,
		BufferedCapped:        bufferedCappedWritesTotal.Inc,
		BufferedBarrierFsync:  bufferedBarrierFsyncsTotal.Inc,
		BufferedUnsynced:      bufferedUnsyncedSeconds.Set,
	}
}

// warnIfNoClientAddr logs, once at start, that this node commits no client address, because
// nothing else tells the developer why drivers cannot route to it (BUG-1126).
func warnIfNoClientAddr(logger *slog.Logger, cfg *config.Config, clientAddr string) {
	if clientAddr != "" {
		return
	}
	logger.Warn("this node publishes no client address (tcp.listen is "+cfg.TCP.Listen+"), so drivers that route by topology "+
		"cannot reach it and a claim on its documents sent to another node is refused. "+
		"Set HOARDDB_TCP_ADVERTISE=<host:port> to the address drivers dial this node at and restart", "tcp_listen", cfg.TCP.Listen)
}

// ringWALMode is what storage.wal_preallocate comes to for the ring node's log, which lives
// in the ring directory and not in the legacy node's.
func ringWALMode(cfg *config.Config) walModeResolution {
	return walPreallocateResolver(cfg, filepath.Join(cfg.Storage.DataDir, ringDirName, "wal"))
}

// ringNodeSettings is ringNodeConfig plus the database names this server's storage
// directories take, so the ring door refuses the same names the legacy door does. It also plans
// the peer trust and binds the peer listener, and returns the listener so the caller can close
// it if the node never takes ownership of it. Every node is a cluster member, so the settings
// always carry a Cluster: a node opened without one would have no peer transport and no way
// to be joined.
func (qs *Service) ringNodeSettings() (wire.NodeConfig, net.Listener, error) {
	nodeCfg := ringNodeConfig(qs.config)
	warnIfNoClientAddr(qs.logger, qs.config, nodeCfg.ClientAddr)
	nodeCfg.StorageNames = qs.core.storageDirs()
	// The node's own key is the key of its serving certificate: the cluster commits its public
	// half, so a node that later gains peers is already known by the key it serves with. The anchor a founding node mints is kept beside the other
	// credential files and sealed like them.
	nodeKey, isEd25519 := qs.tlsCfg.Certificates[0].PrivateKey.(ed25519.PrivateKey)
	if !isEd25519 {
		return wire.NodeConfig{}, nil, fmt.Errorf("this node's serving key is %T, and a node key is an ed25519 key: move keys/server.key and keys/server.crt aside and start the node to generate one", qs.tlsCfg.Certificates[0].PrivateKey)
	}
	nodeCfg.NodeKey = nodeKey
	nodeCfg.Anchor = clusterAnchorFile{keys: qs.core.credentials, dataDir: qs.config.Storage.DataDir}
	// Set only when the mode seals: a nil *ringAtRest in the interface would not read as nil.
	if qs.core.ringAtRest != nil {
		nodeCfg.AtRest = qs.core.ringAtRest
	}
	plan, err := planRingPeers(qs.config, qs.core.fingerprint, qs.tlsCfg)
	if err != nil {
		return wire.NodeConfig{}, nil, err
	}
	// A peer listener the caller already bound is handed over once: the node takes it, and a
	// restart binds the address again as the node's own restart does.
	held := qs.peerListener
	qs.peerListener = nil
	options, listener, err := plan.clusterOptions(qs.config, held, func(err error) { qs.logger.Warn("entry-ring peer", "error", err) })
	if err != nil {
		return wire.NodeConfig{}, nil, err
	}
	// The cluster's password key lives beside the other credential files and is sealed like
	// them. A witness keeps none; the node does not read it there.
	options.Pepper = newClusterPepperFile(qs.core.credentials, qs.config.Storage.DataDir)
	options.ProposalBudget = qs.proposalBudget
	options.OnBound = func(identity string) {
		qs.logger.Info("this node joined cluster "+identity+" and is bound to it: it refuses any other cluster from now on. "+
			"Start it with --cluster-identity "+identity+" to say so from the start", "cluster_identity", identity)
	}
	nodeCfg.Cluster = options
	qs.ringJoin = plan.join
	return nodeCfg, listener, nil
}

// openRingNode opens the entry-ring node and returns the driver listener's handler: the ring
// handler in front of the legacy one, asking this server's own authorizer. With encryption at
// rest on the node seals its store and its log under the keys loadRingAtRest unwrapped, or
// creates them.
func (qs *Service) openRingNode() (transport.RequestHandler, error) {
	settings, listener, err := qs.ringNodeSettings()
	if err != nil {
		return nil, err
	}
	node, err := wire.OpenNode(qs.core.ctx, settings)
	if err != nil {
		err = fmt.Errorf("open the entry-ring node in %s: %w", filepath.Join(qs.config.Storage.DataDir, ringDirName), err)
		if listener != nil {
			// The node closes the listener it was handed once it has taken it; a failure
			// before that leaves it bound, and a second close then reports it closed.
			if closeErr := listener.Close(); closeErr != nil && !errors.Is(closeErr, net.ErrClosed) {
				err = errors.Join(err, closeErr)
			}
		}
		return nil, err
	}
	// User commands are the cluster's replicated table (ring_users_replicated.go), which the
	// follower installs into this node's AuthManager.
	follower := newUserFollower(qs.core.auth, node, qs.core.closeUserSessions, qs.logger)
	users := newRingUsersReplicated(qs.core, node, follower, qs.userDeadline())
	ringOptions := []wire.RingOption{wire.WithNodeFacts(qs.core.ringNodeFacts()), wire.WithRingResultBudget(qs.core.maxResultBytes()),
		wire.WithUserAdmin(users), wire.WithMembership(wire.NewMembership(node)), wire.WithUpgrade(node)}
	handler, err := wire.NewRingHandler(node, refuseLegacyData(qs.handler), qs.core.RingAuthorizer(), ringOptions...)
	if err != nil {
		return nil, errors.Join(fmt.Errorf("compose the ring handler: %w", err), node.Close())
	}
	qs.ringNode = node
	qs.core.auth.SetClusterPasswordKey(node)
	qs.users = follower
	ctx, stop := context.WithCancel(qs.core.ctx)
	qs.stopUsers = stop
	qs.users.start(ctx)
	qs.core.loginUsersCurrent.Store(&usersCurrentGate{readIndex: node.UsersReadIndex, installed: follower})
	ringSeal := checkStoreSeal(filepath.Join(settings.Dir, ringStoreDirName), qs.config.Encryption.Mode)
	qs.core.ringSeal.Store(&ringSeal)
	if ringSeal.problem != "" {
		qs.logger.Warn("the ring store is configured to be sealed but its files do not show it", "problem", ringSeal.problem)
	}
	qs.logger.Info(qs.core.ringAtRestLine())
	loading := func() string {
		return ringLoadingReason(node.IsDiverged(), node.StateLoaded(), node.LeaderID(), node.VoterCount())
	}
	qs.core.ringLoading.Store(&loading)
	passwordKey := node.PasswordKeyStatus
	qs.core.ringPasswordKey.Store(&passwordKey)
	membershipFacts := node.MembershipFacts
	qs.core.ringMembershipFacts.Store(&membershipFacts)
	qs.core.seedMetrics, err = newSeedingMetrics(node)
	if err != nil {
		return nil, errors.Join(fmt.Errorf("register the seeding metrics: %w", err), node.Close())
	}
	qs.core.ringStateMetrics, err = newRingStateMetrics(node)
	if err != nil {
		return nil, errors.Join(fmt.Errorf("register the ring state metrics: %w", err), node.Close())
	}
	if err := qs.startDocumentCache(node, settings); err != nil {
		return nil, errors.Join(err, node.Close())
	}
	ringWALMode(qs.config).logRingWALMode(qs.logger)
	mode := "bootstrap"
	if qs.ringJoin {
		mode = "join"
	}
	state := node.State()
	if notice, fix, level := ringStartNotice(qs.ringJoin, node.MintedAtOpen(), len(state.Members), len(qs.config.HashRing.SeedNodes), qs.config.Server.NodeID, node.Identity().DataAddr); notice != "" {
		fields := []any{"seeds", qs.config.HashRing.SeedNodes}
		if fix != "" {
			fields = append(fields, "fix", fix)
		}
		if !qs.ringJoin {
			fields = append(fields, ringStartDetails(qs.config)...)
		}
		qs.logger.Log(qs.core.ctx, level, notice, fields...)
	}
	if err := recordNodeID(qs.config.Storage.DataDir, qs.config.Server.NodeID); err != nil {
		return nil, errors.Join(err, node.Close())
	}
	if qs.config.Server.NodeIDHostname != "" {
		qs.logger.Info("node id: " + qs.config.Server.NodeID + " (recorded in the data directory; this machine's hostname is now " + qs.config.Server.NodeIDHostname + ")")
	} else if qs.config.Server.NodeIDDefaulted {
		qs.logger.Info("node id: " + qs.config.Server.NodeID + " (from this machine's hostname; set HOARDDB_NODE_ID to name it)")
	}
	logMemoryRestarts(qs.core.ctx, qs.logger, node)
	qs.logger.Info("entry-ring node open", "id", qs.config.Server.NodeID, "key_id", qs.core.fingerprint, "cluster_identity", clusterIdentityText(state.AnchorKeyID(), node.ClusterIdentityOnDisk(), qs.ringJoin),
		"data_addr", node.Identity().DataAddr, "mode", mode, "dir", filepath.Join(qs.config.Storage.DataDir, ringDirName))
	return handler, nil
}

// clusterIdentityText is the cluster_identity of the start-up line: the anchor's key id, the
// identity the directory recorded when the live state has not loaded yet, or what a node that
// holds no cluster yet is waiting for. A restarted founder is a member of the cluster it founded
// and its state is empty only until a leader reaches it, so it is never told to be joined
// (BUG-1122).
func clusterIdentityText(anchorKeyID, onDiskKeyID string, joining bool) string {
	switch {
	case anchorKeyID != "":
		return anchorKeyID
	case onDiskKeyID != "":
		return onDiskKeyID
	case joining:
		return "none yet (waiting to be joined: run 'join <node>@<host:port> --key-id <key id>' on a member, with this node's key_id)"
	}
	return "unknown yet (its cluster state has not loaded: run 'status' once it serves)"
}

// startDocumentCache registers the document cache series and says at start that the cache is on,
// and warns when its resident cost with the Badger caches is more than half the memory limit. A
// node with the budget at 0 has no cache and none of this.
func (qs *Service) startDocumentCache(node *wire.Node, settings wire.NodeConfig) error {
	stats, on := node.DocumentCacheStats()
	if !on {
		return nil
	}
	var err error
	if qs.core.documentCacheMetrics, err = newDocumentCacheMetrics(node); err != nil {
		return fmt.Errorf("register the document cache metrics: %w", err)
	}
	qs.logger.Info("document read cache on", "budget_mb", stats.Budget>>20, "entry_cap_bytes", 32<<10, "setting", "storage.document_cache_mb")
	if notice := documentCacheNotice(settings.DocumentCacheMB, settings.BlockCacheMB, settings.IndexCacheMB, hostMemoryLimit); notice != "" {
		qs.logger.Warn(notice)
	}
	return nil
}

// ringAtRestLine is the start-up line that says whether the ring store and log are sealed,
// from the keys the ring node was handed.
func (s *Server) ringAtRestLine() string {
	if s.ringAtRest == nil {
		return "ring store and log are not encrypted (encryption.mode off)"
	}
	return fmt.Sprintf("ring store and log encrypted at rest (node master kid %s)", s.ringAtRest.nodeMaster.Kid())
}

// ringStartNotice is the start-up notice a cluster start gives, the fix it names, and the level
// to log it at, or two empty strings when there is nothing to say. A node that waits to be joined
// says so at WARN only while it holds no member row: a joined member restarts with its seeds still
// configured. A node that has just minted a cluster says so once, and the notice comes from what
// the open did, not from the state's sequence: 0 is both a fresh directory's state and a restart
// whose state has not loaded yet, and warning that restart would tell an operator with data to
// empty the directory (BUG-1122). With no seeds configured the mint is the normal first start, so
// it logs at INFO with no join advice; with seeds configured it stayed a cluster of one, which is
// suspicious and warns with the advice (BUG-1214).
func ringStartNotice(joining, minted bool, members, seeds int, node, addr string) (notice, fix string, level slog.Level) {
	switch {
	case joining && members == 0:
		notice, fix = wire.AwaitingAdmissionNotice(node, addr)
		return notice, fix, slog.LevelWarn
	case minted:
		if seeds > 0 {
			return "this node started a new cluster",
				"if you meant to join an existing cluster, put the existing nodes in hash_ring.seed_nodes (HOARDDB_SEED_NODES) and restart with an empty data directory", slog.LevelWarn
		}
		return "this node started a new cluster", "", slog.LevelInfo
	}
	return "", "", slog.LevelInfo
}

// prefixBloomLogFields names the eleven prefix bloom counters for the log line the node's close
// writes: per rule the reads that asked the filter, the tables they would have opened, the
// tables the filter left out, the tables built without the rule, and the filter entries added.
func prefixBloomLogFields(stats storage.PrefixBloomStats) []any {
	fields := make([]any, 0, 22)
	for _, rule := range []struct {
		name  string
		stats storage.PrefixBloomRuleStats
	}{{"document", stats.Document}, {"store", stats.Store}} {
		fields = append(fields,
			rule.name+"_iterators", rule.stats.Iterators,
			rule.name+"_candidates", rule.stats.Candidates,
			rule.name+"_skipped", rule.stats.Skipped,
			rule.name+"_unmarked", rule.stats.Unmarked,
			rule.name+"_prefix_hashes", rule.stats.PrefixHashes)
	}
	return append(fields, "refused", stats.Refused)
}

// closeRingNode closes the entry-ring node, if one is open.
func (qs *Service) closeRingNode() error {
	if qs.ringNode == nil {
		return nil
	}
	node := qs.ringNode
	qs.ringNode = nil
	// The root task reads the node and the follower: it ends before both.
	qs.stopRootTask()
	// A login's read index reads the node and waits on the follower: it goes before both.
	qs.core.loginUsersCurrent.Store(nil)
	if qs.stopUsers != nil {
		// The follower reads the node: it ends before the node closes.
		qs.stopUsers()
		qs.users.wait()
		qs.users, qs.stopUsers = nil, nil
	}
	qs.core.ringLoading.Store(nil)
	qs.core.ringSeal.Store(nil)
	qs.core.ringPasswordKey.Store(nil)
	qs.core.ringMembershipFacts.Store(nil)
	// The store's prefix bloom counters have no other way out of a running server (they are
	// internal: no metric, no statement), so a measurement reads them from this line.
	qs.logger.Info("entry-ring prefix bloom counters since the node opened", prefixBloomLogFields(node.PrefixBloomStats())...)
	if err := node.Close(); err != nil {
		return fmt.Errorf("close the entry-ring node: %w", err)
	}
	return nil
}

// Bounds of the host-sized Badger caches of the ring node. Badger's own defaults (128 MB of
// blocks, 64 MB of index) are smaller than the working set of a node with 100,000 entities,
// and a read that misses the block cache pays a checksum and a decompression: on a 4 vCPU,
// 15 GB node with that data set a 1 GB block cache cut the CPU per read-heavy operation by
// about a fifth.
const (
	ringCacheMinMB        = 128
	ringCacheMaxMB        = 1024
	ringCacheMemoryDivide = 16
)

// ringCacheSizesMB are the block and index cache sizes the ring node's Badger opens with.
// A size set in storage.badger_block_cache_mb or storage.badger_index_cache_mb is used
// as given. Otherwise the block cache is a sixteenth of the memory limit, between 128 MB
// and 1 GB, and the index cache half of that. A host whose limit cannot be read keeps
// Badger's defaults (0 here), so a small device is never given a large cache.
func ringCacheSizesMB(cfg *config.Config, limit func() (memoryLimit, error)) (blockMB, indexMB int) {
	blockMB, indexMB = cfg.Storage.BadgerBlockCacheMB, cfg.Storage.BadgerIndexCacheMB
	if blockMB != 0 && indexMB != 0 {
		return blockMB, indexMB
	}
	hostLimit, err := limit()
	if err != nil {
		return blockMB, indexMB
	}
	hostBlockMB := int(min(max(hostLimit.bytes>>20/ringCacheMemoryDivide, ringCacheMinMB), ringCacheMaxMB))
	if blockMB == 0 {
		blockMB = hostBlockMB
	}
	if indexMB == 0 {
		indexMB = hostBlockMB / 2
	}
	return blockMB, indexMB
}

// ringMemoryCapMB is the cap of the node's volatile store, in MiB: storage.memory_cap_mb as given.
// Otherwise it is a quarter of the memory limit. A host whose limit cannot be read returns 0, which
// the node reads as its own default, so a small device is never given a large cap.
func ringMemoryCapMB(cfg *config.Config, limit func() (memoryLimit, error)) int {
	if cfg.Storage.MemoryCapMB != 0 {
		return cfg.Storage.MemoryCapMB
	}
	hostLimit, err := limit()
	if err != nil {
		return 0
	}
	return int(hostLimit.bytes >> 20 / ringMemoryCapDivide)
}

// ringMemoryCapDivide makes the default cap a quarter of the host's memory limit.
const ringMemoryCapDivide = 4

// Diverged returns a channel closed when the entry-ring node records a divergence from the
// cluster, and a channel that never closes when no ring node is open.
func (qs *Service) Diverged() <-chan struct{} {
	if qs.ringNode == nil {
		return nil
	}
	return qs.ringNode.Diverged()
}

// recordNodeID writes the node's id to config.NodeIDFileName in the data directory the first time
// a cluster member starts there, so that a host name that changes later cannot give the node
// another id (config.Load reads the file back). An existing file is left alone: Load has already
// refused an id that differs from it.
func recordNodeID(dataDir, nodeID string) error {
	path := filepath.Join(dataDir, config.NodeIDFileName)
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if errors.Is(err, fs.ErrExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("record the node id in %s: %w. Make the data directory writable by the user this server runs as", path, err)
	}
	_, writeErr := file.WriteString(nodeID + "\n")
	if syncErr := file.Sync(); writeErr == nil {
		writeErr = syncErr
	}
	if err := errors.Join(writeErr, file.Close()); err != nil {
		return fmt.Errorf("record the node id in %s: %w", path, err)
	}
	return nil
}

// memoryRestarter is what logMemoryRestarts needs of the node, so a test can stand in for it.
type memoryRestarter interface {
	MemoryRestarts(ctx context.Context) []wire.MemoryRestart
}

// logMemoryRestarts logs one line per memory database saying it came back empty, so an
// operator who restarts a node learns that the documents are gone and the buckets stay.
func logMemoryRestarts(ctx context.Context, logger *slog.Logger, node memoryRestarter) {
	for _, restart := range node.MemoryRestarts(ctx) {
		logger.Info(restart.Line())
	}
}
