package wire

import (
	"bytes"
	"cmp"
	"context"
	"crypto/ed25519"
	entropy "crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"
	"github.com/hoarddb/hoarddb-bson/x/bsonx/bsoncore"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/bootclock"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
	"github.com/hoarddb/hoarddb-server/config"
	"github.com/hoarddb/hoarddb-server/namepolicy"
	"github.com/hoarddb/hoarddb-server/storage"
	"github.com/hoarddb/hoarddb-server/store"
	"github.com/hoarddb/hoarddb-server/transport"
)

// NodeConfig opens one node. Only Dir is required.
type NodeConfig struct {
	// Dir holds everything the node keeps: <Dir>/raft, <Dir>/badger and <Dir>/wal.
	Dir string
	// NodeID is the node's name in the ring; empty takes "n1".
	NodeID string
	// NodeKey is the node's own ed25519 key, the one its serving certificate carries. The cluster
	// commits its public half as this node's key, and the node signs with it when it leads. A
	// server always sets it. Nil mints a key that lives as long as the process: enough for a node
	// that never has a peer (a test), and refused for a networked node, whose peers verify its
	// connections against the key it committed.
	NodeKey ed25519.PrivateKey
	// Anchor keeps the cluster's anchor key when this node founds a cluster. A server always sets
	// it; nil keeps the key nowhere, so a cluster founded that way can never be force-recovered.
	Anchor cluster.AnchorStore
	// DedupeWindow is replication.dedupe_window in applied records; 0 takes 8192.
	DedupeWindow uint64
	// GuardObserved, when set, is called once per guarded update or delete the node orders,
	// with true when the guard held and false when it refused; the server counts them.
	GuardObserved func(applied bool)
	// DrainObserved, when set, is called once for each time an owner write waited for a pair's
	// pending list to drain, with how long it waited; the server counts them. It names no document
	// or bucket and must not block.
	DrainObserved func(waited time.Duration)
	// StoreManyObserved, when set, is called once per push many or put many this node applies as
	// owner, with the verb and its element count; the server counts them. A deduped
	// retry and a refusal are not counted. It names no document or bucket and must not block.
	StoreManyObserved func(verb byte, elements int)
	// ClassObserved, when set, is called once per ring operation this node's handler admits, with
	// the operation's class: a lone keyed request, each operation of a RING_BATCH and each key of
	// a RING_GET_MANY, before authorization, so a refused operation is still counted. An
	// operation a frame's deadline skipped before admission is not counted: nothing was
	// attempted. It names no bucket and must not block.
	ClassObserved func(class RingClass)
	// RefusalObserved, when set, is called once per refusal this node's ring handler answers,
	// with the code the client is told: a lone frame's OpError, one refused operation inside a
	// RING_REPLY, or a frame whose reply could not be encoded (answered UNAVAILABLE). It names
	// no bucket and must not block.
	RefusalObserved func(code cluster.Code)
	// BufferedFlushObserved, BufferedFlushFailed, BufferedCapped and BufferedBarrierFsync, when set, count the
	// node's buffered-durability events: a flusher fsync, a failed flush, a write that waited because the
	// window was full, and a barrier that had to fsync. BufferedUnsynced is told, on every flusher tick, the
	// age in seconds of the oldest acknowledged-unsynced write (0 when none). None names a database or bucket
	// and none may block.
	BufferedFlushObserved, BufferedFlushFailed, BufferedCapped, BufferedBarrierFsync func()
	BufferedUnsynced                                                                 func(seconds float64)
	// ReplWindow is replication.repl_window: the frames a copy may hold unacknowledged
	// before the owner stops shipping to it; 0 takes 64.
	ReplWindow int
	// MemTableMB sizes Badger's memtable; 0 takes 64.
	MemTableMB int
	// MemoryCapMB is storage.memory_cap_mb: the most the volatile store of the memory databases holds,
	// in MiB. 0 takes defaultMemoryCapMB; the server resolves its own default before it gets here.
	MemoryCapMB int
	// BlockCacheMB and IndexCacheMB size Badger's block and index caches
	// (storage.badger_block_cache_mb, storage.badger_index_cache_mb); 0 takes the store's
	// defaults of 128 and 64.
	BlockCacheMB, IndexCacheMB int
	// DocumentCacheMB is storage.document_cache_mb: the budget of the decoded document read
	// cache in megabytes. 0 builds no cache, no observer and no per-read work; the server
	// refuses 1 to 7 (config.validate), the node takes any positive number.
	DocumentCacheMB int
	// TableSync is how Badger makes a new table file durable: storage.TableSyncMsync or
	// storage.TableSyncStepwise (storage.badger_table_sync). Empty takes msync, the safe
	// default; a benchmark sets it explicitly and records it.
	TableSync string
	// WALPreallocate fills each log segment with zeros before the log uses it, so a
	// flush writes data only (storage.wal_preallocate, resolved by the server). False
	// leaves segments to grow, as every earlier build did.
	WALPreallocate bool
	// AtRest, when set, hands the node the keys its store and its log are sealed under; nil runs
	// both in plaintext.
	AtRest AtRestKeys
	// StorageNames are the database names the host's storage directories take; the node
	// refuses to create a database with one (namepolicy.CheckDatabase). Empty reserves none.
	StorageNames []namepolicy.StorageDir
	// Now reads the wall clock for the incarnation; nil takes time.Now. It is a seam for tests
	// that step the clock back.
	Now func() time.Time
	// ClientAddr is where drivers connect to this node (the committed member row's
	// client_addr); empty means drivers use the internode address.
	ClientAddr string
	// Cluster, when set, makes the node a member of a networked cluster: the real peer
	// transport replaces NoPeers and NoCopies. Nil is the one-voter node of every earlier
	// build, unchanged.
	Cluster *ClusterOptions
	// Advertise is the address peers are told to dial: the data address committed in this
	// node's member row. Empty takes the address the peer listener is bound to. A node that
	// binds a wildcard address must set it, or it would commit 0.0.0.0. Ignored without Cluster.
	Advertise string
	// Voters is cluster.voters, the most voting members the cluster runs (3 or 5, witnesses
	// included); a promotion that would pass it is refused. 0 sets no cap, which a test that
	// builds a larger group relies on; the server always sets it.
	Voters int
	// Witness registers this node as a witness when it joins: it votes and stores no data.
	// A bootstrapping node writes its own member row without the flag; the server refuses
	// a witness that would bootstrap, the node itself does not check.
	Witness bool
	// ReclaimKeysPerSecond is storage.reclaim_keys_per_second: the node-wide budget of the
	// background sweeps of retired fields and dropped buckets. 0 takes 10000.
	ReclaimKeysPerSecond int
	// RetentionCheck is replication.retention_check_seconds: the period of the node's one
	// retention ticker, which drives the dedupe sweep on the reclaim loop. 0 takes a minute.
	RetentionCheck time.Duration
	// LogPolicy is replication.retained_log_seconds and replication.log_max_bytes. nil means the node runs no
	// automatic retention pass, which is what the wire and harness tests rely on; the server always sets it.
	LogPolicy *LogPolicy
	// NearestMaxElements is query.nearest_max_elements: the most elements one nearest call scans
	// in one store field; 0 takes 100000.
	NearestMaxElements int
	// DumpSnapshots are the node's dump snapshot bounds (query.dump_snapshot*); a zero field takes
	// the default of DumpPinOptions.
	DumpSnapshots DumpPinOptions
}

// DocumentCacheStats is a reading of a node's document read cache: node-wide counters since the
// node opened, and the entries, charged bytes and budget it holds now. It names no bucket.
type DocumentCacheStats struct {
	Hits, Misses, FillsRefused, Invalidations, Downgrades, Evictions uint64
	Bytes, Entries, Budget                                           int64
}

// DocumentCacheStats reads the document cache's counters, and reports false when the node was
// opened with no budget and so has none.
func (n *Node) DocumentCacheStats() (DocumentCacheStats, bool) {
	if n.docCache == nil {
		return DocumentCacheStats{}, false
	}
	stats := n.docCache.stats()
	return DocumentCacheStats{
		Hits: stats.hits, Misses: stats.misses, FillsRefused: stats.fillsRefused, Invalidations: stats.invalidations,
		Downgrades: stats.downgrades, Evictions: stats.evictions, Bytes: stats.bytes, Entries: stats.entries, Budget: stats.budget,
	}, true
}

// Field declares one field of a bucket: a name and a type word (string, int, fifoStore, ...).
type Field struct {
	Name string
	Type string
	// Of is "<Bucket>" or "<Database>.<Bucket>" when the field is declared of another
	// bucket's ids; empty otherwise.
	Of string
}

// Node is one voter running the entry-ring path in this process: the committed cluster
// state in Raft, the retained log, the shared Badger and the owner write and read paths
// over them. It is a one-voter cluster, so nothing here waits on a peer; everything
// else is the code a multi-node cluster runs.
type Node struct {
	// Aggregates counts aggregate reads and refusals, node-wide.
	Aggregates AggregateStats

	// getManyStats are the RING_GET_MANY counters; atomics, read by tests.
	getManyStats GetManyStats

	// Incs counts inc calls by outcome, node-wide (hoarddb_store_inc_total{outcome}).
	Incs IncStats

	// expandStats are the fetch-through counters; atomics, read by tests and the metrics exposition.
	expandStats ExpandStats
	cfg         NodeConfig
	raft        *cluster.Raft
	// format is the ring FORMAT the directory holds, raised by the Raft's RaiseFormat.
	format *formatState
	kv     *storage.BadgerKV
	// mem is the volatile store of the memory databases, opened at every boot beside kv; stores routes between them.
	mem    *storage.MemoryKV
	stores *StoreSet
	// memGauge is the volatile store's fill for the cap; a test swaps it. A nil interface, not a typed nil, when there is no store.
	memGauge MemoryGauge
	docCache *docCache // nil when DocumentCacheMB is 0; the observer of kv when set
	wal      *storage.WAL
	// walLockRelease releases the log directory lock this node holds; nil off
	// Linux or before the log is opened.
	walLockRelease func()
	pairs          *cluster.PairSet
	// readGate is the gate the reader and the scanner share; the dump snapshot's open check reads
	// whether a slot is served through it.
	readGate *ReadGate
	bumps    *cluster.BumpApplier
	topology *ClusterTopology
	handoff  *Handoff
	// beforeHoldWrite is a test seam: it runs between a write's Held answer and its HoldWrite, where
	// a barrier can end (BUG-1170). Nil outside tests.
	beforeHoldWrite func()
	fetcher         *Fetcher
	schema          *CacheSchema
	writer          *Writer
	reader          *Reader
	scanner         *SlotScanner
	creator         *CreateBucket
	alterer         *AlterBucket
	dropper         *DropBucket
	coord           *Coordinator
	own             *PairOwnership
	progress        joinerProgressCache // pairs-ready counts per state_seq (membership_facts.go)
	// restarted is true when a previous process of this node had joined a cluster (BUG-0743).
	restarted bool
	// undecidedProbe replaces undecidedCause in tests that have no raft; nil in production.
	undecidedProbe func() string
	tail           *TailScanner
	// recovering shares one recoverPair among the writers of a pair that all got the same failure.
	recovering pairFlights
	// live is how describe_node learns the leader and the lease; the real one reads the
	// Raft group and the served lease, a test may replace it.
	live  nodeLiveness
	lease ServeChecker
	// cl holds what a networked node has beyond a one-voter one; nil for a one-voter node.
	cl *clusterParts
	// reverseSeen rate-limits ensureReverseForCatchUp (BUG-0938).
	reverseSeen reverseSeen
	// peerLookups rate-limits fillFromPeerStores; reverseReport rate-limits the repair's reports.
	peerLookups   reverseSeen
	reverseReport reverseReports
	// incarnation is this process's incarnation, committed with its membership.
	incarnation int64
	// writes forwards a write this node may not order; nil for a one-voter node.
	writes WriteForwarder

	// bucketIDs remembers where recent bucket ids were found; see bucketIDCache.
	bucketIDs *bucketIDCache
	// seeding is the operator's view of the seeding engine; it reads as NoSeeding until set.
	seeding seedingHolder
	// retire is the node's one background sweep of retired fields and dropped buckets, and
	// of dead dedupe entries on each retention tick.
	retire *RetireSweep
	dedupe *DedupeSweeper
	// expiry is the node's expiry pass, run on the retention tick.
	expiry *ExpirySweeper
	// floors are the log floors that catch-ups and seeds hold, which TruncateLogBelow honours.
	floors floorRegistry
	// buffers is the node's whole live-write buffer budget: the replicator offers a frame a
	// seeding pair cannot apply, and the puller drains it after the snapshot. One object for
	// every pull in flight; nil on a one-voter node, which starts no seed.
	buffers *seedBuffers
	// reclaim is the node's one reclaim budget (storage.reclaim_keys_per_second), charged by
	// the sweeps and by the range reset of a reseed.
	reclaim *reclaimBudget
	// retention is the node's one retention ticker (replication.retention_check_seconds):
	// it wakes the reclaim loop for the dedupe sweep; slice B hangs the log retention pass
	// on the same tick.
	retention *time.Ticker
	// cut is the armed log cut (logcut.go): the one attempt that may run at a time. Nil until the open
	// has replayed the log.
	cut *logCutter
	// bootReplay finishes the boot replay of the pairs that waited for a declaration (BUG-0760):
	// bootReplayStop ends it and bootReplayDone closes when it has. Both are nil when no pair waited.
	bootReplayStop context.CancelFunc
	bootReplayDone chan struct{}
	// sectionTouches makes, outside every pair lock, the first touch of a pair that a declaration read
	// under a pair's lock found unproven (missRefusalInSection).
	sectionTouches sectionTouches
	// stopCtx ends when Close starts, so a declaration read of the replay does not outlast it.
	stopCtx   context.Context
	stopReads context.CancelFunc
	closeOnce sync.Once
	// stopOnce makes BeginStop run once, whether Service.Stop or Close reaches it first; stopResult is
	// what it found, read through StopDrainResult.
	stopOnce   sync.Once
	stopMu     sync.Mutex
	stopResult StopDrainResult
	// abrupt is set by CloseAbruptly: this stop hands no leadership over.
	abrupt   atomic.Bool
	closeErr error

	// readinessAsk replaces how this node asks members what they can run; nil means the identity
	// channel (SetReadinessAsk).
	readinessAsk atomic.Pointer[ReadinessAsk]

	// floor is the log-floor tracker the advancers register first writes in and the store's
	// syncs sample. Built in open before wire.
	floor *logFloor
	// buffered is the node's buffered window: built in open before the writer, stopped by Close before the
	// log closes.
	buffered *bufferedWindow
	// syncLogs replaces the log sync fan-out of sync_database and an alter to durable; tests set it, nil keeps the fan-out.
	syncLogs func(ctx context.Context, database string, db uint64) (int, error)
}

const (
	defaultDedupeWindow = 8192
	defaultMemTableMB   = 64
	bootTimeout         = 30 * time.Second
	maxResultBytes      = 1024
)

// OpenNode starts a node on cfg.Dir: a fresh directory bootstraps a new one-voter
// cluster, an existing one is reopened and its log tail replayed. The Raft channel
// listens on a loopback port the kernel picks.
func OpenNode(ctx context.Context, cfg NodeConfig) (*Node, error) {
	if cfg.Dir == "" {
		return nil, errors.New("opening a node needs a directory: set NodeConfig.Dir to where the node keeps its data")
	}
	if cfg.NodeID == "" {
		cfg.NodeID = "n1"
	}
	if len(cfg.ClientAddr) > cluster.MaxClientAddrBytes {
		return nil, fmt.Errorf("the client address is %d bytes and the cluster keeps at most %d (a host name of at most %d characters, a colon and the port): set tcp.advertise to a shorter host:port", len(cfg.ClientAddr), cluster.MaxClientAddrBytes, cluster.MaxClientAddrBytes-6)
	}
	if cfg.DedupeWindow == 0 {
		cfg.DedupeWindow = defaultDedupeWindow
	}
	if cfg.MemTableMB == 0 {
		cfg.MemTableMB = defaultMemTableMB
	}
	if cfg.MemoryCapMB == 0 {
		cfg.MemoryCapMB = defaultMemoryCapMB
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.RetentionCheck <= 0 {
		cfg.RetentionCheck = defaultRetentionCheck
	}
	// A declared level with no ring format is a build or test error, named before the directory is
	// touched, so no apply can meet it later.
	formats, err := newRingFormatRule(declaredRange(cfg.Cluster), ringFormatsOf(cfg.Cluster))
	if err != nil {
		return nil, fmt.Errorf("refusing to open the ring directory %s: %w", cfg.Dir, err)
	}
	// The marker is read before anything touches the directory: a format this node does not read
	// is refused with nothing read, changed or deleted, and a fresh directory gets the marker as its
	// first durable write.
	formatAt, err := ensureRingFormat(cfg.Dir, formats)
	if err != nil {
		var refusal *RingFormatRefusal
		if errors.As(err, &refusal) {
			refusal.Member = cfg.Cluster != nil
			// A format above this build's was written by a later release. When the directory's
			// cluster version is above this build's too, a later release finalized it (its finalize
			// raises CLUSTER_VERSION, then FORMAT): the cluster version's text names the build to
			// start, where the format text would advise an empty directory. An older format keeps
			// the format text, which decides everything else.
			if refusal.newerThanThisBuild() {
				if versionErr := cluster.CheckDataDirClusterVersion(cfg.Dir, declaredRange(cfg.Cluster)); versionErr != nil {
					return nil, fmt.Errorf("refusing the data directory: %w", versionErr)
				}
			}
		}
		return nil, fmt.Errorf("refusing the ring directory: %w", err)
	}
	// Before nextIncarnation, which rewrites <Dir>/incarnation, and before Badger and the log
	// open: a directory at a cluster version this build cannot run is refused with nothing in
	// it written.
	if err := cluster.CheckDataDirClusterVersion(cfg.Dir, declaredRange(cfg.Cluster)); err != nil {
		return nil, fmt.Errorf("refusing the data directory: %w", err)
	}
	stopCtx, stopReads := context.WithCancel(context.Background())
	node := &Node{stopCtx: stopCtx, stopReads: stopReads, cfg: cfg, format: &formatState{at: formatAt, rows: formats.rows}, pairs: &cluster.PairSet{}, bumps: &cluster.BumpApplier{}, bucketIDs: newBucketIDCache(bucketIDCacheSize), retire: NewRetireSweep(), reclaim: newReclaimBudget(reclaimBudgetConfig{KeysPerSecond: cfg.ReclaimKeysPerSecond})}
	node.format.live.Store(int64(formatAt))
	node.pairs.SetReleaseMasks(pairHoldMask, pairCleanMask)
	incarnation, err := nextIncarnation(cfg)
	if err != nil {
		return nil, err
	}
	node.incarnation = incarnation
	// The storage refusals about the store's and the log's directories end in this node's advice,
	// never in an emptied directory; Close clears them.
	dirAdvice := ringDirAdvice(cfg.Dir, cfg.Cluster != nil)
	storage.SetDirectoryAdvice(filepath.Join(cfg.Dir, "badger"), dirAdvice)
	storage.SetDirectoryAdvice(filepath.Join(cfg.Dir, "wal"), dirAdvice)
	if err := node.open(ctx); err != nil {
		return nil, errors.Join(err, node.Close())
	}
	return node, nil
}

// beforeTailScan, when set, runs right before the boot replay, after the records are loaded:
// the seam a test uses to see what committed state the replay runs against. Nil in production.
var beforeTailScan func(*Node)

// raftApplyGate, when set, is handed to the Raft as RaftConfig.ApplyGate: the seam a test
// uses to hold the FSM so a boot runs against an unapplied state. Nil in production.
var raftApplyGate func(kind byte)

// heldApplies is HoldAppliesForTest's gate; nil in production.
var heldApplies func(node string, kind byte)

// composeApplyGate is the gate a networked node hands its Raft: the node's own
// ClusterOptions.ApplyGate, then the process-wide seam (raftApplyGate, else HoldAppliesForTest's
// gate for node id). Nil, as in production, when none is set.
func composeApplyGate(own func(kind byte), id string) func(kind byte) {
	process := raftApplyGate
	if held := heldApplies; held != nil && process == nil {
		process = func(kind byte) { held(id, kind) }
	}
	switch {
	case own == nil:
		return process
	case process == nil:
		return own
	}
	return func(kind byte) {
		own(kind)
		process(kind)
	}
}

// HoldAppliesForTest makes every node opened from now on in this process call gate with its id and
// the command kind before its Raft FSM applies each command (nil removes it for later opens; a node
// keeps the gate it opened with). A gate that blocks holds that node's committed state where it is,
// so a test can make a node's seeding driver look at an older state (BUG-0877: a replaced node
// replaying the cluster's log). Public because the harness lives in another package.
func HoldAppliesForTest(gate func(node string, kind byte)) {
	heldApplies = gate
}

// heldPublishes is HoldPublishesForTest's gate; nil in production.
var heldPublishes func(node string, dbID uint64, to int64)

// HoldPublishesForTest makes every node opened from now on in this process call gate with its id, the
// database and the schema version before its schema publisher publishes that version (nil removes it
// for later opens; a node keeps the gate it opened with). A gate that blocks leaves the node with the
// bump applied and not published, the second window of BUG-1186, on a real server node that has no
// ClusterOptions to set. Public because the servers that use it are opened in other packages.
func HoldPublishesForTest(gate func(node string, dbID uint64, to int64)) {
	heldPublishes = gate
}

// composePublishHold is the hook a node hands its schema publisher: the node's own
// ClusterOptions.BeforePublish, then HoldPublishesForTest's gate for node id. Nil, as in production,
// when neither is set.
func composePublishHold(own func(dbID uint64, to int64), id string) func(dbID uint64, to int64) {
	held := heldPublishes
	switch {
	case held == nil:
		return own
	case own == nil:
		return func(dbID uint64, to int64) { held(id, dbID, to) }
	}
	return func(dbID uint64, to int64) {
		own(dbID, to)
		held(id, dbID, to)
	}
}

func (n *Node) open(ctx context.Context) error {
	var err error
	// The peer network comes first: the caller bound the internode listener before OpenNode, and a
	// peer that dials it while the store opens is answered "still opening; retry shortly" by the
	// handlers' own guard, where it used to wait with no answer (BUG-0912). Raft listens on the
	// network's channel, so it must exist before openRaft.
	if n.cfg.Cluster != nil {
		if err := n.peerNet(); err != nil {
			return err
		}
		// Until Raft opens the TLS layer knows no key but this node's, so it takes any key: the
		// leader of a join, or of a restarted member, must reach the identity channel to be told
		// "still opening" (openingAnswer). Every channel's admission drops what it cannot verify.
		if bind := n.cl.opts.BindTrust; bind != nil {
			bind(func(string) (string, bool) { return "", false }, func(string) bool { return false }, func() bool { return true })
		}
	}
	if beforeStoreOpen != nil {
		beforeStoreOpen(n.cfg.Dir)
	}
	// The ring store opens with the vouched cut: it never holds a later commit without an earlier
	// one, and the boot scan below re-applies what the cut discarded (BUG-0827).
	// A store first start is refused when the node has run before (refuseEmptyStoreAfterEarlierLife).
	// The store key is asked for inside the open, after its refusals and before the marker or
	// Badger writes a file, so no key is created beside a store the open refused.
	storeDir := filepath.Join(n.cfg.Dir, "badger")
	member, lone := n.ringMemberKind()
	if n.kv, err = storage.OpenVouchedBadgerKVChecked(storeDir, storage.BadgerTuning{MemTableMB: n.cfg.MemTableMB, BlockCacheMB: n.cfg.BlockCacheMB, IndexCacheMB: n.cfg.IndexCacheMB, TableSync: n.cfg.TableSync}, func() ([]byte, error) { return n.ringStoreKey(storeDir) }, n.refuseEmptyStoreAfterEarlierLife); err != nil {
		// The store names the damage; what to do depends on whether this node is a cluster member.
		return fmt.Errorf("opening Badger in %s: %w", n.cfg.Dir, ringRefusalWithAdvice(err, n.cfg.Dir, member, lone, 0))
	}
	// The store's runtime refusals (a damaged read, a write stalled behind a damaged table) end in
	// this node's advice, not the legacy store's.
	n.kv.SetRepairAdvice(n.ringAdvice())
	// The cache and its observer are built in one place and before any other use of the store:
	// a cache the store does not tell of its commits serves stale documents.
	if n.cfg.DocumentCacheMB > 0 {
		n.docCache = newDocCache(int64(n.cfg.DocumentCacheMB) << 20)
		n.kv.SetCommitObserver(n.docCache)
	}
	// Opened at every boot, whether or not a memory database exists: a lazy open needs an error path
	// the router cannot return (cost statement).
	if n.mem, err = storage.OpenMemoryKV(storage.BadgerTuning{MemTableMB: n.cfg.MemTableMB}, int64(n.cfg.MemoryCapMB)<<20); err != nil {
		return fmt.Errorf("opening the memory store in %s: %w", n.cfg.Dir, err)
	}
	if n.docCache != nil {
		// A commit to the volatile store must reach the cache too, or a memory database's replaced
		// document is read stale.
		n.mem.SetCommitObserver(n.docCache)
	}
	n.stores = NewStoreSet(n.kv, n.mem)
	n.memGauge = n.mem
	if n.wal == nil { // the first-start check may have opened it already
		if err := n.openLog(); err != nil {
			return ringRefusalWithAdvice(err, n.cfg.Dir, member, lone, n.storeWitness())
		}
	}
	// Before wire: wire builds the advancers, and one built with no tracker would register nothing.
	n.floor = newLogFloor(n.wal)
	n.buffered = newBufferedWindow(n.logFor(), n.cfg.NodeID, n.databaseNameForReport, bufferedObservers{
		Flushed: n.cfg.BufferedFlushObserved, FlushFailed: n.cfg.BufferedFlushFailed,
		Capped: n.cfg.BufferedCapped, BarrierFsync: n.cfg.BufferedBarrierFsync, Unsynced: n.cfg.BufferedUnsynced,
	})
	if err := n.openRaft(); err != nil {
		return err
	}
	if n.cl != nil {
		// Before anything serves, so no join can interleave: a founder (a node with no seed list,
		// which is every zero-config server) that is the sole member and whose advertise changed since
		// its last start moves its own row and seat; any other member whose advertise changed is
		// told that it keeps its committed address.
		if err := n.updateOwnAddress(); err != nil {
			return err
		}
	}
	n.topology = NewClusterTopology(n.cfg.NodeID, n.raft)
	n.topology.bumps = n.bumps
	n.stores.Bind(n.topology.MemoryDatabase, n.topology.AnyMemory)
	if n.restarted, err = n.bootedBefore(); err != nil {
		return err
	}
	if err := n.wire(); err != nil {
		return err
	}
	from, highest, err := LoadLocalPairRecords(n.stores, n.pairs, n.cl != nil)
	if err != nil {
		return fmt.Errorf("loading the pair records: %w", err)
	}
	if err := n.forwardLogPastWitness(highest); err != nil {
		return err
	}
	if err := n.loadSeedRecords(); err != nil {
		return err
	}
	// The scan starts at or below every log record whose commit is above the cut: the marker's
	// floor covers the first writes of pairs no record's cursor covers. A pair record's cursor below
	// the log's first retained sequence is a quiet pair: nothing it owes is gone, so the scan starts
	// at that sequence. A marker floor below it is not: the log lacks records whose commits the
	// vouched cut may have discarded, and the open stays refused.
	first, err := n.wal.FirstSequenceChecked()
	if err != nil {
		return fmt.Errorf("reading the first sequence of the log before the boot replay: %w", err)
	}
	floor := n.kv.VouchedFloor()
	if n.lacksOwedRecords(floor, first, highest) {
		return &RingStoreRefusal{
			Err: fmt.Errorf("the store's sync marker says the log is needed from sequence %d, but the log's earliest retained entry is %d, so the "+
				"records between were removed and the commits they would replay may have been lost: %w", floor, first, storage.ErrBelowHorizon),
			Advice: ringDirAdvice(n.cfg.Dir, n.cfg.Cluster != nil),
		}
	}
	start := max(min(floor, from), first)
	// The boot hold is registered before the floor source is set, so no sync during the scan can
	// carry a floor above a record the boot still owes. LoadLocalPairRecords' synced rewrite
	// above ran with no source and kept the marker's floor.
	n.floor.holdBoot(start)
	n.kv.SetLogFloorSource(n.floor.sample)
	// Before anything can be acknowledged early: from here every store sync and every memtable flush makes
	// the log durable through the window's highest acknowledged entry first.
	n.kv.SetLogBarrier(n.buffered.barrier)
	if report := n.kv.VouchedOpenReport(); report.DiscardedCommits > 0 {
		slog.Info(fmt.Sprintf("store: discarded %d commits above the sync marker (version %d) and kept everything through %d; "+
			"%d log(s) truncated, %d removed. The node re-applies them from its log, starting at log sequence %d.",
			report.DiscardedCommits, report.Vouched, report.Kept, report.LogsTruncated, report.LogsRemoved, start))
	}
	if beforeTailScan != nil {
		beforeTailScan(n)
	}
	if start > first && n.topology.AnyMemory() {
		// One pass over the retained log below the scan, only on a node that has a memory database: its
		// pairs' records did not survive the restart.
		if err := n.tail.RaiseMemoryPositions(first, start, n.topology.MemoryDatabase); err != nil {
			return ringRefusalWithAdvice(err, n.cfg.Dir, member, lone, n.storeWitness())
		}
	}
	waiting := newReplayDeferrals(nil, n.own.Defer)
	scanStarted := time.Now()
	err = n.tail.ScanBoot(ctx, start, horizonOf(start, first), waiting)
	if err != nil {
		// A refused record names the damage or the build; the advice is this node's to add.
		return ringRefusalWithAdvice(err, n.cfg.Dir, member, lone, n.storeWitness())
	}
	waitingPairs, lowestWaiting, _ := waiting.stopped()
	logBootReplay(waiting.reappliedCount(), time.Since(scanStarted), len(waitingPairs))
	if len(waitingPairs) > 0 {
		n.floor.raiseBoot(lowestWaiting)
	} else {
		n.floor.releaseBoot()
	}
	// One store sync, so the replayed tail is vouched and a second kill does not replay it again;
	// it also gives a store whose floor the log's tail fell below a real floor.
	if err := n.kv.Sync(); err != nil {
		return fmt.Errorf("syncing the node store after the boot replay: %w", err)
	}
	n.logRetentionAtBoot()
	// Built before the sweep starts; it reads no file here, so a refused open has touched neither the
	// sentinel nor the status file.
	n.cut = newLogCutter(n)
	// The sweep starts last: the pairs are loaded and replayed, so a note replayed from the
	// Raft log finds them and the dedupe sweep judges entries against a loaded ordinal, and
	// it runs on its own context so a short-lived ctx cannot stop it. The retention ticker
	// is the sweep's only tick; it is one timer per node, not a goroutine.
	n.retire.setOnSwept(n.dropper.finishSwept)
	n.retention = time.NewTicker(n.cfg.RetentionCheck)
	n.retire.Start(context.Background(), RetireDeps{
		KV: n.stores, Pairs: n.pairs, Declarations: n.fetcher, BucketName: n.fetcher.readName,
		Published: n.topology.Published, KeysPerSecond: n.cfg.ReclaimKeysPerSecond,
		Tick: n.retention.C, TickInterval: n.cfg.RetentionCheck, Dedupe: n.dedupe, Expiry: n.expiry, Budget: n.reclaim,
		LogCut: n.cut.tick,
		OnError: func(err error) {
			if n.cl != nil {
				n.cl.report(err)
			}
		},
	})
	if n.cl != nil {
		n.startCluster()
	}
	if len(waitingPairs) > 0 {
		n.startBootReplay(waitingPairs, lowestWaiting)
	}
	return nil
}

// maxWitnessFastForward is the most sequences the boot witness may move the log past: more
// than any lost log tail can explain, so the store and the log disagree and a fast-forward
// toward sequence exhaustion would be a guess.
const maxWitnessFastForward uint64 = 1 << 32

// forwardLogPastWitness moves the log past the last sequence the node's store recorded at its
// last sync: W is the marker's floor minus one or the highest pair-record cursor
// LoadLocalPairRecords folded, whichever is higher, and a log ending below W passes over the
// gap with WAL.FastForward before anything can append. A witness more than
// maxWitnessFastForward above the log's end refuses the start instead: the two disagree by
// more than any lost tail explains, so one of them is damaged. It runs after
// LoadLocalPairRecords and before the boot scan, with no appender started yet.
func (n *Node) forwardLogPastWitness(highestCursor uint64) error {
	witness := highestCursor
	if floor := n.kv.VouchedFloor(); floor > 0 {
		witness = max(witness, floor-1)
	}
	last := n.wal.LastSequence()
	if witness <= last {
		return nil
	}
	if witness-last > maxWitnessFastForward {
		return &RingStoreRefusal{
			Err: fmt.Errorf("the log in %s ends at sequence %d, but this node's store recorded log sequence %d, %d sequences above the log's end: "+
				"more than any lost log tail can explain, so one of the log and the store is damaged, and moving the log past that gap would push it "+
				"toward sequence exhaustion", n.cfg.Dir, last, witness, witness-last),
			Advice: storeAdvice(n.cfg.Dir, n.cfg.Cluster != nil),
		}
	}
	moved, err := n.wal.FastForward(witness)
	if err != nil {
		return fmt.Errorf("moving the log past the sequence this node's store recorded (%d): %w", witness, err)
	}
	if moved {
		slog.Warn(fmt.Sprintf("the log ends at sequence %d but this node's store recorded log sequence %d; sequences %d to %d are passed over so none is given to a different write",
			last, witness, last+1, witness))
	}
	return nil
}

// lacksOwedRecords reports whether the log, whose first retained sequence is first, no longer holds
// records the store's marker says it needs from floor on. When the log lost every entry and passed
// over an overestimate of where it ended (WAL.GivenBelowGuessedEnd), the numbers between floor and
// first are mostly ones it never gave, and only a sequence it is known to have given, by its chain file
// or by a pair record's cursor (highestCursor), shows a record that is owed (BUG-1281). A tail
// written after the store's last sync and lost with the log is not seen here, as it is not when the
// open cuts a torn tail behind entries it keeps.
func (n *Node) lacksOwedRecords(floor, first, highestCursor uint64) bool {
	if floor >= first {
		return false
	}
	given, lost := n.wal.GivenBelowGuessedEnd(first)
	return !lost || floor <= max(given, highestCursor)
}

// storeWitness is the last sequence the node's store recorded at its last sync:
// the sync marker's floor minus one, or 0 before the store is open or when the
// marker's floor is 0.
func (n *Node) storeWitness() uint64 {
	if n.kv == nil {
		return 0
	}
	if floor := n.kv.VouchedFloor(); floor > 0 {
		return floor - 1
	}
	return 0
}

// openLog opens the node's log, sealed under the keys AtRest hands it when the node seals.
// On Linux it creates <ring>/wal (0700), takes the exclusive log directory lock, and
// releases it on every failed open; the lock is kept on the Node and released after the
// log closes.
func (n *Node) openLog() error {
	logDir := filepath.Join(n.cfg.Dir, "wal")
	if err := os.MkdirAll(logDir, 0o700); err != nil {
		return fmt.Errorf("creating the log directory %s: %w", logDir, err)
	}
	logKeys, err := n.ringLogKeys(logDir)
	if err != nil {
		return err
	}
	var release func()
	if runtime.GOOS == "linux" {
		var held bool
		release, held, err = storage.LockLogDirectory(logDir)
		if err != nil {
			return fmt.Errorf("locking the log directory %s: %w", logDir, err)
		}
		if held {
			return fmt.Errorf("the log directory %s is locked by another hoardDB process: a running node, or a hoarddb-server -repair-log run on this data directory. Stop that node, or wait for the repair to exit, then start this node again", logDir)
		}
	}
	wal, err := storage.OpenWALWithOptions(logDir, logKeys, storage.WALOptions{
		Preallocate: n.cfg.WALPreallocate,
		HoldFormat2: n.format.holdsLogFormat2(),
	})
	if err != nil {
		if release != nil {
			release()
		}
		return fmt.Errorf("opening the log in %s: %w", n.cfg.Dir, err)
	}
	n.wal = wal
	n.walLockRelease = release
	return nil
}

// refuseEmptyStoreAfterEarlierLife is the store's first-start check: it runs when the store holds no data file.
// Every start of this build opens the store, writing its marker, before the log and the Raft are created, so a
// Raft that holds state or a log that holds records beside an empty store means the store was moved aside or
// deleted. The incarnation record is not a signal: nextIncarnation writes it before the store opens, so a crash
// inside a real first start leaves it. The Raft is read before it is opened (cluster.RaftStateOnDisk); the log
// is opened here when it exists and kept for the open.
//
// A cluster member is refused: it cannot tell its seeded pairs, which never passed through the
// log, from the log-borne ones. A single node is never seeded and no automatic cut shortens its log unless a log policy is set (a log cut by hand, a pass of the log policy or a later cut leaves a first sequence above 1, which this refuses), so it
// rebuilds the store by the boot replay when its Raft state is there and its log begins at sequence
// 1, and is refused when it does not, or when its log is missing or empty while its Raft holds a
// database. It runs only when the store is
// empty: O(1) per start.
func (n *Node) refuseEmptyStoreAfterEarlierLife() error {
	raftState, err := cluster.RaftStateOnDisk(n.cfg.Dir)
	if err != nil {
		return fmt.Errorf("checking for an earlier run before starting an empty node store: %w", err)
	}
	var lastLog uint64
	if _, err := os.Stat(filepath.Join(n.cfg.Dir, "wal")); err == nil {
		if err := n.openLog(); err != nil {
			return &logBesideEmptyStoreError{err: err}
		}
		lastLog = n.wal.LastSequence()
	} else if !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("checking for an earlier run before starting an empty node store: %w", err)
	}
	if !raftState && lastLog == 0 {
		return nil
	}
	store := filepath.Join(n.cfg.Dir, "badger")
	member := n.cfg.Cluster != nil
	if member {
		return &RingStoreRefusal{
			Err:    &EmptyStoreAfterEarlierLifeError{Store: store, RaftState: raftState, LastLog: lastLog},
			Advice: ClusterMemberRingAdvice(n.cfg.Dir),
		}
	}
	if raftState && lastLog == 0 {
		// The log is absent or empty. A node that declared a database has lost the writes the log
		// held, and a rebuild from nothing would open as an empty store; one that never declared
		// one has nothing to lose.
		declared, err := cluster.RaftHoldsDatabase(n.cfg.Dir)
		if err != nil {
			return fmt.Errorf("checking the raft state for a database before starting an empty node store: %w", err)
		}
		if declared {
			return &RingStoreRefusal{
				Err:    &EmptyStoreAfterEarlierLifeError{Store: store, RaftState: true, LogMissing: true},
				Advice: singleNodeKeepAdvice(n.cfg.Dir),
			}
		}
		return nil
	}
	if lastLog > 0 && !raftState {
		return &RingStoreRefusal{
			Err:    &EmptyStoreAfterEarlierLifeError{Store: store, LastLog: lastLog, NoRaft: true},
			Advice: singleNodeKeepAdvice(n.cfg.Dir),
		}
	}
	if lastLog > 0 {
		first, err := n.wal.FirstSequence()
		if err != nil {
			return fmt.Errorf("reading the first sequence of the log before rebuilding the node store: %w", err)
		}
		if first != 1 {
			return &RingStoreRefusal{
				Err:    &EmptyStoreAfterEarlierLifeError{Store: store, RaftState: raftState, LastLog: lastLog, LogFirst: first},
				Advice: singleNodeKeepAdvice(n.cfg.Dir),
			}
		}
	}
	slog.Warn(fmt.Sprintf("the node store %s held no data file, and this node is not a member of a cluster: its log holds "+
		"every write from sequence 1 through %d, so the store is rebuilt from the log on this start", store, lastLog))
	return nil
}

// The pace of the boot-replay retry: it starts at the minimum, doubles after every pass that
// leaves a pair waiting, and stops at the maximum. A change of the committed state_seq, which is
// when a declaration can become readable, retries at once. Variables so a test can pace it.
var (
	bootReplayMin = 200 * time.Millisecond
	bootReplayMax = 5 * time.Second
	// bootReplayReportEvery is how often the same failure is reported again.
	bootReplayReportEvery = time.Minute
	// bootReplayPass, when set, runs at the start of every pass of the retry: the seam a test
	// uses to count the passes or to hold one. Nil in production.
	bootReplayPass func()
)

// startBootReplay finishes, in the background, the replay of the pairs whose boot replay stopped
// at a record that needs a declaration (BUG-0760). A restart replays the log before the node has
// the committed state, and a declaration is read from the ring through that state, so it
// cannot be read yet. Option (b) of the bug: the open returns, each pair stays fenced
// (flagReplayNeeded: no read, no ordered write, no copy apply) and this goroutine rescans from
// the lowest cursor a pair stopped at, through the boot form of the scan, so a pair that still
// cannot replay stops again by itself and never holds another: every pair a pass no longer stops
// is released in that pass. Rescanning from the lowest cursor re-reads records of other
// pairs, which their applied position skips.
//
// What each permanent failure does:
//   - a declaration slot with no live owner: the pair stops again each pass, stays fenced and
//     is retried at the capped pace; it serves nothing, which loses nothing;
//   - a bucket that reads as not found: not a drop, because the owner answers from its raw Badger
//     (it may be seeding, catching up, or stopped in this very replay). The pair stops and
//     retries. Only a dropping declaration, or the 'b' record the drop's bump wrote, makes the
//     record an empty write, and then the pair is applied past it and released;
//   - a pair that is not ready (the reconciler retired it): it stays stopped and fenced, and the
//     retire gate passes nothing for it while it is deferred, because its fence lags its log
//     (a record acknowledged degraded may sit only in this node's log). Stuck, not lost.
//
// The alternatives were worse. Reading the declaration from the local Badger (a) needs the
// database's name to find the slot, and the name is in the committed state too; and the
// declaration slot may be owned by another node. Moving the whole scan after the first commit
// index (c) would change the order the retire sweep and the appended-sequence rule rely on.
// logBootReplay writes the INFO line a boot replay pass ends with: the records re-applied, the
// seconds, and the pairs still waiting for a declaration, if any.
func logBootReplay(reapplied int, took time.Duration, waiting int) {
	line := fmt.Sprintf("store: the boot replay re-applied %d records in %.3f s", reapplied, took.Seconds())
	if waiting > 0 {
		line += fmt.Sprintf("; %d pairs refuse reads and writes until their replay finishes", waiting)
	}
	slog.Info(line + ".")
}

func (n *Node) startBootReplay(waiting map[pairKey]struct{}, lowest uint64) {
	ctx, cancel := context.WithCancel(context.Background())
	n.bootReplayStop = cancel
	n.bootReplayDone = make(chan struct{})
	go func() {
		defer close(n.bootReplayDone)
		pace, lastText, lastReport := bootReplayMin, "", time.Time{}
		var earlyWake time.Time // when a state change last cut a wait short
		report := func(err error) {
			if n.cl == nil || err == nil {
				return
			}
			if text := err.Error(); text != lastText || time.Since(lastReport) >= bootReplayReportEvery {
				lastText, lastReport = text, time.Now()
				n.cl.report(fmt.Errorf("finishing the replay of the log tail (retrying): %w. Nothing is lost: the pair serves nothing until the replay finishes, and the replay retries by itself every few seconds, so a restart of this node does not make it finish sooner. Check that the node that owns the database's declaration is up ('nodes' lists the members) and that this node has applied the cluster state", err))
			}
		}
		for {
			if bootReplayPass != nil {
				bootReplayPass()
			}
			seq := n.stateSeq()
			pass := newReplayDeferrals(waiting, n.own.Defer)
			passStarted := time.Now()
			err := n.tail.ScanBoot(ctx, lowest, 0, pass)
			if ctx.Err() != nil {
				return
			}
			if err == nil {
				stillWaiting, stillLowest, cause := pass.stopped()
				logBootReplay(pass.reappliedCount(), time.Since(passStarted), len(stillWaiting))
				released := 0
				for key := range waiting {
					if _, stuck := stillWaiting[key]; !stuck {
						n.own.Release(key.slot, key.db)
						released++
					}
				}
				if len(stillWaiting) == 0 {
					// No pair waits: the boot hold ends, and one store sync vouches the replayed
					// tail so a second kill does not defer these pairs again. The node keeps
					// serving if it fails.
					n.floor.releaseBoot()
					if err := n.kv.Sync(); err != nil && n.cl != nil {
						n.cl.report(fmt.Errorf("syncing the node store after the boot replay released its last pair: %w", err))
					}
					return
				}
				n.floor.raiseBoot(stillLowest)
				if released > 0 {
					pace = bootReplayMin
				}
				waiting, lowest = stillWaiting, stillLowest
				report(cause)
			} else {
				report(err)
			}
			if !n.waitBootReplay(ctx, pace, seq, &earlyWake) {
				return
			}
			pace = min(pace*2, bootReplayMax)
		}
	}()
}

// stateSeq is the committed state_seq this node has applied, 0 before any.
func (n *Node) stateSeq() int64 {
	if n.raft == nil {
		return 0
	}
	return n.raft.StateSeq()
}

// waitBootReplay waits up to pace, and returns early when the committed state moved past seq.
// It reports false when ctx ended.
// A state change cuts the wait short at most once per pace, so a cluster that changes state
// all the time cannot make a stuck pair rescan the tail at the rate of the changes.
func (n *Node) waitBootReplay(ctx context.Context, pace time.Duration, seq int64, earlyWake *time.Time) bool {
	timer := time.NewTimer(pace)
	defer timer.Stop()
	poll := time.NewTicker(bootReplayPoll)
	defer poll.Stop()
	for {
		select {
		case <-ctx.Done():
			return false
		case <-timer.C:
			return true
		case <-poll.C:
			if n.stateSeq() != seq && time.Since(*earlyWake) >= pace {
				*earlyWake = time.Now()
				return true
			}
		}
	}
}

// bootReplayPoll is how often the wait reads state_seq: one atomic-sized read, not a scan.
const bootReplayPoll = 25 * time.Millisecond

// raftTimings are the Raft library's heartbeat, election and leader-lease timers as these
// options set them: config.DefaultClusterConfig's, each replaced by the value the caller set, so
// the documented default is the one a node whose operator sets nothing runs.
func (o *ClusterOptions) raftTimings() (heartbeat, election, lease time.Duration) {
	heartbeat, election, lease = defaultRaftTimings()
	if o.RaftHeartbeat > 0 {
		heartbeat = o.RaftHeartbeat
	}
	if o.RaftElection > 0 {
		election = o.RaftElection
	}
	if o.RaftLease > 0 {
		lease = o.RaftLease
	}
	return heartbeat, election, lease
}

// defaultRaftTimings are config.DefaultClusterConfig's three Raft timers, the one source of the
// defaults.
func defaultRaftTimings() (heartbeat, election, lease time.Duration) {
	def := config.DefaultClusterConfig()
	return time.Duration(def.RaftHeartbeatMS) * time.Millisecond, time.Duration(def.RaftElectionMS) * time.Millisecond,
		time.Duration(def.RaftLeaderLeaseMS) * time.Millisecond
}

// raiseFormat is the Raft's RaiseFormat: it raises the FORMAT marker and, once the marker is durable at
// a format release 1.3 refuses, lets the log write checksummed segment headers. The log was opened
// before the Raft, and releasing the hold does no I/O, so the apply does not wait on the log.
func (n *Node) raiseFormat(version uint8) error {
	if err := raiseRingFormat(n.cfg.Dir, n.format, version); err != nil {
		return err
	}
	if !n.format.holdsLogFormat2() {
		n.wal.ReleaseFormat2Hold()
	}
	return nil
}

func (n *Node) openRaft() error {
	nodeKey := n.cfg.NodeKey
	if nodeKey == nil {
		if n.cl != nil && !n.cl.opts.InsecureTestOnly {
			return errors.New("a networked node needs NodeConfig.NodeKey, its own ed25519 key: the cluster commits its public half, and every peer verifies this node's connections against it. Pass the key of the node's serving certificate")
		}
		var err error
		if _, nodeKey, err = ed25519.GenerateKey(entropy.Reader); err != nil {
			return fmt.Errorf("minting a key for a node opened without one: %w", err)
		}
	}
	heartbeat, election, lease := defaultRaftTimings()
	raftConfig := cluster.RaftConfig{
		HeartbeatTimeout: heartbeat, ElectionTimeout: election, LeaderLease: lease,
		NodeID: n.cfg.NodeID, Dir: n.cfg.Dir, Incarnation: n.incarnation, Bootstrap: true, Member: n.cfg.Cluster != nil, NodeKey: nodeKey, Anchor: n.cfg.Anchor,
		Schema:      schemaPublisher{bumps: n.bumps, pairs: n.pairs, retire: n.retire, before: composePublishHold(n.cl.beforePublish(), n.cfg.NodeID)},
		RaiseFormat: n.raiseFormat,
	}
	var listener net.Listener
	if n.cl != nil {
		listener = n.cl.net.RaftListener()
		raftConfig.Dial = n.cl.net.DialRaft
		raftConfig.DataAddr = n.dataAddr()
		// Only a networked node publishes one: a one-voter node has no peers and no real data address,
		// and the cluster refuses a client address on any other host than the data address.
		raftConfig.ClientAddr = n.cfg.ClientAddr
		if raftConfig.ClientAddr != "" {
			if err := cluster.ValidateClientAddr(raftConfig.ClientAddr, raftConfig.DataAddr); err != nil {
				return fmt.Errorf("the client address from tcp.advertise (or tcp.listen) does not fit this node's address %q (cluster.advertise, else cluster.listen): %w. "+
					"Set tcp.advertise to a host:port on that same host, or change cluster.advertise to match", raftConfig.DataAddr, err)
			}
		}
		raftConfig.Bootstrap = !n.cl.opts.Join
		raftConfig.OnApply = n.cl.onApply
		raftConfig.ApplyGate = composeApplyGate(n.cl.opts.ApplyGate, n.cfg.NodeID)
		raftConfig.VerifyKeys = !n.cl.opts.InsecureTestOnly
		raftConfig.ClusterIdentity, raftConfig.OnBound = n.cl.opts.ClusterIdentity, n.cl.opts.OnBound
		raftConfig.AskVoteSignature = n.askVoteSignature
		raftConfig.BeforeRegisterMember = n.cl.opts.BeforeJoinerRegistration
		raftConfig.StateRange = n.cl.opts.StateRange
		raftConfig.Limits = n.cl.opts.Limits.raft()
		raftConfig.Logger = n.cl.opts.RaftLogger
		raftConfig.HeartbeatTimeout, raftConfig.ElectionTimeout, raftConfig.LeaderLease = n.cl.opts.raftTimings()
	} else {
		var err error
		if listener, err = net.Listen("tcp", "127.0.0.1:0"); err != nil {
			return fmt.Errorf("listening for the cluster channel: %w", err)
		}
		raftConfig.DataAddr = listener.Addr().String()
	}
	raftConfig.Listener = listener
	var err error
	raft, err := cluster.OpenRaft(raftConfig)
	n.raft = raft
	if n.cl != nil && err == nil {
		n.cl.rf.Store(raft)
		if bind := n.cl.opts.BindTrust; bind != nil {
			bind(raft.KeyOf, raft.KnownKey, raft.Receptive)
		}
	}
	if err != nil {
		return errors.Join(fmt.Errorf("opening the cluster state in %s: %w", n.cfg.Dir, err), listener.Close())
	}
	return nil
}

// wire builds the owner and read paths over the opened stores. Nothing here holds
// anything per bucket.
func (n *Node) wire() error {
	window := machine.WindowConfig{Window: n.cfg.DedupeWindow, MaxResult: maxResultBytes}
	n.dedupe = NewDedupeSweeper(n.stores, n.pairs, window)
	n.dedupe.advice = n.ringAdvice()
	n.pairs.OnDrop(func(slot uint16, db uint64) {
		n.dedupe.Forget(slot, db)
		n.own.Forget(slot, db) // n.own is set below; a pair is dropped only by a reconcile pass, after wire (BUG-0974)
	})
	n.expiry = NewExpirySweeper(n.stores, n, nil).WithPairLock(heldPairLock(n.pairs)).WithExpiryTable(n.expiryTable)
	applier := NewDocumentApplier(n.stores, nil).WithFieldEngines(declaredEngines{node: n}).WithResultCap(maxResultBytes)
	if n.cl != nil {
		// The one live-write budget of the node, from replication.seed_buffer_bytes. Every pull
		// in flight divides it (seedBuffers.Begin), so a seeding pair's frames wait here for
		// the drain instead of being lost to the owner's retry alone.
		n.buffers = newSeedBuffers(n.cl.opts.Seed.withDefaults().BufferBytes)
	}
	peers, err := n.peers(applier, window)
	if err != nil {
		return err
	}
	n.writes = peers.writes
	handoffCfg := HandoffConfig{
		Self: n.cfg.NodeID, Pairs: n.pairs, Link: peers.link, CatchUp: peers.catchUp, Drain: peers.drain, Clock: bootclock.New(), Restarted: n.restarted, Opened: n.tailOpened,
		Deferred: n.pairDeferred, Ready: n.handoffReady(), Barrier: n.buffered.barrier, ClusterVersion: n.raft.ClusterVersion,
	}
	if n.cl != nil {
		handoffCfg.Wake = n.cl.signal
	}
	n.handoff = NewHandoff(handoffCfg)
	if n.cl != nil {
		n.cl.super.attachHoldFacts()
	}
	topology := WithHandoffTarget(n.topology, n.handoff)
	n.fetcher = NewFetcher(FetcherConfig{
		Topology: topology, Reader: peers.decls,
		DatabaseName: n.topology.DatabaseName, Published: n.topology.Published,
		Vouching: func() bool {
			return cluster.RequireFeature(n.raft.ClusterVersion(), cluster.FeatureVouchedDeclarationRead) == nil
		},
		Cache: machine.CacheConfig{MaxEntries: 4096, MaxBytes: 64 << 20, MaxDeclBytes: 4 << 20},
	})
	n.schema = NewCacheSchema(n.fetcher)
	schema := n.schema
	lease := peers.lease
	n.lease = lease
	n.live = nodeLive{node: n, clock: bootclock.New(), wall: wallClock}
	n.writer = NewWriter(WriterConfig{
		Topology: topology, Pairs: n.pairs, Log: n.logFor(), KV: n.stores, Applier: applier, Clock: bootclock.New(), Wall: wallClock,
		Lease: lease, Dedupe: NewKVDedupeReader(n.stores), Schema: schema, Replication: peers.replication, MemoryGauge: func() MemoryGauge { return n.memGauge },
		ClusterVersion: n.raft.ClusterVersion,
		WCTimeout:      n.wcTimeout(), StopDrain: n.stopDrain(), DedupeWindow: window, NotReady: peers.notReady, Advancer: peers.advancer, Settled: n.handoffApplied,
		GuardObserved: n.cfg.GuardObserved, DrainObserved: n.cfg.DrainObserved, StoreManyObserved: n.cfg.StoreManyObserved, Floor: n.floor,
		Buffered: n.buffered,
	})
	gate := NewReadGate(ReadGateConfig{
		Topology: topology, Pairs: n.pairs, Clock: bootclock.New(), Wall: wallClock, Lease: lease, Schema: schema, Slots: peers.slots, Settled: n.handoffApplied,
		Undecided: n.undecidedCause, Demand: n.handoff.Demand,
	})
	n.readGate = gate
	n.reader = NewReader(ReaderConfig{
		Gate: gate, KV: n.stores, Holder: n.handoff, PeerReachable: peers.reachable,
		Forward: peers.reads, Self: n.cfg.NodeID, NearestMaxElements: n.cfg.NearestMaxElements,
		StaleReads: n.topology.StaleReads, CorruptKeyAdvice: n.ringAdvice(), DocCache: n.docCache,
		Pins: n.dumpPins,
	})
	n.scanner = NewSlotScanner(SlotScannerConfig{KV: n.stores, Topology: topology, Schema: schema, Gate: gate, CorruptKeyAdvice: n.ringAdvice(), CatchUp: n.scanCatchUp, Pins: n.dumpPins})
	n.own = NewRestartedPairOwnership(n.pairs, PairOwnershipConfig{Restarted: n.restarted, Hold: n.holdRestarted, Settled: n.handoffSettled})
	n.tail = NewTailScanner(n.wal, n.writer, func(slot uint16, db uint64) cluster.Position {
		return n.pairs.Snapshot(slot, db).AppliedPos
	})
	sender := nodeSender{node: n}
	n.coord = NewCoordinator(CoordinatorConfig{Sender: sender})
	n.creator = NewCreateBucket(CreateBucketConfig{
		Sender: sender, Declarations: n.fetcher, Topology: topology,
		DatabaseName: n.topology.DatabaseName, Published: n.topology.Published,
	})
	n.dropper = n.newDropper()
	n.alterer = NewAlterBucket(AlterBucketConfig{
		Sender: sender, Declarations: n.fetcher, Topology: topology, DatabaseName: n.topology.DatabaseName,
		Committed: n.committedSchema, Published: n.topology.Published, Bumper: n, Queue: &AlterQueue{}, AwaitState: n.awaitClusterState,
	})
	return nil
}

// newDropper builds a DropBucket over the node's own collaborators.
func (n *Node) newDropper() *DropBucket {
	return NewDropBucket(DropBucketConfig{
		Sender: nodeSender{node: n}, Declarations: n.fetcher, Topology: n.topology, DatabaseName: n.topology.DatabaseName,
		BucketName: n.fetcher.readName, Committed: n.committedSchema, Published: n.topology.Published, Bumper: n, Sweeper: n.retire, ReverseState: n.fetcher.readReverse, AwaitState: n.awaitClusterState,
	})
}

// DropBucket drops bucket name of database db and its documents: a dropping marker, one bump,
// a sweep of every held pair, then the declaration and the reverse-index document. It is safe
// to repeat; a repeat of an interrupted drop finishes it.
func (n *Node) DropBucket(ctx context.Context, db, name string) error {
	dbID, err := n.database(ctx, db)
	if err != nil {
		return err
	}
	if err := n.dropper.Run(ctx, dbID, name); err != nil {
		return fmt.Errorf("dropping bucket %q in database %q: %w", name, db, err)
	}
	return nil
}

// StartDropBucket drops bucket name of database db without waiting for its documents: the bucket
// is dropping and fenced when it returns, and the node deletes the documents in the background and
// then frees the name. It returns the bucket's id.
func (n *Node) StartDropBucket(ctx context.Context, db, name string) (uint64, error) {
	return n.StartDropBucketExpecting(ctx, db, name, 0)
}

// StartDropBucketExpecting is StartDropBucket for a caller that knows the id of the bucket it
// means; a bucket with another id is refused and left alone. Zero means any.
func (n *Node) StartDropBucketExpecting(ctx context.Context, db, name string, expect uint64) (uint64, error) {
	dbID, err := n.database(ctx, db)
	if err != nil {
		return 0, err
	}
	id, err := n.dropper.StartExpecting(ctx, dbID, name, expect)
	if err != nil {
		return 0, fmt.Errorf("dropping bucket %q in database %q: %w", name, db, err)
	}
	return id, nil
}

// committedSchema is the database's committed schema_version, read from the committed state
// and not from the view of the last refresh.
func (n *Node) committedSchema(dbID uint64) int64 {
	n.topology.Refresh()
	return n.topology.CommittedSchema(dbID)
}

// schemaPublisher is the node's cluster.SchemaPublisher: a bump is published over the pairs
// this node holds.
type schemaPublisher struct {
	bumps  *cluster.BumpApplier
	pairs  *cluster.PairSet
	retire *RetireSweep
	// before is ClusterOptions.BeforePublish: nil in production.
	before func(dbID uint64, to int64)
}

// Stage implements cluster.SchemaPublisher.
func (p schemaPublisher) Stage(dbID uint64, version int64) { p.bumps.Stage(dbID, version) }

// Publish implements cluster.SchemaPublisher.
func (p schemaPublisher) Publish(dbID uint64, to int64) {
	if p.before != nil {
		p.before(dbID, to)
	}
	p.bumps.Apply(dbID, to, p.pairs)
}

// Forget implements cluster.SchemaPublisher.
func (p schemaPublisher) Forget(dbID uint64) { p.bumps.Forget(dbID) }

// Note implements cluster.SchemaPublisher.
func (p schemaPublisher) Note(dbID uint64, to int64, note cluster.BumpNote) {
	p.retire.Note(dbID, to, note)
}

// handoffSettled reports whether the Handoff has been fed the epoch the topology reports.
func (n *Node) handoffSettled() bool {
	return n.handoff == nil || n.handoff.Applied(n.topology.Committed())
}

// handoffApplied reports whether the Handoff has been fed committed. It is the gates' form
// of handoffSettled, for a caller that already read the epoch it judged ownership on.
func (n *Node) handoffApplied(committed uint64) bool {
	return n.handoff == nil || n.handoff.Applied(committed)
}

// nodeSender is the Sender every write of the node goes through: it makes the pair
// orderable, writes, parks a write that meets a barrier or restart hold until the hold ends, and
// recovers the pair when the apply failed after the append.
type nodeSender struct{ node *Node }

// Write implements Sender.
func (s nodeSender) Write(ctx context.Context, req WriteRequest) (WriteAnswer, error) {
	// Every write of the node passes here, before a slot is held or a position taken, so one
	// bound covers insert, upsert, update, verbs and batches: an operation over the peer message
	// bound can be neither forwarded nor replicated (BUG-0946).
	if size := opPayloadBytes(req.Op); size > maxDocumentBytes {
		return WriteAnswer{}, writeTooLarge(size)
	}
	// A write the owner refused as a race with a membership change is sent again whole, holds
	// included, so the owner is chosen again from the table as it is by then (BUG-1028).
	return resendRacedForward(ctx, func() (WriteAnswer, error) { return s.writeAndWaitForHolds(ctx, req) })
}

// writeAndWaitForHolds is one pass of Write after the size bound: the write here, and the wait in
// any hold it meets. A refusal of the owner that may be a race comes out marked (racedForward).
func (s nodeSender) writeAndWaitForHolds(ctx context.Context, req WriteRequest) (WriteAnswer, error) {
	n := s.node
	answer, err := s.writeHere(ctx, req)
	if err != nil || !answer.Held || n.handoff == nil {
		return answer, err
	}
	// A write that meets an open hold waits in it (BUG-0988): answered Held, a create bucket's
	// fresh pair or a client's first touch after a restart was refused although the hold ends by
	// itself. One budget covers every wait of this call: the caller's deadline, or
	// defaultHeldWriteBudget when it set none.
	deadline := time.Now().Add(defaultHeldWriteBudget)
	if req.Deadline > 0 {
		deadline = time.Now().Add(req.Deadline)
	}
	if ctxDeadline, bounded := ctx.Deadline(); bounded && ctxDeadline.Before(deadline) {
		deadline = ctxDeadline
	}
	endedRetried := false
	for answer.Held {
		if n.beforeHoldWrite != nil {
			n.beforeHoldWrite()
		}
		release, parked, noHold, err := n.handoff.holdWrite(ctx, HeldRequest{
			Slot: req.Slot, DB: req.DBID, RequestID: req.RequestID, Deadline: max(time.Until(deadline), time.Nanosecond),
		})
		if err != nil {
			return WriteAnswer{}, fmt.Errorf("holding the write to slot %d of database %d: %w", req.Slot, req.DBID, err)
		}
		if !parked && strings.HasPrefix(answer.HoldCause, restartUndecidedPrefix) && n.waitOutUndecided(ctx, time.Until(deadline)) {
			// The undecided window of a restart opens no barrier to park on and ends by itself (BUG-1063).
			if answer, err = s.writeHere(ctx, req); err != nil {
				return answer, err
			}
			continue
		}
		if !parked && noHold && !endedRetried && n.barrierMayHaveEnded(req.Slot, req.DBID) {
			// The barrier the Held answer named ended between that answer and HoldWrite (BUG-1170).
			// One more pass, whatever cause the answer carried: it may be stale. A second Held with
			// no hold open falls through to the refusal below, so this never loops.
			endedRetried = true
			if answer, err = s.writeHere(ctx, req); err != nil {
				return answer, err
			}
			continue
		}
		if !parked {
			// No hold the Handoff could end is open (a replay, a lagging epoch, or the parked-write
			// bound): the Held answer and its cause stand, and the caller refuses with them.
			return answer, nil
		}
		if req.Deadline > 0 {
			req.Deadline = max(time.Until(deadline), time.Nanosecond)
		}
		if !release.Local {
			// The request id is unchanged, so the owner dedupes a resend of this write.
			if n.writes == nil {
				return answer, nil
			}
			return n.forwardWrite(ctx, req)
		}
		// Re-entered from the top: the gates decide again, so the write is ordered only once the
		// barrier's flags are clear, and a dedupe entry a resend left answers it instead.
		if answer, err = s.writeHere(ctx, req); err != nil {
			return answer, err
		}
	}
	return answer, nil
}

// barrierMayHaveEnded says a Held answer on a pair with no open Handoff hold can be one whose
// barrier just ended. It cannot when a replay owns the pair (flagReplayNeeded: fenced until a
// replay, flagBootReplay: the boot replay waits for a declaration): nothing in the call ends
// those, so they are refused at once (BUG-1170).
func (n *Node) barrierMayHaveEnded(slot uint16, dbID uint64) bool {
	return n.pairs.Snapshot(slot, dbID).Flags&(flagReplayNeeded|flagBootReplay) == 0
}

// writeHere is one pass of a write through this node's write path: Held when the pair is held,
// with its cause.
func (s nodeSender) writeHere(ctx context.Context, req WriteRequest) (WriteAnswer, error) {
	n := s.node
	n.own.Acquire(req.Slot, req.DBID)
	answer, err := n.writer.Write(ctx, req)
	if err != nil {
		// A refused append fences the pair until its log is replayed; replaying now lets the next write reuse
		// the position instead of wedging. A pair that waits for its boot replay is not recovered here: that
		// goroutine owns it. Nor is one whose log was closed under the write: the node is closing, the pair
		// stays fenced and the next boot replays it, and a scan of the closed log would only join its own
		// failure into the client's error.
		if flags := n.pairs.Snapshot(req.Slot, req.DBID).Flags; flags&flagReplayNeeded != 0 && flags&flagBootReplay == 0 && !errors.Is(err, storage.ErrLogClosed) {
			if recoverErr := n.recoverPair(ctx, req.Slot, req.DBID); recoverErr != nil {
				return answer, errors.Join(err, fmt.Errorf("replaying the pair after the refused append failed too: %w", recoverErr))
			}
		}
		return answer, err
	}
	if answer.Forward && n.writes != nil {
		return n.forwardWrite(ctx, req)
	}
	if answer.Held {
		// A pair fenced for a replay that failed (a declaration that could not be read, BUG-0771)
		// is replayed again by the next write, not only by the write that failed: nothing else
		// retries it, and a pair that waits for its boot replay belongs to that goroutine.
		if flags := n.pairs.Snapshot(req.Slot, req.DBID).Flags; flags&flagReplayNeeded != 0 && flags&flagBootReplay == 0 {
			if recoverErr := n.recoverPair(ctx, req.Slot, req.DBID); recoverErr != nil {
				return answer, fmt.Errorf("the pair is fenced until its log is replayed and the replay failed again: %w. This write was not ordered, so nothing new was written; what the log already holds stays in it. The replay runs again on the next write", recoverErr)
			}
		}
		answer.HoldCause = n.handoff.HoldCause(req.Slot, req.DBID)
		if answer.HoldCause == "" && n.pairs.Snapshot(req.Slot, req.DBID).Flags&flagBootReplay != 0 {
			answer.HoldCause = bootReplayHoldCause
		}
		if answer.HoldCause == "" {
			if pair := n.pairs.Snapshot(req.Slot, req.DBID); pair.Flags&flagReplayed == 0 {
				answer.HoldCause = n.undecided()
				if answer.HoldCause == "" {
					noteNotReplayed(req.Slot, req.DBID, pair)
				}
			}
		}
	}
	if answer.ApplyFailure != nil {
		if recoverErr := n.recoverPair(ctx, req.Slot, req.DBID); recoverErr != nil {
			return answer, fmt.Errorf("the write is durable at %s and its apply failed (%v); replaying the pair failed too: %w", answer.Pos, answer.ApplyFailure, recoverErr)
		}
	}
	return answer, nil
}

// recoverPair replays the log from the pair's record after a failed apply, then lets the
// pair order again.
//
// A row 9 answers every pending write of the pair with an apply failure, up to pipelineCap of them, and
// each asks for this recovery: callers that arrive while a recovery of the pair is running wait for it
// and share its result instead of each scanning the whole tail. That is safe only because the recovery
// drains the pair before it reads where its scan ends (the log's synced sequence, read when the scan
// starts): every entry pending when the fence went up has popped by then, and a popped entry is either
// covered by that sequence or failed its own flush and was never claimed durable. No entry is pushed
// while the pair is fenced, so a joiner can never be owed a record above the scan's end. The recovery
// ends with Recovered, which lifts the fence for everyone who joined. A joiner answers with an error when
// its own ctx ends and leaves the flight to its leader.
func (n *Node) recoverPair(ctx context.Context, slot uint16, db uint64) error {
	return n.recovering.do(ctx, pairKey{slot, db}, func() error {
		n.pairs.Snapshot(slot, db) // drains the pair's pending list before the scan's end is read
		from, horizon, err := n.recoverFrom(slot, db)
		if err != nil {
			return err
		}
		if err := n.tail.ScanRecovering(ctx, from, horizon, pairKey{slot, db}); err != nil {
			return err
		}
		// A scan that returned cleanly can leave the owed record unapplied. The practical case is a pair
		// whose copy set no longer names this node: the advancer refuses the owed replay (errOwedNotHeld)
		// and Writer.replay skips that refusal so the scans of other pairs go on. The other is a last
		// appended position the scan finds no record at. The flag is cleared only by the replay that
		// created the record, so a flag still set means the write is not applied, and lifting the fence
		// would let the next write skip it (BUG-0809).
		if snap := n.pairs.Snapshot(slot, db); snap.Flags&flagFirstApplyFailed != 0 {
			return fmt.Errorf("slot %d db %d: the first write to the pair, at %s, is saved in this node's log but is not applied here. The usual cause is that this node holds no record of the pair and is no longer in its copy set, so it cannot apply the write; otherwise the replay did not find the write in the log. The pair stays fenced on this node so the write is never skipped. When this node left the copy set, the pair's writes belong to the nodes of its copy set: run 'status' to see which pairs each node holds",
				slot, db, cluster.Position{Epoch: snap.AppendedEpoch, Seq: snap.AppendedSeq})
		}
		n.own.Recovered(slot, db)
		// The replay moved the pair's TailCursor without queueing anything for the copies, and a lane
		// reads no further than what was queued (BUG-0865): queue the pair at its new tail, as a
		// restart or a takeover does, so a record that failed to apply here (a copy promoted before its
		// replay) does not wait for the pair's next write to reach the copies.
		if n.cl != nil {
			if owner, known := n.ownerOf(slot, db); known && owner == n.cfg.NodeID {
				n.cl.repl.ShipTail(slot, db)
			}
		}
		return nil
	})
}

// pairFlights runs one call of a function per pair at a time and hands its result to every caller
// that arrived while it ran.
type pairFlights struct {
	mu     sync.Mutex
	flying map[pairKey]*pairFlight
}

type pairFlight struct {
	done chan struct{}
	err  error
}

func (f *pairFlights) do(ctx context.Context, key pairKey, run func() error) error {
	f.mu.Lock()
	if flight, ok := f.flying[key]; ok {
		f.mu.Unlock()
		select {
		case <-flight.done:
			return flight.err
		case <-ctx.Done():
			// The flight goes on for its leader; this caller answers within its own deadline and the pair
			// stays fenced for the next write to recover.
			return fmt.Errorf("waiting for the replay of the pair that another write started: %w", ctx.Err())
		}
	}
	if f.flying == nil {
		f.flying = make(map[pairKey]*pairFlight)
	}
	flight := &pairFlight{done: make(chan struct{})}
	f.flying[key] = flight
	f.mu.Unlock()

	// Whatever run does, the flight ends: a panic is re-raised to this caller after joiners are released
	// with an error, so one panic cannot leave every later recovery of the pair waiting for ever.
	flight.err = errors.New("the replay of the pair that another write started did not finish")
	defer func() {
		f.mu.Lock()
		delete(f.flying, key)
		f.mu.Unlock()
		close(flight.done)
	}()
	flight.err = run()
	return flight.err
}

// recoverFrom is the cursor recoverPair replays from: the pair record's WAL cursor, or 1
// when the pair has no record, and never below the log's first retained sequence. On a
// cluster node the record is the seed record, read through the Reconciler; a single node keeps
// the 32-byte record. A cursor below the first retained sequence is a quiet pair whose log was
// cut past it. The log's first sequence is read through the checked call: a directory that
// cannot be listed is an error here, never an empty log that would start the scan past every
// record. The second result is the horizon of the scan: the first sequence when the scan
// starts there, else 0 (see horizonOf).
func (n *Node) recoverFrom(slot uint16, db uint64) (from, horizon uint64, err error) {
	cursor, err := n.recordCursor(slot, db)
	if err != nil {
		return 0, 0, err
	}
	first, err := n.wal.FirstSequenceChecked()
	if err != nil {
		return 0, 0, fmt.Errorf("reading the first sequence of the log to recover slot %d: %w", slot, err)
	}
	from = max(cursor, first)
	return from, horizonOf(from, first), nil
}

// horizonOf is first when a scan starting at from starts at the log's first retained sequence,
// the scans that judge the pairs below it, and 0 for a scan that starts anywhere else.
func horizonOf(from, first uint64) uint64 {
	if from == first {
		return first
	}
	return 0
}

// recordCursor is the WAL cursor of the pair's record, or 1 when the pair has none.
func (n *Node) recordCursor(slot uint16, db uint64) (uint64, error) {
	if n.cl != nil {
		record, found := n.cl.seeding.Load().recon.Record(slot, db)
		if !found {
			return 1, nil
		}
		return max(1, record.WALCursor), nil
	}
	snapshot := n.stores.NewSnapshot()
	raw, err := snapshot.Get(LocalPairRecordKey(slot, db))
	snapshot.Discard()
	if err == nil && len(raw) == localPairRecordLen {
		return max(1, binary.BigEndian.Uint64(raw[16:24])), nil
	} else if err != nil && !errors.Is(err, storage.ErrKeyNotFound) {
		return 0, fmt.Errorf("reading the pair record of slot %d: %w", slot, err)
	}
	return 1, nil
}

// declaredEngines resolves a store field's engine from its declared type.
type declaredEngines struct{ node *Node }

// ExpireNames implements expireNames from the cached declaration; it reads no ring and fills nothing.
func (e declaredEngines) ExpireNames(db, bucketID uint64, fieldID uint16) (database, bucket, field string, ok bool) {
	view := e.node.schema.View(db, bucketID)
	database, named := e.node.topology.DatabaseName(db)
	if !view.Present || view.Name == "" || !named {
		return "", "", "", false
	}
	table, _ := machine.EffectiveTable(view.Decl, view.Published)
	entry, found := entryWithID(table, fieldID)
	if !found {
		return "", "", "", false
	}
	return database, view.Name, entry.Name, true
}

// view returns the cached declaration of bucketID, reading it once when the cache is cold.
func (e declaredEngines) view(db, bucketID uint64) (SchemaView, error) {
	return e.viewMemoised(db, bucketID, nil)
}

// viewMemoised is view for the apply of one record of a boot replay, whose memo (nil for any other
// apply) spares a cold cache a read per record.
//
// The cold read is CacheSchema.ReadOnce, never Refetch and then View: this runs inside the pair's
// section, where a lookup would wait for a bump's pass, which takes pair locks one at a time, or for the
// declaration's own pair, which PairSet.With does not re-enter. Nothing it reads is cached (BUG-1050).
func (e declaredEngines) viewMemoised(db, bucketID uint64, memo *replayMemo) (SchemaView, error) {
	schemaView := e.node.schema.View(db, bucketID)
	if !schemaView.Present {
		if memo != nil {
			if remembered, ok := memo.get(db, bucketID); ok {
				return remembered, nil
			}
		}
		// A cold cache is reached by a replay (boot or recoverPair), by a copy applying a shipped
		// record (a copy admits no client write, so nothing filled its cache) and by an owner whose
		// bounded cache evicted the entry between admission and apply.
		// The read goes to the ring: the slot of the declaration may belong to another node and
		// the route needs the committed state, which a boot replay does not have yet. Such a
		// replay defers the pair (Writer.replay), so a failure here is never fatal to the open.
		ctx, cancel := context.WithTimeout(e.node.stopCtx, bootTimeout)
		defer cancel()
		read, err := e.node.schema.ReadOnce(ctx, db, bucketID)
		if err != nil {
			if errors.Is(err, ErrBucketNotFound) && !errors.Is(err, ErrBucketDropping) {
				// A bare not-found may not be read as "dropped", on any path: the owner of the
				// declaration slot answers from its raw Badger, which lacks the document while it
				// seeds, catches up after a membership change or failover, or has its own declaration
				// pair stopped in a replay, and an empty write here would drop an acknowledged record
				// for good (BUG-0760 for the boot replay, BUG-0771 for a copy apply and recoverPair).
				// Only the 'b' record the drop's bump wrote on this node proves it; without one the
				// record is refused and retried: a copy does not ack it, a replay leaves the pair
				// fenced. A record whose drop leaves no proof on this node stays refused (BUG-0772):
				// stuck, never lost.
				proven, lookupErr := e.node.hasBucketRecord(db, bucketID)
				if lookupErr != nil {
					return SchemaView{}, fmt.Errorf("looking for the drop record of bucket %d in database %d: %w: %w", bucketID, db, ErrDeclUnavailable, lookupErr)
				}
				if !proven {
					return SchemaView{}, fmt.Errorf("bucket %d in database %d reads as not found, and this node holds no record of its drop, so the record is not applied as an empty write. Nothing was lost: it is retried until the node that owns the database's declaration answers ('nodes' lists the members): %w: %w", bucketID, db, ErrDeclUnavailable, err)
				}
			}
			if errors.Is(err, ErrBucketDropping) || errors.Is(err, ErrBucketNotFound) {
				// A record naming a bucket that is dropping, or whose drop is proven, is an empty
				// write, as one naming a retired field is: its keys are swept with the rest of the
				// bucket.
				return SchemaView{}, fmt.Errorf("bucket %d in database %d is being dropped or was dropped: %w: %w", bucketID, db, errRetiredField, errUndeclaredField)
			}
			return SchemaView{}, fmt.Errorf("the declaration of bucket %d in database %d is not cached and reading it failed: %w", bucketID, db, err)
		}
		if memo != nil {
			memo.put(e.node.fetcher, db, bucketID, read)
		}
		return read, nil
	}
	return schemaView, nil
}

// ExpireTable implements ExpireTableSource: the bucket's expiry declaration, the zero table when
// it has none. The owner reads it to refuse a push that would never expire and to stamp the
// record's expire items.
func (e declaredEngines) ExpireTable(db, bucketID uint64) (machine.ExpireTable, error) {
	schemaView, err := e.view(db, bucketID)
	if err != nil {
		return machine.ExpireTable{}, err
	}
	return machine.EffectiveExpire(schemaView.Decl, schemaView.Published), nil
}

// FieldEngine implements FieldEngineSource.
func (e declaredEngines) FieldEngine(db, bucketID uint64, fieldID uint16) (store.FieldEngine, error) {
	schemaView, err := e.view(db, bucketID)
	if err != nil {
		return 0, err
	}
	return fieldEngineOf(schemaView, db, bucketID, fieldID)
}

// fieldEngineOf is the engine of fieldID in the declaration schemaView holds.
func fieldEngineOf(schemaView SchemaView, db, bucketID uint64, fieldID uint16) (store.FieldEngine, error) {
	table, _ := machine.EffectiveTable(schemaView.Decl, schemaView.Published)
	entry, ok := entryWithID(table, fieldID)
	if !ok {
		if slices.ContainsFunc(table.Retired, func(retired machine.RetiredID) bool { return retired.ID == fieldID }) {
			return 0, fmt.Errorf("field %d of bucket %d in database %d was retired by an alter: %w: %w", fieldID, bucketID, db, errRetiredField, errUndeclaredField)
		}
		return 0, fmt.Errorf("bucket %d in database %d declares no field %d: %w", bucketID, db, fieldID, errUndeclaredField)
	}
	engine, ok := engineOfType(entry.Type)
	if !ok {
		return 0, fmt.Errorf("field %q of bucket %d is declared %q, which is not a store: %w", entry.Name, bucketID, entry.Type, errUndeclaredField)
	}
	return engine, nil
}

func engineOfType(declared string) (store.FieldEngine, bool) {
	switch declared {
	case "hashStore":
		return store.FieldHash, true
	case "btreeStore":
		return store.FieldBTree, true
	case "fifoStore":
		return store.FieldFIFO, true
	case "lifoStore":
		return store.FieldLIFO, true
	case "heapStore":
		return store.FieldHeap, true
	case "blobStore":
		return store.FieldBlob, true
	}
	return 0, false
}

// CreateDatabase applies the shared name policy, then creates database name with one copy of every slot (RF 1) and returns its
// id. Creating a database that exists is a CONFLICT whose text names the fix.
func (n *Node) CreateDatabase(ctx context.Context, name string) (uint64, error) {
	if err := databaseNameRefusal(name, n.cfg.StorageNames); err != nil {
		return 0, err
	}
	state := n.topology.Refresh()
	id := state.NextDatabaseID
	body := bsoncore.BuildDocument(nil, slices.Concat(
		bsoncore.AppendStringElement(nil, "name", name),
		bsoncore.AppendInt64Element(nil, "id", id),
		bsoncore.AppendInt32Element(nil, "rf", 1),
		bsoncore.AppendInt64Element(nil, "schema_version", 1),
	))
	if _, err := n.propose(ctx, cluster.CommandCreateDatabase, body); err != nil {
		return 0, fmt.Errorf("creating database %q: %w", name, err)
	}
	return uint64(id), nil
}

// database resolves a database name or says how to create it. A create database is answered
// when the leader has committed it and the member it ran on has applied it, so another member
// can still be a commit behind (BUG-0964). When the name is missing on a member that is not
// the leader, the member asks the leader how far it has applied and waits, up to the catch-up
// cap, to get that far before it answers. A name nobody created finds the member already level
// with the leader and is refused NOT_FOUND at once, after one control round trip. A member
// that is still behind when the cap ends does not know whether the name exists, so it answers
// UNAVAILABLE and says to run the statement again, never a NOT_FOUND that could contradict a
// create that succeeded.
func (n *Node) database(ctx context.Context, name string) (uint64, error) {
	id, ok := n.topology.DatabaseID(name)
	if ok {
		return id, nil
	}
	behind := n.catchUpToLeader(ctx)
	behind = n.ownLogUnapplied(ctx) || behind
	if id, ok = n.topology.DatabaseID(name); ok {
		return id, nil
	}
	if behind {
		return 0, notApplied(&cluster.Error{Code: cluster.CodeUnavailable, Message: fmt.Sprintf(
			"database %q is not known on %s yet: this node is still applying commits the leader has made, so it cannot say whether the database exists. Nothing was written. Run the statement again in a moment; run 'nodes' if it keeps happening",
			name, n.cfg.NodeID)})
	}
	return 0, &cluster.Error{Code: cluster.CodeNotFound, Message: fmt.Sprintf(
		"database %q not found. Run 'show databases' to list what exists, or 'create database %s' to create it", name, name)}
}

// awaitDatabaseApplied makes sure this member has applied the database dbID before it serves a
// slot scan of it (BUG-1099). A create database is answered once the member it ran on has applied
// it, so another member can be a commit behind, and a scan fanned out to it must not read that as
// "the database does not exist": the member catches up to the cluster first. A member still behind
// at the cap answers UNAVAILABLE and says to run the statement again; a member that is level with
// the cluster and still does not know the database answers NOT_FOUND, because the database was
// dropped and a retry would only repeat the refusal. Neither text carries an id.
func (n *Node) awaitDatabaseApplied(ctx context.Context, dbID uint64) error {
	if _, ok := n.topology.Database(dbID); ok {
		return nil
	}
	behind := n.catchUpToLeader(ctx)
	behind = n.ownLogUnapplied(ctx) || behind
	if _, ok := n.topology.Database(dbID); ok {
		return nil
	}
	if behind {
		return &cluster.Error{Code: cluster.CodeUnavailable, Message: fmt.Sprintf(
			"%s has not applied a database created a moment ago, so it cannot answer for its share of this request. Nothing was changed. Run the statement again in a moment; run 'nodes' if it keeps happening",
			n.cfg.NodeID)}
	}
	return &cluster.Error{Code: cluster.CodeNotFound, Message: "the database this request reads is not on " + n.cfg.NodeID +
		" any more: it was dropped while the request ran. Nothing was read. Run 'show databases' to list what exists"}
}

// ownLogUnapplied is the catch-up for the one thing catchUpToLeader cannot see: a member alone on
// its ring has nobody to ask, so it reads "level" while it has not applied its own committed log
// again after a restart (BUG-1112). It waits, within the same catch-up cap, for the member's own
// state machine to apply that log, and reports true when it has not by then. A member of a larger
// ring that is not the leader is catchUpToLeader's: it asks the others.
//
// A member that has applied nothing yet cannot tell which of the two it is: its member list is
// empty until its log is applied, on a ring of three as on a ring of one. So it waits for whichever
// comes first, its own election (it is alone) or a member list that names others (it is not, and
// will not be elected while it follows). In the second case it asks the others, which it could not
// do before it knew of them. Waiting for the election alone held every request through a
// just-restarted member of a larger ring for the whole cap (BUG-1131).
func (n *Node) ownLogUnapplied(ctx context.Context) bool {
	if n.followsOthers() {
		return false
	}
	catchUpCap := forwardCatchUpWait
	if n.cl != nil && n.cl.forwardCatchUpCap > 0 {
		catchUpCap = n.cl.forwardCatchUpCap
	}
	ctx, cancel := context.WithTimeout(ctx, catchUpCap)
	defer cancel()
	for !n.raft.IsLeader() {
		if n.followsOthers() {
			return n.catchUpToLeader(ctx)
		}
		select {
		case <-ctx.Done():
			return true
		case <-time.After(5 * time.Millisecond):
		}
	}
	return n.raft.AwaitLogApplied(ctx) != nil
}

// followsOthers is true for a member that is not the leader of a ring its applied state says has
// other members: the others can tell it how far the cluster got.
func (n *Node) followsOthers() bool {
	return !n.raft.IsLeader() && len(n.raft.MemberIDs()) > 1
}

// probeAskWait is the longest this member waits for one other member's answer to "how far have
// you applied": a member silent for a second is not going to help within the cap.
const probeAskWait = time.Second

// catchUpToLeader waits for this member to apply what the cluster had applied when it was asked,
// and reports true when it is still behind at the end. The whole of it, the questions and the
// wait, shares ONE deadline, the catch-up cap (forwardCatchUpWait), so a black-holed leader and
// slow peers cannot stretch a refusal past it. It reports false for a node that is the leader,
// has no control channel (a single node), got no answer from anyone, or is level.
func (n *Node) catchUpToLeader(ctx context.Context) (behind bool) {
	if n.cl == nil || n.cl.ctrl == nil || n.raft.IsLeader() {
		return false
	}
	catchUpCap := forwardCatchUpWait
	if n.cl.forwardCatchUpCap > 0 {
		catchUpCap = n.cl.forwardCatchUpCap
	}
	ctx, cancel := context.WithTimeout(ctx, catchUpCap)
	defer cancel()
	target := n.appliedElsewhere(ctx)
	if uint64(n.raft.StateSeq()) >= target {
		return false
	}
	return n.awaitSenderState(ctx, transport.Envelope{StateSeq: target})
}

// appliedElsewhere is the highest state_seq another member reports applied, within ctx's
// deadline: the leader's when this node knows one, which is the committed state. A follower
// whose leader frames are late (a lagging member) can have lost sight of the leader, and that
// is exactly the member that needs the answer, so with no leader known, or none that answers,
// it asks every other member in turn and takes the highest: a member that applied the create
// proves it exists. Each question gets the time left, at most probeAskWait. Zero when nobody
// answered.
func (n *Node) appliedElsewhere(ctx context.Context) uint64 {
	ask := func(member string) uint64 {
		askCtx, cancel := context.WithTimeout(ctx, probeAskWait)
		defer cancel()
		seq, err := n.cl.ctrl.AppliedStateSeq(askCtx, member)
		if err != nil {
			return 0
		}
		return seq
	}
	leader := n.raft.Leader()
	if leader != "" && leader != n.cfg.NodeID {
		if seq := ask(leader); seq > 0 {
			return seq
		}
	}
	var highest uint64
	for _, member := range n.raft.MemberIDs() {
		if ctx.Err() != nil {
			break
		}
		if member != n.cfg.NodeID && member != leader {
			highest = max(highest, ask(member))
		}
	}
	return highest
}

// CreateBucket declares bucket name in database db with the given fields and returns its
// id. It is the reverse-first create: safe to repeat.
func (n *Node) CreateBucket(ctx context.Context, db, name string, fields ...Field) (uint64, error) {
	return n.CreateBucketWithAggregates(ctx, db, name, fields, nil)
}

// CreateBucketExpiring is CreateBucket for a bucket that declares expiry: the datetime field of
// the bucket form and the element path of each fifoStore or lifoStore field.
func (n *Node) CreateBucketExpiring(ctx context.Context, db, name string, spec ExpireSpec, fields ...Field) (uint64, error) {
	return n.CreateBucketDeclared(ctx, db, name, spec, fields, nil)
}

// CreateBucketWithAggregates is CreateBucket for a bucket whose store fields declare
// maintained aggregates. Every aggregate names its store field.
func (n *Node) CreateBucketWithAggregates(ctx context.Context, db, name string, fields []Field, aggregates []AggregateDecl) (uint64, error) {
	return n.CreateBucketDeclared(ctx, db, name, ExpireSpec{}, fields, aggregates)
}

// CreateBucketDeclared is CreateBucket for a bucket that may declare expiry, 'of'
// references (on its fields) and maintained aggregates together.
func (n *Node) CreateBucketDeclared(ctx context.Context, db, name string, spec ExpireSpec, fields []Field, aggregates []AggregateDecl) (uint64, error) {
	// Before the database is read and before anything is written: a statement whose clauses need a
	// version this cluster has published but not reached is refused with
	// the feature sentence, not with NOT_FOUND. The version is the published one, which is at or behind
	// the applied one, so the gate refuses a moment longer and never admits early.
	if err := requireCreateBucketFeatures(n.raft.ClusterVersion()); err != nil {
		return 0, err
	}
	return retryTransientDDL(ctx, fmt.Sprintf("create bucket %s in %s { … }", name, db), func() (uint64, error) {
		dbID, err := n.database(ctx, db)
		if err != nil {
			return 0, err
		}
		entries := make([]FieldEntry, len(fields))
		for i, field := range fields {
			entries[i] = FieldEntry{Name: field.Name, Type: field.Type}
		}
		references, err := n.resolveReferences(ctx, db, name, fields)
		if err != nil {
			return 0, err
		}
		bucketID, err := n.creator.RunWithReferences(ctx, dbID, name, entries, references, spec, aggregates...)
		if err != nil {
			return 0, fmt.Errorf("creating bucket %q in database %q: %w", name, db, err)
		}
		return bucketID, nil
	})
}

// AlterBucket adds and drops fields of bucket name in database db and returns the field
// table in force afterwards: the new table is written as a pending field, then one
// BUMP_SCHEMA publishes it. It is safe to repeat; a repeat after an interrupted alter
// finishes it. Adding a field rewrites no document.
func (n *Node) AlterBucket(ctx context.Context, db, name string, change AlterChange) (machine.FieldTable, error) {
	dbID, err := n.database(ctx, db)
	if err != nil {
		return machine.FieldTable{}, err
	}
	if change.SetExpire != "" {
		if err := n.refuseExpiryOnDocuments(ctx, db, name, change.SetExpire); err != nil {
			return machine.FieldTable{}, err
		}
	}
	table, err := n.alterer.Run(ctx, dbID, name, change)
	if err != nil {
		return machine.FieldTable{}, fmt.Errorf("altering bucket %q in database %q: %w", name, db, err)
	}
	return table, nil
}

// bucketRef is a resolved bucket: what an operation on it needs.
type bucketRef struct {
	dbID    uint64
	db      string
	name    string
	entry   machine.Entry
	table   machine.FieldTable
	version int64
}

func (n *Node) bucket(ctx context.Context, db, name string) (bucketRef, error) {
	dbID, err := n.database(ctx, db)
	if err != nil {
		return bucketRef{}, err
	}
	entry, err := n.fetcher.Lookup(ctx, dbID, name, n.topology.Published(dbID))
	if err != nil {
		return bucketRef{}, codedLookup(fmt.Errorf("looking up bucket %q in database %q: %w", name, db, err))
	}
	table, version := machine.EffectiveTable(entry.Decl, n.topology.Published(dbID))
	return bucketRef{dbID: dbID, db: db, name: name, entry: entry, table: table, version: version}, nil
}

func (b bucketRef) template() cluster.Op {
	return cluster.Op{BucketID: b.entry.Decl.BucketID, DeclVersion: b.version, SchemaVersionSeen: b.entry.Seen}
}

func (b bucketRef) slot(encID []byte) uint16 {
	return storage.SlotOf(storage.PlacementKey(b.db, b.name, encID))
}

// documentOp encodes a document's scalar fields as the owner stores them: the type byte
// then the BSON value. A field the declaration does not have, or one that is a store, is
// FIELD_TYPE and nothing is written.
func (b bucketRef) documentOp(doc bson.D) (string, []cluster.FieldOp, error) {
	return b.documentFieldOps(doc, true)
}

// documentFieldOps is documentOp, with the declared type of each value checked only when
// checkTypes is set: an update's inc, mul, push and add to set carry operands that are not the
// field's value.
func (b bucketRef) documentFieldOps(doc bson.D, checkTypes bool) (string, []cluster.FieldOp, error) {
	var id string
	fields := make([]cluster.FieldOp, 0, len(doc))
	for _, element := range doc {
		if element.Key == "_id_" {
			text, ok := element.Value.(string)
			if !ok {
				return "", nil, &cluster.Error{Code: cluster.CodeInvalidArgument, Message: fmt.Sprintf(
					"the _id_ of a document in %s.%s is a %T; this build takes a string _id_. Nothing was written. Send _id_ as a string", b.db, b.name, element.Value)}
			}
			id = text
			continue
		}
		entry, ok := entryNamed(b.table, element.Key)
		if !ok || isStoreType(entry.Type) {
			var value []byte
			if kind, raw, err := bson.MarshalValue(element.Value); err == nil {
				value = append([]byte{byte(kind)}, raw...)
			}
			refusal := fieldNotDeclared(b.db, b.name, b.table, element.Key, value)
			if !ok {
				// Only a missing name can be a lag: a field that is declared as a store stays one after the
				// node catches up, so a catch-up would only repeat the refusal at the cost of a round.
				return "", nil, b.undeclaredIn(refusal)
			}
			return "", nil, refusal
		}
		kind, raw, err := bson.MarshalValue(element.Value)
		if err != nil {
			return "", nil, fmt.Errorf("encoding field %q of a document in %s.%s: %w", element.Key, b.db, b.name, err)
		}
		typed := append([]byte{byte(kind)}, raw...)
		if checkTypes {
			if err := b.scalarRefusal(entry, typed, false); err != nil {
				return "", nil, err
			}
		}
		fields = append(fields, cluster.FieldOp{FieldID: entry.ID, Value: typed})
	}
	slices.SortFunc(fields, func(a, c cluster.FieldOp) int { return int(a.FieldID) - int(c.FieldID) })
	return id, fields, nil
}

// WriteOption changes how one write is sent.
type WriteOption func(*writeOptions)

type writeOptions struct {
	requestID [16]byte
	deadline  time.Duration
	// concern is the write concern asked for; zero takes the database's default.
	concern machine.Concern
	// claimSink receives what a claim sent with these options leased.
	claimSink ClaimSink
	// opIndex and batchSize place the write in its client batch (RING_BATCH): the dedupe entry
	// is keyed by (request id, opIndex). Both are zero for a lone write.
	opIndex   uint8
	batchSize int
}

// WithRequestID sends the write under a request id of the caller's choosing. A retry with
// the same id is answered from the first attempt; without it every call draws a fresh id.
func WithRequestID(id [16]byte) WriteOption {
	return func(o *writeOptions) { o.requestID = id }
}

// WithConcern asks for a write concern of level on this write instead of the database's
// default: ConcernOne is answered `applied` on the owner's copy alone, which a later
// failover may discard. The zero level keeps the database default.
func WithConcern(level machine.Concern) WriteOption {
	return func(o *writeOptions) { o.concern = level }
}

// ConcernOf is the concern the options ask for: zero when none does, the database default.
// A harness records it with each acknowledgement.
func ConcernOf(options ...WriteOption) machine.Concern {
	var opts writeOptions
	for _, option := range options {
		option(&opts)
	}
	return opts.concern
}

func newWriteOptions(options []WriteOption) (writeOptions, error) {
	var opts writeOptions
	for _, option := range options {
		option(&opts)
	}
	if opts.requestID == ([16]byte{}) {
		if _, err := entropy.Read(opts.requestID[:]); err != nil {
			return writeOptions{}, fmt.Errorf("drawing a request id: %w", err)
		}
	}
	return opts, nil
}

// Inserted is what an insert returns.
type Inserted struct {
	// ID is the document's _id_, minted when the document carried none.
	ID string
	// Pos is the log position the insert holds.
	Pos cluster.Position
	// Deduped says the answer was recomposed from an earlier attempt of the same request.
	Deduped bool
	// Outcome is the write_outcome: applied, applied_degraded or unknown.
	Outcome machine.Outcome
	// CopiesConfirmed counts the owner, so an acknowledged insert is never below 1.
	CopiesConfirmed uint8
	// ServedBy is the node that ordered the write: the answering owner, not the entry node
	// when the write was forwarded. It is one string on this in-memory reply, not on the wire.
	ServedBy string
}

// Insert adds a document to bucket in db. A document without _id_ gets one derived from
// the request id; an insert of an existing _id_ is DOCUMENT_EXISTS.
func (n *Node) Insert(ctx context.Context, db, bucket string, doc bson.D, options ...WriteOption) (Inserted, error) {
	opts, err := newWriteOptions(options)
	if err != nil {
		return Inserted{}, err
	}
	var answer InsertAnswer
	err = n.withCurrentTable(ctx, db, bucket, true, func(ref bucketRef) error {
		id, fields, err := ref.documentOp(doc)
		if err != nil {
			return err
		}
		template := ref.template()
		template.Fields = fields
		observeStamp(ref, template.DeclVersion)
		answer, err = n.coord.Insert(ctx, InsertRequest{
			Database: db, Bucket: bucket, DBID: ref.dbID, ID: id, Template: template, RequestID: opts.requestID, Deadline: opts.deadline, Concern: opts.concern,
		})
		return err
	})
	if err != nil {
		return Inserted{}, err
	}
	if answer.Held {
		return Inserted{}, heldInsertRefusal(db, bucket, answer.HoldCause)
	}
	if answer.Forward {
		return Inserted{}, fmt.Errorf("inserting into %s.%s: %w", db, bucket, ErrNoPeers)
	}
	return Inserted{ID: answer.ID, Pos: answer.Pos, Deduped: answer.Deduped, Outcome: answer.Outcome, CopiesConfirmed: answer.CopiesConfirmed, ServedBy: cmp.Or(answer.ServedBy, n.cfg.NodeID)}, nil
}

// heldInsertRefusal is the refusal of an insert whose pair was held: the owner took no position
// and wrote nothing, so the caller must not be told otherwise. Node.Insert and the ring handler
// both answer with it.
func heldInsertRefusal(db, bucket, holdCause string) error {
	return notApplied(&cluster.Error{Code: cluster.CodeUnavailable, Message: fmt.Sprintf(
		"the insert into %s.%s was not ordered here because %s. Nothing was written. Retry it in a few seconds: a retry with the same request id is safe", db, bucket, WriteAnswer{Held: true, HoldCause: holdCause}.notOrderedBecause())})
}

// send writes one resolved operation and turns a hold or a forward into the error a
// one-voter node can only mean by it.
func (n *Node) send(ctx context.Context, ref bucketRef, encID []byte, op cluster.Op, opts writeOptions) (WriteAnswer, error) {
	op.EncID = encID
	answer, err := nodeSender{node: n}.Write(ctx, WriteRequest{
		Slot: ref.slot(encID), DBID: ref.dbID, Op: op, RequestID: opts.requestID, OpIndex: opts.opIndex, BatchSize: opts.batchSize, Deadline: opts.deadline, Concern: opts.concern, ClaimSink: opts.claimSink,
	})
	if err != nil {
		return WriteAnswer{}, fmt.Errorf("writing to %s.%s: %w", ref.db, ref.name, err)
	}
	if answer.Held || answer.Forward {
		return WriteAnswer{}, notApplied(&cluster.Error{Code: cluster.CodeUnavailable, Message: fmt.Sprintf(
			"the write to %s.%s was not ordered here because %s. Nothing was written. Retry it in a few seconds: a retry with the same request id is safe", ref.db, ref.name, answer.notOrderedBecause())})
	}
	if err := applyFailureError(ref, answer); err != nil {
		return WriteAnswer{}, err
	}
	return answer, nil
}

// applyFailureError turns an answer whose apply failed after the append into the error the
// caller must see: the position is durable, so a retry with the same request id is safe,
// but the result is not there and a zero Lease or Taken would read as an empty success.
func applyFailureError(ref bucketRef, answer WriteAnswer) error {
	return bucketApplyFailureError(ref.db, ref.name, answer)
}

// bucketApplyFailureError is applyFailureError for a caller that has the names and no bucketRef:
// the coordinator, which sees the request and not the resolved bucket.
func bucketApplyFailureError(db, bucket string, answer WriteAnswer) error {
	if answer.ApplyFailure == nil {
		return nil
	}
	if answer.Unlogged {
		return notApplied(errors.Join(&cluster.Error{Code: cluster.CodeUnavailable, Message: fmt.Sprintf(
			"the write to %s.%s failed in the memory store after it took position %s, and a memory database keeps no log of document writes, so it left nothing behind. Nothing was written. Retry it",
			db, bucket, answer.Pos)}, answer.ApplyFailure))
	}
	return outcomeAfterApplyFailure(answer, errors.Join(&cluster.Error{Code: cluster.CodeUnavailable, Message: fmt.Sprintf(
		"the write to %s.%s is durable at %s but applying it failed, so it has no result. Retry it with the same request id to read its answer once the pair has recovered",
		db, bucket, answer.Pos)}, answer.ApplyFailure))
}

// Upsert writes the fields of doc to the document with its _id_: the insert path when it is
// absent or deleted, otherwise only the fields it carries change.
func (n *Node) Upsert(ctx context.Context, db, bucket string, doc bson.D, options ...WriteOption) (Inserted, error) {
	opts, err := newWriteOptions(options)
	if err != nil {
		return Inserted{}, err
	}
	var id string
	var answer WriteAnswer
	err = n.withCurrentTable(ctx, db, bucket, true, func(ref bucketRef) error {
		var fields []cluster.FieldOp
		var err error
		id, fields, err = ref.documentOp(doc)
		if err != nil {
			return err
		}
		if id == "" {
			return &cluster.Error{Code: cluster.CodeInvalidArgument, Message: fmt.Sprintf(
				"an upsert into %s.%s needs an _id_. Nothing was written. Send db.%s.upsert({_id_: \"<id>\", …}), or db.%s.insert({…}) to have one made", db, bucket, bucket, bucket)}
		}
		encID, err := store.EncodeComponent(id)
		if err != nil {
			return fmt.Errorf("encoding the _id_ %q: %w", id, err)
		}
		op := ref.template()
		op.Class, op.IDValue, op.Fields = cluster.OpUpsert, stringValue(id), fields
		observeStamp(ref, op.DeclVersion)
		answer, err = n.send(ctx, ref, encID, op, opts)
		return err
	})
	if err != nil {
		return Inserted{}, err
	}
	return Inserted{ID: id, Pos: answer.Pos, Deduped: answer.Deduped, Outcome: answer.Outcome, CopiesConfirmed: answer.CopiesConfirmed, ServedBy: cmp.Or(answer.ServedBy, n.cfg.NodeID)}, nil
}

// Get reads one document by _id_. An absent or deleted one is NOT_FOUND.
func (n *Node) Get(ctx context.Context, db, bucket, id string) (Document, error) {
	ref, err := n.bucket(ctx, db, bucket)
	if err != nil {
		return Document{}, err
	}
	encID, err := store.EncodeComponent(id)
	if err != nil {
		return Document{}, fmt.Errorf("encoding the _id_ %q: %w", id, err)
	}
	doc, err := n.readDocument(ctx, ref, encID, nil)
	if err != nil {
		return Document{}, fmt.Errorf("reading %q from %s.%s: %w", id, db, bucket, err)
	}
	return doc, nil
}

// GetLocal is Get with the per-call local flag: a ready copy of the document on this node may
// answer, and Document.Served says whether it did.
func (n *Node) GetLocal(ctx context.Context, db, bucket, id string) (Document, error) {
	ref, err := n.bucket(ctx, db, bucket)
	if err != nil {
		return Document{}, err
	}
	encID, err := store.EncodeComponent(id)
	if err != nil {
		return Document{}, fmt.Errorf("encoding the _id_ %q: %w", id, err)
	}
	doc, err := n.readDocumentFrom(ctx, ref, encID, nil, true)
	if err != nil {
		return Document{}, fmt.Errorf("reading %q from %s.%s: %w", id, db, bucket, err)
	}
	return doc, nil
}

// GetFields is Get returning only _id_ and the named scalar fields. The names are checked
// against the bucket's declaration before the document is read, and no store state is read.
func (n *Node) GetFields(ctx context.Context, db, bucket, id string, fields []string) (Document, error) {
	if err := checkFieldNames("fields", fields); err != nil {
		return Document{}, err
	}
	var doc Document
	err := n.withCurrentTable(ctx, db, bucket, false, func(ref bucketRef) error {
		project, err := ref.projection(fields)
		if err != nil {
			return err
		}
		encID, err := store.EncodeComponent(id)
		if err != nil {
			return fmt.Errorf("encoding the _id_ %q: %w", id, err)
		}
		if doc, err = n.readDocument(ctx, ref, encID, project); err != nil {
			return fmt.Errorf("reading %q from %s.%s: %w", id, db, bucket, err)
		}
		return nil
	})
	return doc, err
}

// readDocument reads the document encID of ref from its slot's owner. project is the
// scalar field ids to return, or nil for the whole body.
func (n *Node) readDocument(ctx context.Context, ref bucketRef, encID []byte, project []uint16) (Document, error) {
	return n.readDocumentFrom(ctx, ref, encID, project, false)
}

// readDocumentFrom is readDocument that lets a ready copy on this node answer when local is
// true (the per-call form of cluster.stale_reads).
func (n *Node) readDocumentFrom(ctx context.Context, ref bucketRef, encID []byte, project []uint16, local bool) (Document, error) {
	slot := ref.slot(encID)
	n.own.Acquire(slot, ref.dbID)
	return n.reader.Read(ctx, ReadRequest{Slot: slot, DBID: ref.dbID, BucketID: ref.entry.Decl.BucketID, EncID: encID, Fields: project, Local: local})
}

// readDocumentPinned is readDocument through the dump snapshot pin names.
func (n *Node) readDocumentPinned(ctx context.Context, ref bucketRef, encID []byte, project []uint16, pin pinRead) (Document, error) {
	slot := ref.slot(encID)
	n.own.Acquire(slot, ref.dbID)
	return n.reader.Read(ctx, pin.onto(ReadRequest{Slot: slot, DBID: ref.dbID, BucketID: ref.entry.Decl.BucketID, EncID: encID, Fields: project}))
}

// Delete removes a document. Deleting one that is not there is not an error.
func (n *Node) Delete(ctx context.Context, db, bucket, id string, options ...WriteOption) error {
	opts, err := newWriteOptions(options)
	if err != nil {
		return err
	}
	ref, err := n.bucket(ctx, db, bucket)
	if err != nil {
		return err
	}
	encID, err := store.EncodeComponent(id)
	if err != nil {
		return fmt.Errorf("encoding the _id_ %q: %w", id, err)
	}
	op := ref.template()
	op.Class = cluster.OpDelete
	_, err = n.send(ctx, ref, encID, op, opts)
	return err
}

// storeField resolves the named store field of a bucket.
func (b bucketRef) storeField(field string) (uint16, error) {
	entry, ok := entryNamed(b.table, field)
	if !ok || !isStoreType(entry.Type) {
		return 0, fieldNotDeclared(b.db, b.name, b.table, field, nil)
	}
	return entry.ID, nil
}

// StoreTarget names one store field of one document.
type StoreTarget struct {
	Database, Bucket, ID, Field string
}

// storeCall is a StoreTarget resolved to what an operation on its field needs.
type storeCall struct {
	ref     bucketRef
	encID   []byte
	fieldID uint16
}

func (n *Node) storeCall(ctx context.Context, target StoreTarget) (storeCall, error) {
	ref, err := n.bucket(ctx, target.Database, target.Bucket)
	if err != nil {
		return storeCall{}, err
	}
	fieldID, err := ref.storeField(target.Field)
	if err != nil {
		return storeCall{}, err
	}
	encID, err := store.EncodeComponent(target.ID)
	if err != nil {
		return storeCall{}, fmt.Errorf("encoding the _id_ %q: %w", target.ID, err)
	}
	return storeCall{ref: ref, encID: encID, fieldID: fieldID}, nil
}

// PushRequest is one element appended to a store field.
type PushRequest struct {
	StoreTarget
	// Element is the document pushed.
	Element bson.D
	// Priority and EntryID place the element in a heapStore (the highest priority pops
	// first); a fifoStore or lifoStore takes neither.
	Priority int64
	EntryID  string
}

// Push adds an element to a fifoStore or lifoStore field of a document (appended), or to a
// heapStore field under an entry id and a priority.
func (n *Node) Push(ctx context.Context, req PushRequest, options ...WriteOption) error {
	opts, err := newWriteOptions(options)
	if err != nil {
		return err
	}
	call, err := n.fieldCall(ctx, req.StoreTarget, "push")
	if err != nil {
		return err
	}
	if call.engine != store.FieldHeap && (req.Priority != 0 || req.EntryID != "") {
		return &cluster.Error{Code: cluster.CodeInvalidArgument, Message: fmt.Sprintf(
			"push to %s.%s.%s: Priority and EntryID place an element in a heapStore, and this field is a %s, which keeps arrival order. Nothing was written. Push without them, or push to a heapStore field",
			req.Database, req.Bucket, req.Field, call.engineType())}
	}
	raw, err := bson.Marshal(req.Element)
	if err != nil {
		return fmt.Errorf("encoding the element for %s.%s: %w", req.Bucket, req.Field, err)
	}
	var arg []byte
	if call.engine == store.FieldHeap {
		arg, err = encodeHeapPushArg(req.Priority, req.EntryID, raw)
	} else {
		arg, err = encodeElementArg(raw)
	}
	if err != nil {
		return fmt.Errorf("pushing to %s.%s: %w", req.Bucket, req.Field, err)
	}
	_, err = n.sendVerb(ctx, call, cluster.VerbPush, arg, opts)
	return err
}

// Lease is what a claim returns: the lease to ack, when it runs out and the messages it covers.
type Lease struct {
	// ID names the lease; the zero value means the field had nothing to lease.
	ID [16]byte
	// Until is the lease's deadline in Unix milliseconds.
	Until int64
	// Elements are the leased messages in claim order, each a BSON document. A retry
	// answered from the recorded entry (Deduped) returns the lease id and deadline without
	// them: the owner records only those 24 bytes. A client that lost the first reply sends
	// the claim again with the same request id, takes the lease id from the answer and
	// reads the messages with LeaseElements (the lease_get read, 0x87) while the lease is
	// live; once the lease is acked, released or expired that read answers not found and
	// the messages are back in the field to claim again.
	Elements [][]byte
	// Deduped says the lease was recomposed from an earlier attempt of the same request.
	Deduped bool
}

// ClaimRequest leases messages of a store field.
type ClaimRequest struct {
	StoreTarget
	// Count is how many messages to lease, 1 to 65535.
	Count int
}

// claimCapture collects the messages one claim leased.
type claimCapture struct {
	mu       sync.Mutex
	elements [][]byte
}

// keep stores a copy of what a claim leased. The apply hands over slices of its snapshot,
// which stay valid only until it returns.
func (c *claimCapture) keep(elements [][]byte) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.elements = c.elements[:0]
	for _, element := range elements {
		c.elements = append(c.elements, bytes.Clone(element))
	}
}

// Claim leases up to req.Count messages of a fifoStore or lifoStore field of a document
// to the caller and returns them with the lease.
func (n *Node) Claim(ctx context.Context, req ClaimRequest, options ...WriteOption) (Lease, error) {
	if err := checkClaimCount(req.Count, req.Database, req.Bucket, req.Field); err != nil {
		return Lease{}, err
	}
	opts, err := newWriteOptions(options)
	if err != nil {
		return Lease{}, err
	}
	call, err := n.fieldCall(ctx, req.StoreTarget, "claim")
	if err != nil {
		return Lease{}, err
	}
	lease, _, err := n.claimField(ctx, call, req.Count, opts)
	return lease, err
}

// checkClaimCount refuses a claim size this build does not take.
func checkClaimCount(count int, db, bucket, field string) error {
	if count >= 1 && count <= math.MaxUint16 {
		return nil
	}
	return &cluster.Error{Code: cluster.CodeInvalidArgument, Message: fmt.Sprintf(
		"a claim of %d messages on %s.%s.%s is not one this build takes. Nothing was leased. Claim between 1 and %d messages",
		count, db, bucket, field, math.MaxUint16)}
}

// claimField leases count messages of a resolved field under the request id in opts and
// returns the lease with the owner's answer to the write.
func (n *Node) claimField(ctx context.Context, call fieldCall, count int, opts writeOptions) (Lease, WriteAnswer, error) {
	capture := &claimCapture{}
	opts.claimSink = capture.keep
	op := call.ref.template()
	op.Class, op.Count, op.Fields = cluster.OpClaim, uint16(count), []cluster.FieldOp{{FieldID: call.fieldID}}
	answer, err := n.send(ctx, call.ref, call.encID, op, opts)
	if err != nil {
		return Lease{}, WriteAnswer{}, err
	}
	lease := Lease{Deduped: answer.Deduped}
	if len(answer.Result) == claimResultBytes {
		copy(lease.ID[:], answer.Result[:16])
		lease.Until = int64(binary.BigEndian.Uint64(answer.Result[16:]))
	}
	capture.mu.Lock()
	defer capture.mu.Unlock()
	if len(capture.elements) > 0 {
		lease.Elements = capture.elements
	}
	return lease, answer, nil
}

// AckRequest completes a lease.
type AckRequest struct {
	StoreTarget
	// Lease is the id Claim returned.
	Lease [16]byte
}

// Ack completes a lease: the elements it covers are deleted.
func (n *Node) Ack(ctx context.Context, req AckRequest, options ...WriteOption) error {
	opts, err := newWriteOptions(options)
	if err != nil {
		return err
	}
	call, err := n.fieldCall(ctx, req.StoreTarget, "ack")
	if err != nil {
		return err
	}
	op := call.ref.template()
	op.Class, op.LeaseID, op.Fields = cluster.OpAck, req.Lease, []cluster.FieldOp{{FieldID: call.fieldID}}
	_, err = n.send(ctx, call.ref, call.encID, op, opts)
	return err
}

// Listed is one document of a List.
type Listed struct {
	// EncID is the document's encoded _id_.
	EncID []byte
	// Body is the document as BSON, _id_ first.
	Body []byte
}

const (
	listPageDocs  = 256
	listPageBytes = 4 << 20
)

// List returns up to limit documents of bucket that equal every field of filter, in
// (slot, id) order; limit 0 means all. It reads this node's slots one page at a time.
func (n *Node) List(ctx context.Context, db, bucket string, filter bson.D, limit int) ([]Listed, error) {
	ref, err := n.bucket(ctx, db, bucket)
	if err != nil {
		return nil, err
	}
	var raw []byte
	if len(filter) > 0 {
		if raw, err = bson.Marshal(filter); err != nil {
			return nil, fmt.Errorf("encoding the filter for %s.%s: %w", db, bucket, err)
		}
	}
	mask := ownedSlots(n.topology, ref.dbID)
	for slot := uint16(0); slot < storage.SlotCount; slot++ {
		if mask.Has(slot) {
			n.own.Acquire(slot, ref.dbID)
		}
	}
	epoch := n.topology.Committed()
	if err := n.scanner.Admit(ctx, epoch, ref.dbID, ref.entry.Decl.BucketID, &mask); err != nil {
		return nil, fmt.Errorf("listing %s.%s: %w", db, bucket, err)
	}
	var listed []Listed
	var resumeSlot uint16
	var resumeID []byte
	for {
		want := listPageDocs
		if limit > 0 {
			want = min(want, limit-len(listed))
		}
		reply, err := n.scanner.ListAdmitted(ctx, cluster.SlotListRequest{
			Epoch: epoch, DBID: ref.dbID, BucketID: ref.entry.Decl.BucketID, Filter: raw, Mask: mask,
			ResumeSlot: resumeSlot, ResumeID: resumeID, Want: want, MaxBytes: listPageBytes,
		})
		if err != nil {
			return nil, fmt.Errorf("listing %s.%s: %w", db, bucket, err)
		}
		for _, entry := range reply.Entries {
			listed = append(listed, Listed{EncID: entry.EncID, Body: entry.Body})
		}
		if !reply.More || len(reply.Entries) == 0 || (limit > 0 && len(listed) >= limit) {
			return listed, nil
		}
		last := reply.Entries[len(reply.Entries)-1]
		resumeSlot, resumeID = last.Slot, last.EncID
	}
}

// Close stops the node and releases its files. It is safe to call twice.
func (n *Node) Close() error {
	n.closeOnce.Do(func() {
		var errs []error
		if !n.abrupt.Load() {
			// BeginStop hands leadership over itself, after it raises the refusal flag; the call after it
			// matters only when BeginStop did not run (a node that is not serving) or won an election since.
			n.BeginStop()
			n.handLeadershipOver()
		}
		n.stopReads()
		if n.bootReplayStop != nil {
			n.bootReplayStop()
			<-n.bootReplayDone
		}
		n.sectionTouches.stop()
		if n.retention != nil {
			n.retention.Stop()
		}
		n.retire.Close()
		if n.cut != nil {
			// No attempt of the log cut outlives the log or the store.
			n.cut.close()
		}
		errs = append(errs, n.stopCluster())
		if n.raft != nil {
			errs = append(errs, n.raft.Close())
		}
		// The flusher stops before the log closes, so it never syncs a closed log; a write acknowledged after
		// this takes the durable path.
		if n.buffered != nil {
			n.buffered.stop()
		}
		if n.wal != nil {
			walErr := n.wal.Close()
			if walErr != nil && n.buffered != nil {
				// The store's closing flush then fails its barrier and keeps its memtables, so the store
				// holds nothing the log does not.
				n.buffered.failed(walErr)
			}
			errs = append(errs, walErr)
		}
		if n.walLockRelease != nil {
			n.walLockRelease()
			n.walLockRelease = nil
		}
		if n.mem != nil {
			errs = append(errs, n.mem.Close())
		}
		if n.kv != nil {
			errs = append(errs, n.kv.Close())
			syncs, advances, markerWrite := n.kv.VouchedCounts()
			slog.Info(fmt.Sprintf("store: %d store syncs, %d sync-marker advances (marker writes took %.3f s in all) since this node opened.",
				syncs, advances, markerWrite.Seconds()))
		}
		if err := errors.Join(errs...); err != nil {
			n.closeErr = fmt.Errorf("closing the node in %s: %w", n.cfg.Dir, err)
		}
		storage.ClearDirectoryAdvice(filepath.Join(n.cfg.Dir, "badger"))
		storage.ClearDirectoryAdvice(filepath.Join(n.cfg.Dir, "wal"))
	})
	return n.closeErr
}

// CloseAbruptly is Close without the leader handover: to the other voters it is a leader lost
// without notice, which they answer with an election by timeout, as after a crash. The cluster
// harness kills nodes with it, so its failure tests keep testing a lost leader; a server stops
// with Close.
func (n *Node) CloseAbruptly() error {
	n.abrupt.Store(true)
	return n.Close()
}

// handLeadershipOver is the first step of a clean stop: a node that leads the cluster names its
// successor while it still serves, so the nodes that stay keep a leader to renew their leases
// with (BUG-0998, leader-handover-on-stop note). A stop never fails or waits on it beyond the
// handover's own bound; when nobody takes over, the others elect by timeout as before.
func (n *Node) handLeadershipOver() {
	if n.raft == nil || n.cl == nil {
		return
	}
	began := time.Now()
	successor, err := n.raft.HandOver()
	switch {
	case err != nil:
		slog.Warn("this node led the cluster and could not hand leadership over before stopping; the other nodes elect a leader after their election timeout, and refuse reads and writes until then. Run 'nodes' on another node to see the new leader",
			"node", n.cfg.NodeID, "took", time.Since(began).Round(time.Millisecond), "error", err)
	case successor != "":
		slog.Info("this node led the cluster and handed leadership to "+successor+" before stopping",
			"node", n.cfg.NodeID, "successor", successor, "took", time.Since(began).Round(time.Millisecond))
	}
}

// BumpSchema commits BUMP_SCHEMA{db_id, from, to}. It returns once this node's FSM has applied
// the command, which includes the node's own publication over its pair locks. A command built on
// a version that is no longer the committed one is refused SCHEMA_NOT_CURRENT, and one built on
// an older state_seq STATE_MOVED; neither changed anything.
func (n *Node) BumpSchema(ctx context.Context, dbID uint64, from, to int64, note cluster.BumpNote) error {
	if _, err := n.propose(ctx, cluster.CommandBumpSchema, cluster.BumpSchemaNoteBody(int64(dbID), from, to, note)); err != nil {
		return fmt.Errorf("committing the schema bump of database %d from %d to %d: %w", dbID, from, to, err)
	}
	return nil
}

// hasBucketRecord reports whether this node holds a 'b' record for the bucket, in any slot: the
// record the drop's bump wrote, which is the proof that the bucket was dropped. It reads the
// store directly because the retire sweep is not started during the boot replay.
func (n *Node) hasBucketRecord(dbID, bucketID uint64) (bool, error) {
	prefix := storage.NodeKey(storage.NSReclaim, []byte{reclaimBucketKind})
	snapshot := n.kv.NewSnapshot()
	defer snapshot.Discard()
	iter := snapshot.NewIterator(storage.IterOptions{Lower: prefix, Upper: storage.PrefixEnd(prefix)})
	defer iter.Close()
	for iter.Seek(prefix); iter.Valid(); iter.Next() {
		record, err := DecodeBucketKey(iter.Key())
		if err == nil && record.DBID == dbID && record.BucketID == bucketID {
			return true, nil
		}
	}
	if err := iter.Err(); err != nil {
		return false, fmt.Errorf("reading the dropped-bucket records: %w", err)
	}
	return false, nil
}
