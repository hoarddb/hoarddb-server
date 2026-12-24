package wire

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/hashicorp/go-hclog"
	"github.com/hoarddb/hoarddb-bson/x/bsonx/bsoncore"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/bootclock"
	"github.com/hoarddb/hoarddb-server/cluster/control"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
	"github.com/hoarddb/hoarddb-server/cluster/peer"
	"github.com/hoarddb/hoarddb-server/storage"
	"github.com/hoarddb/hoarddb-server/store"
	"github.com/hoarddb/hoarddb-server/transport"
)

// CutWalkLink is what the armed log cut asks the other copies through. *peerLinks implements it.
type CutWalkLink interface {
	QueryPositionsOn(ctx context.Context, target string, lane peer.Lane, db uint64, slots []uint16) ([]PositionBatchEntry, error)
}

// ClusterOptions makes a Node a member of a networked cluster: its Link, catch-up, drain,
// forward and replication are the real peer transport instead of NoPeers and NoCopies.
// A Node opened without it is the one-voter node of every earlier build, unchanged.
//
// Cost per node: one internode listener (one descriptor), the peer network's accept
// goroutines (one for the mux, one per served channel, one per inbound connection), one
// supervisor goroutine, the replicator's Run goroutine, and one goroutine per pair that is
// catching up right now. Per peer: at most one outbound connection per channel in use and
// no goroutine. Nothing is per bucket, per database or per document, and a membership
// change touches O(slots x databases) table entries, never O(buckets).
type ClusterOptions struct {
	// Listener is the node's internode listener, TLS-wrapped by the caller when the node
	// uses TLS (peer.Trust.Listener). The node owns it and closes it.
	Listener net.Listener
	// TLS builds the client TLS config for a dial to member id at addr; nil dials plain TCP.
	TLS func(id, addr string) (*tls.Config, error)
	// TLSAny builds the client TLS config of the one dial that verifies no key: the identity
	// request to a node the cluster does not know yet (peer.Trust.ClientConfigAny).
	TLSAny func() *tls.Config
	// BindTrust, when set, is called once the node's cluster state is open, with the three reads
	// the TLS layer needs of it: the key a member id must present, whether a key is any member's,
	// and whether the node takes an unknown key to hear a pushed ledger (peer.Trust.BindCommitted).
	// From then on the committed rows decide who may connect.
	BindTrust func(keyOf func(id string) (string, bool), known func(keyID string) bool, receptive func() bool)
	// Dial replaces the dial of every channel, including Raft; the harness's fault layer.
	Dial peer.Dialer
	// ClusterIdentity is --cluster-identity (cluster.RaftConfig.ClusterIdentity); empty, a joining
	// node binds itself to the first cluster that admits it.
	ClusterIdentity string
	// OnBound is called when such a node binds itself to a cluster, with its identity, so the
	// server prints it on its console and in its log; nil prints nothing.
	OnBound func(clusterIdentity string)
	// StateRange overrides the state-level range the node declares; nil takes the build's.
	// A test sets it to stand in for a build at another level.
	StateRange *cluster.StateRange
	// RingFormats adds ring format numbers for state levels the build's table has no row for, or
	// replaces rows; nil takes the build's table. A test sets it beside StateRange to stand in for
	// a build that declares a level above this build's.
	RingFormats map[uint8]int
	// InsecureTestOnly lets a test run without TLS or key binding. A node refuses to open
	// without TLS and TLSAny unless it is set.
	InsecureTestOnly bool
	// Join starts the node without bootstrapping: it waits for a leader to Join it.
	Join bool
	// WCTimeout is replication.wc_timeout_ms; 0 takes one second.
	WCTimeout time.Duration
	// StopDrain is replication.stop_drain_ms: the budget of a clean stop, from its start, for the
	// leadership handover and the drain together. 0 does not wait.
	StopDrain time.Duration
	// RaftHeartbeat, RaftElection and RaftLease are the Raft library's three timers; 0 takes
	// config.DefaultClusterConfig's (400 ms heartbeat and election, 300 ms lease). The server sets them from
	// cluster.raft_heartbeat_ms, raft_election_ms and raft_leader_lease_ms, which is why they are
	// separate: an operator may set a heartbeat and an election timeout that differ. The library
	// needs the election at least the heartbeat and the lease at most it, which config.ValidateTimings
	// refuses before the node opens.
	RaftHeartbeat, RaftElection, RaftLease time.Duration
	// RaftLogger receives the Raft library's log; nil logs warnings to stderr.
	RaftLogger hclog.Logger
	// WrapLog, when set, wraps the node's retained log for the owner write path and the
	// replication stream: a test uses it to make appends fail like a full disk.
	WrapLog func(Log) Log
	// WrapLink, when set, wraps the data channel the replicator sends WRITEs, acknowledgements and
	// catch-up requests on: a seam for tests that fail or record a copy's acknowledgement.
	WrapLink func(Link) Link
	// WrapCutWalk, when set, wraps the link the armed log cut asks the other copies through: a test counts
	// the calls, records the lane or holds an answer.
	WrapCutWalk func(CutWalkLink) CutWalkLink
	// OnError receives errors of background work that has no caller; nil drops them.
	OnError func(error)
	// Seed holds the replication.seed_* and incoming_seeds_max bounds of the seed channel;
	// a zero field takes the config default.
	Seed SeedOptions
	// Limits bound what the internode port holds for callers: connections before routing,
	// per channel connections and requests in flight, idle and frame deadlines, and the
	// Raft channel's connections. A zero field takes the config default.
	Limits PeerLimits
	// ProposalBudget bounds how long a cluster command waits for a Raft leader to take it,
	// across leader changes; 0 takes 30 seconds.
	ProposalBudget time.Duration
	// MembershipLocked is cluster.allow_membership being false: every membership statement is
	// refused here and, when this node leads, on the leader. The zero value allows membership
	// changes, which is the default in cluster mode.
	MembershipLocked bool
	// UngatedDeferredPairsTestOnly switches the deferred-pair gate off: a pair whose boot replay
	// has not finished answers its peers from its low applied position, as it did before the
	// gate. It exists for the harness experiment that shows what the gate removes and is never
	// set by a server.
	UngatedDeferredPairsTestOnly bool
	// HoldActivation stops this node from asking the leader to activate it while it is joining or down.
	// A test that keeps a joiner joining, or a down member down, sets it; a server never does.
	HoldActivation bool
	// HoldSeedReports stops this node's reporter from deriving and sending seed bits; the
	// reseed's one-slot clear still goes out. A test that needs an exact state_seq sets it,
	// because the reporter's SEEDED and RETIRE proposals move state_seq in the background;
	// a server never does.
	HoldSeedReports bool
	// CatchUpChunkRecords bounds the records of one catch-up chunk this node serves; 0 takes
	// the replicator's default (1,024). A test lowers it so a short log spans several
	// chunks; a server never sets it.
	CatchUpChunkRecords int
	// ForwardCatchUpCap replaces the cap on how long a request about a database this node does not
	// know waits for the node to apply what the cluster committed; 0 keeps the default (2 s). A test
	// raises it to tell a wait that ends when the state arrives from one that runs out the cap; a
	// server never sets it.
	ForwardCatchUpCap time.Duration
	// BeforeSupervisorWork, when set, runs in every supervisor step before the step's control
	// calls (the voter reconcile, the activation ask and what follows them). A test makes it
	// wait to stand in for a slow control call or a slow disk on a loaded host (BUG-0808); a
	// server never sets it.
	BeforeSupervisorWork func(ctx context.Context)
	// ApplyGate, when set, is called with the command kind before this node's state machine
	// applies each committed command (cluster.RaftConfig.ApplyGate); a gate that blocks holds the
	// node's applied state where it is while its Raft log still takes and acknowledges entries.
	// It is a test seam: the harness's HoldApply holds the node's state machine;
	// a server never sets it, which TestNoProductionFileSetsApplyGate enforces.
	ApplyGate func(kind byte)
	// NoStallHandOver keeps a leader whose state machine has stopped covering the commit index
	// leading: it refuses grants and its own rounds as before and never hands leadership over. A
	// test that holds the leader's apply and needs it to stay leader sets it; a server never does.
	NoStallHandOver bool
	// BeforePublish, when set, is called by the schema publisher on the state machine's goroutine
	// after a schema bump was applied and before the bump is published over the pairs, so a node can
	// be held between the committed schema version and the published one (BUG-1186). A server never
	// sets it.
	BeforePublish func(dbID uint64, to int64)
	// BeforeReadIndexAsk, when set, is called at the start of every read-index ask this node makes,
	// on the round's own goroutine: a test parks a round or commits an unrelated change per round
	// (BUG-1186). A server never sets it.
	BeforeReadIndexAsk func()
	// OnLeaseRenewal, when set, is called by the lease renewer with every renewal this node's
	// lease accepts: a test's lease trace. It runs
	// on the renewer's goroutine and must return at once. A server never sets it.
	OnLeaseRenewal func(LeaseRenewal)
	// BeforeReverseRepair, when set, runs at the start of every reverse-index repair pass (BUG-0938)
	// and may wait: a test holds the pass to order a write before the repair's own writes. A server
	// never sets it.
	BeforeReverseRepair func(ctx context.Context)
	// BeforeJoinerPromotion, when set, runs before the leader promotes an active joiner whose vote
	// waited for its activation; an error it returns stands for a promotion the library refused (the
	// way PromoteWithin is refused on a slow disk), which the leader retries on its own. A test sets
	// it; a server never does.
	BeforeJoinerPromotion func(id string) error
	// BeforeJoinerRegistration, when set, runs after the leader added a joiner to the Raft
	// configuration and before it proposes the joiner's row; an error it returns stands for a
	// registration the cluster refused or a leader change cut (BUG-0971). A test sets it; a server
	// never does.
	BeforeJoinerRegistration func(id string) error
	// BeforeSeedPass, when set, runs before every reconcile pass of the seeding driver that has a new
	// state_seq to work on, with that state_seq, and may wait. A test holds a joiner's pass so the
	// pairs' records appear after the reporter's last look, the order that lost a joiner's report
	// (see the reporter's Run), or records the state_seq each pass judged. A server never sets it.
	BeforeSeedPass func(ctx context.Context, stateSeq uint64)
	// SeedStore, when set, wraps the store the node's reconciler works on, before the reconciler
	// exists. A test injects a store fault with it, because the reconciler's driver goroutine reads
	// the store from the moment the node opens, so swapping it afterwards races. A server never sets it.
	SeedStore func(Store) Store
	// HoldPromotionRetry stops the leader's own retry of a promotion (retryJoinerPromotions), so a test
	// sees the promotion the activation makes by itself. A server never sets it.
	HoldPromotionRetry bool
	// Pepper is where the node keeps the cluster's password key, auth.cluster.pepper. A server
	// always sets it; nil keeps no key (the node runs no fetcher and answers every
	// PEPPER_REQUEST "not held"), which most harness tests use.
	Pepper PepperFile
	// BeforePepperFetch, when set, runs before each PEPPER_REQUEST this node sends; an error stops
	// that ask, as if the member had not answered. A test uses it to hold a joiner without the
	// key; a server never sets it.
	BeforePepperFetch func(ctx context.Context, member string) error
}

// errStarting is what a node answers a peer that reaches it before it finished opening.
var errStarting = errors.New("this node is still opening; retry shortly")

// clusterParts are the pieces a networked node has beyond a one-voter one.
type clusterParts struct {
	opts ClusterOptions
	// node is the Node these parts belong to, for the applied-state hooks (own member return).
	node *Node
	// ownMember follows this node's committed row across applied states.
	ownMember ownMemberWatch
	// unwired is set while the parts are being built: Raft may apply states during OpenRaft
	// before peers() assigns the replicator and catch-up queue, and the apply hook must not read
	// those half-built fields until wiring finishes. Zero value is wired, for hand-built test nodes.
	unwired atomic.Bool
	// returnUnoffered says this node's return from down was applied and its copy pairs are not
	// offered yet: set on the FSM goroutine, cleared by whichever offers them once wired.
	returnUnoffered atomic.Bool
	// suspectBelow is the database id below which this node's pairs are suspect until
	// proved: raised at boot and whenever this node returns from down.
	suspectBelow atomic.Uint64
	// ownRow keeps ownChangeSeq, from onApply, for the activation rule (ownRowWatch).
	ownRow ownRowWatch
	net    *peer.Network
	links  *peerLinks
	// cutWalk is the link the armed log cut asks the other copies through: links, or a test's wrapper of it.
	cutWalk CutWalkLink
	// positions answers the catch-up source's position queries in batch rounds (BUG-0973).
	positions *positionCoalescer
	// catchUps runs a copy's own catch-up for the pairs the reconcile pass asks one for (BUG-0972
	// part B); built beside the supervisor, which steps it.
	catchUps *catchUpQueue
	repl     *Replicator
	seed     *SeedSource
	// dumps holds the node's dump snapshots; its reaper runs with the seed source's sweep,
	// and stop closes it after the peer network.
	dumps *DumpPins
	// seeding is set by Node.peers while the library may already be applying the restarted
	// node's log on the FSM goroutine, whose hook reads it: an atomic pointer, nil until set
	// (BUG-0755).
	seeding atomic.Pointer[seedParts]
	// reporter sends this node's seed bits through the relay; startCluster sets it before the
	// node serves, so no frame reaches the reseed hook first.
	reporter *seedReporter
	// gate decides when a retired copy's range may go; startCluster sets it with the reporter.
	gate *gateDriver
	ctrl *control.Control
	// leaderState counts this node's own lease rounds as leader and their G1 refusals; a test reads
	// them, nothing exports them as a metric.
	leaderState leaderStateCounts
	relays      relayLedger
	// pepper holds the cluster's password key; nil when ClusterOptions.Pepper is nil.
	pepper *pepperKeeper
	// users is signalled, without blocking, after every applied command: the server's user-table
	// follower reads the table when woken. Capacity 1, so wakes coalesce.
	users chan struct{}
	// membership, membershipSlot, counter, lastActivationAsk, activationAsks and activationHeld
	// belong to the membership commands (membership.go). activationHeld is true while this joiner's
	// ask is held by the RF 1 refusal and that refusal has been reported.
	membership     membershipLedger
	membershipSlot chan struct{}
	// promotionSilent is when the retry may ask a member that did not answer again. Only the retry,
	// which runs one at a time (supervisor.retrying), reads or writes it.
	promotionSilent   map[string]time.Time
	counter           membershipCounter
	lastActivationAsk atomic.Int64
	activationAsks    atomic.Int64
	activationHeld    atomic.Bool
	// ledgerPushed is when this leader last pushed the ledger to each member id
	// (Node.pushLedgerTo), so a member it cannot reach is pushed once per ledgerPushEvery.
	ledgerPushed sync.Map
	lease        *controlLease
	super        *supervisor
	// readIndex shares one read-index ask among concurrent logins (users_readindex.go).
	readIndex readIndexFlight
	// readIndexAsks counts the asks readIndexOnce made, a node-level figure (never per bucket) that a
	// test reads to tell a request that started a round from one that did not (ReadIndexAsks).
	readIndexAsks atomic.Int64
	// pacedRounds shares one paced round among the refusals that wait at the same time, and pacedAsk is
	// when the last one began, in Unix nanoseconds (entry_catchup.go). One of each per node, never per
	// bucket. Only refusals enter pacedRounds, so only they wait out the spacing.
	pacedRounds readIndexFlight
	pacedAsk    atomic.Int64
	serving     atomic.Bool
	// tailsChecked is the supervisor's tailsShipped, readable from a stop: this node has queued the
	// tail of every pair it owns, so what its copies lack is known.
	tailsChecked atomic.Bool
	// admittedAt is the state_seq the member that admitted this node held when it did, recorded
	// only for a node that held no cluster state then (BUG-0877). Such a node applies the
	// cluster's log from the start, and every state below this one is history from before it
	// held anything, in which its row may say active (a replaced node); the seeding driver
	// judges no pair against those states. 0 when the node was not admitted on an empty
	// directory. Memory only: see Node.seedFloor.
	admittedAt atomic.Uint64
	// forwardCatchUpCap overrides forwardCatchUpWait; tests set it before serving a frame, 0 keeps the default.
	forwardCatchUpCap time.Duration
	wake              chan struct{}
	leaseCfg          atomic.Pointer[machine.LeaseConfig]
	// epochs are the committed states at each epoch change not yet fed to the handoff.
	epochMu         sync.Mutex
	epochs          []cluster.ClusterState
	lastQueuedEpoch int64
	lastQueuedDBs   []databaseRFPair
	// rf is the node's Raft seat as the network's goroutines see it: they start before
	// Raft opens, so they read it through this pointer, never through Node.raft.
	rf     atomic.Pointer[cluster.Raft]
	ctx    context.Context
	cancel context.CancelFunc
	runWG  sync.WaitGroup
}

// warn writes a one-line operator hint to the Raft logger (stderr at WARN when none is set). It
// is not routed through OnError, which a test treats as a failure and a killed peer would trip.
func (c *clusterParts) warn(message string) {
	logger := c.opts.RaftLogger
	if logger == nil {
		logger = hclog.New(&hclog.LoggerOptions{Name: "peer", Level: hclog.Warn, Output: os.Stderr})
	}
	logger.Warn(message)
}

// errorLine writes a line about this node itself that an operator must act on (the dead row of
// BUG-1115) at ERROR, above the WARN lines about peers in the same log: this node serves nothing
// until the statement the line carries is run. A nil logger writes to stderr at ERROR.
func (c *clusterParts) errorLine(message string) {
	logger := c.opts.RaftLogger
	if logger == nil {
		logger = hclog.New(&hclog.LoggerOptions{Name: "peer", Level: hclog.Error, Output: os.Stderr})
	}
	logger.Error(message)
}

// notePepper writes a cluster password key line at Info: its creation, a hand-out, a refusal, a
// wrong key moved aside. No line ever carries the key's bytes (clusterpepper prints only its kid).
func (c *clusterParts) notePepper(line string) {
	logger := c.opts.RaftLogger
	if logger == nil {
		logger = hclog.New(&hclog.LoggerOptions{Name: "pepper", Level: hclog.Info, Output: os.Stderr})
	}
	logger.Info(line)
}

// noteCatchUp writes a progress line of the copy catch-up queue at Info: when a node starts catching
// pairs up after a restart or a storm of gaps, while it still is, and when it is done (BUG-0991).
// The lines do not name the queue: the logger does (BUG-0993 printed it twice).
func (c *clusterParts) noteCatchUp(line string) {
	if c.opts.RaftLogger != nil {
		c.opts.RaftLogger.Named("catch-up").Info(line)
		return
	}
	hclog.New(&hclog.LoggerOptions{Name: "catch-up", Level: hclog.Info, Output: os.Stderr}).Info(line)
}

func (c *clusterParts) report(err error) {
	// A peer in backoff is the transport working as designed, not news.
	if c.opts.OnError != nil && err != nil && !errors.Is(err, peer.ErrBackoff) {
		c.opts.OnError(err)
	}
}

// onApply is the Raft apply hook. It runs on the FSM goroutine right after each applied
// command, so the state it reads is exactly that command's. It queues the state whenever
// the epoch moved: the handoff must be fed every committed epoch in order, and the
// supervisor, which wakes later, may otherwise see only the latest of several.
func (c *clusterParts) onApply() {
	if parts := c.seeding.Load(); parts != nil {
		parts.signal()
	}
	if rf := c.rf.Load(); rf != nil {
		state := rf.State()
		c.ownRow.observe(state)
		if c.node != nil {
			c.node.observeOwnRow(state)
		}
		c.queueState(state)
		if c.pepper != nil {
			c.notePepperKID(rf.Users().PepperKID)
		}
	}
	select {
	case c.users <- struct{}{}:
	default:
	}
	c.signal()
}

// queueState queues state when it is the first of a new epoch or when its database list
// (ids and RFs) differs from the last queued one. The second rule matters when a follower
// applies a create database and the next epoch move before its supervisor runs: without the
// state in between the handoff never learns the database existed at the previous epoch and
// opens its pairs with no barrier (BUG-0747). The comparison allocates only on a change.
func (c *clusterParts) queueState(state cluster.ClusterState) {
	c.epochMu.Lock()
	defer c.epochMu.Unlock()
	if state.Epoch == c.lastQueuedEpoch && sameDatabaseRF(c.lastQueuedDBs, state.Databases) {
		return
	}
	c.lastQueuedEpoch = state.Epoch
	c.lastQueuedDBs = c.lastQueuedDBs[:0]
	for _, db := range state.Databases {
		c.lastQueuedDBs = append(c.lastQueuedDBs, databaseRFPair{id: db.ID, rf: db.RF})
	}
	c.epochs = append(c.epochs, state)
}

// databaseRFPair is a database's id and replication factor, all the handoff reads of it.
type databaseRFPair struct {
	id int64
	rf int32
}

func sameDatabaseRF(known []databaseRFPair, databases []cluster.Database) bool {
	if len(known) != len(databases) {
		return false
	}
	for i, db := range databases {
		if known[i].id != db.ID || known[i].rf != db.RF {
			return false
		}
	}
	return true
}

// takeEpochs returns the queued states in the order they committed and empties the queue.
func (c *clusterParts) takeEpochs() []cluster.ClusterState {
	c.epochMu.Lock()
	defer c.epochMu.Unlock()
	out := c.epochs
	c.epochs = nil
	return out
}

// signal wakes the supervisor without blocking.
func (c *clusterParts) signal() {
	select {
	case c.wake <- struct{}{}:
	default:
	}
}

// ownMemberWatch follows this node's committed row across applied states to notice its own down
// commit and its return from down. observe runs on the FSM goroutine only.
type ownMemberWatch struct {
	seen      bool
	seq       int64
	state     cluster.MemberState
	liveSince int64
}

// observe notes one applied state and reports a down commit, a return from down (or, after a jump
// over epochs, a changed live_since_epoch), and the first state of this process.
func (w *ownMemberWatch) observe(self string, state cluster.ClusterState) (down, returned, first bool) {
	if w.seen && state.StateSeq == w.seq {
		return false, false, false
	}
	first = !w.seen
	jump := w.seen && state.StateSeq != w.seq+1
	member, found := reconcileMember(state, self)
	if found {
		live := member.State == cluster.MemberActive || member.State == cluster.MemberLeaving
		if member.State == cluster.MemberDown && (first || w.state != cluster.MemberDown || jump) {
			down = true
		}
		if w.seen && live {
			prevLive := w.state == cluster.MemberActive || w.state == cluster.MemberLeaving
			if w.state == cluster.MemberDown && !prevLive {
				returned = true
			}
			if jump && member.LiveSinceEpoch != w.liveSince {
				returned = true
			}
		}
	}
	w.seen, w.seq = true, state.StateSeq
	if found {
		w.state, w.liveSince = member.State, member.LiveSinceEpoch
	} else {
		w.state, w.liveSince = cluster.MemberDown, 0
	}
	return down, returned, first
}

// suspectBoundary is the first database id at or above which a pair is not suspect: the committed
// allocator, or one past the highest database the state lists (a hand-built state may carry 0).
func suspectBoundary(state cluster.ClusterState) uint64 {
	var boundary uint64
	if state.NextDatabaseID > 0 {
		boundary = uint64(state.NextDatabaseID)
	}
	for _, db := range state.Databases {
		if db.ID < 0 {
			continue
		}
		if next := uint64(db.ID) + 1; next > boundary {
			boundary = next
		}
	}
	return boundary
}

// observeOwnRow applies the mark rules to one applied state: this node's committed down drops
// every current mark; at boot and on a return from down suspectBelow rises to every database
// that existed then, and every copy pair is offered to the catch-up queue again.
func (n *Node) observeOwnRow(state cluster.ClusterState) {
	if n.cl == nil {
		return
	}
	down, returned, first := n.cl.ownMember.observe(n.cfg.NodeID, state)
	wired := !n.cl.unwired.Load()
	if wired && (down || returned) && n.cl.repl != nil {
		n.cl.repl.dropCurrentMarks()
	}
	if first || returned {
		n.raiseSuspectBelow(state)
	}
	if returned {
		// A return replayed in OpenRaft comes before the catch-up queue exists: kept, not dropped,
		// and offered at the first applied state once wired or when the node starts. Its marks
		// need no drop: a new process has none.
		n.cl.returnUnoffered.Store(true)
	}
	n.offerUnofferedReturn(state)
}

// offerUnofferedReturn offers every copy pair at state when a return from down is still owed
// its offer and the parts are wired. The flag is set before unwired is read and swapped after
// it is cleared, so a return applied while wiring finishes is offered exactly once.
func (n *Node) offerUnofferedReturn(state cluster.ClusterState) {
	if !n.cl.unwired.Load() && n.cl.returnUnoffered.Swap(false) {
		n.offerCopyPairs(state)
	}
}

// raiseSuspectBelow raises this node's suspectBelow to the databases that exist in state.
func (n *Node) raiseSuspectBelow(state cluster.ClusterState) {
	if n.cl == nil {
		return
	}
	boundary := suspectBoundary(state)
	for {
		cur := n.cl.suspectBelow.Load()
		if boundary <= cur || n.cl.suspectBelow.CompareAndSwap(cur, boundary) {
			return
		}
	}
}

// offerCopyPairs offers every pair this node copies at state to the catch-up queue again: a node
// back from down has missed whatever its owner wrote meanwhile, record-less pairs included.
func (n *Node) offerCopyPairs(state cluster.ClusterState) {
	if n.cl == nil || n.cl.catchUps == nil {
		return
	}
	table := cluster.BuildTable(state)
	for _, db := range state.Databases {
		if db.RF <= 0 {
			continue
		}
		for slot := 0; slot < storage.SlotCount; slot++ {
			key := pairKey{slot: uint16(slot), db: uint64(db.ID)}
			if isCopy(table, int(db.RF), key.slot, n.cfg.NodeID) {
				n.cl.catchUps.Offer(key)
			}
		}
	}
}

// peerNet opens the internode network before Raft, because Raft listens on its channel.
func (n *Node) peerNet() error {
	opts := n.cfg.Cluster
	if opts.Listener == nil {
		return errors.New("opening a networked node needs ClusterOptions.Listener: the node's internode listener, wrapped in pinned TLS (peer.Trust.Listener)")
	}
	if !opts.InsecureTestOnly && (opts.TLS == nil || opts.TLSAny == nil) {
		return errors.Join(errors.New("a networked node needs ClusterOptions.TLS and ClusterOptions.TLSAny: without mutual TLS held to the members' committed keys the internode port would trust any caller. Build them from the node's peer.Trust"), opts.Listener.Close())
	}
	ctx, cancel := context.WithCancel(context.Background())
	parts := &clusterParts{node: n, ownRow: ownRowWatch{self: n.cfg.NodeID}, opts: *opts, forwardCatchUpCap: opts.ForwardCatchUpCap, wake: make(chan struct{}, 1), users: make(chan struct{}, 1), ctx: ctx, cancel: cancel, membershipSlot: make(chan struct{}, 1)}
	parts.unwired.Store(true)
	// A witness keeps no password key: its file, if one was left from an earlier
	// life as a data node, is not read.
	if opts.Pepper != nil && !n.cfg.Witness {
		keeper, err := newPepperKeeper(opts.Pepper)
		if err != nil {
			cancel()
			return errors.Join(err, opts.Listener.Close())
		}
		keeper.log = parts.notePepper
		parts.pepper = keeper
	}
	n.cl = parts
	network, err := peer.New(peer.Config{
		Self: n.cfg.NodeID, Listener: opts.Listener, TLS: opts.TLS, TLSAny: opts.TLSAny, Dial: opts.Dial,
		IDAt: func(addr string) (string, bool, error) {
			if rf := parts.rf.Load(); rf != nil {
				return rf.IDAt(addr)
			}
			return "", false, nil
		},
		Hello: n.hello,
		Warn:  func(message string) { parts.warn(message) },
		Addr: func(id string) (string, bool) {
			if rf := parts.rf.Load(); rf != nil {
				return rf.DialAddr(id)
			}
			return "", false
		},
		Admit: func(h transport.Handshake) error {
			if rf := parts.rf.Load(); rf != nil {
				return rf.AdmitPeer(h, true)
			}
			return errStarting
		},
		Data: n.serveData, Control: n.serveControl,
		Identity: n.serveIdentity,
		// The identity channel admits on the key alone: a node that is not a member yet
		// is asked who it is, and answers before it holds any cluster state.
		IdentityAdmit: func(h transport.Handshake) error {
			if rf := parts.rf.Load(); rf != nil {
				return rf.AdmitIdentity(h)
			}
			// Before Raft opens nothing can say at the handshake whose key is whose: a node is
			// started with its own key only. The caller is let through to serveIdentity, which
			// reads its request and answers "still opening; retry shortly" only to a caller the
			// ledger it pushed authenticates, and drops every other one with no answer
			// (BUG-0912: an operator's join right after the start is told to retry; nobody else
			// learns that a node is opening).
			return nil
		},
		MuxLimits: opts.Limits.mux(), PeerLimits: opts.Limits.channel(),
		Seed: n.serveSeed, SeedLimits: transport.ChannelLimits{MaxConns: opts.Seed.MaxConns, Idle: opts.Seed.withDefaults().Idle},
		// Half the idle limit this node serves under (the cluster runs one setting), so a pooled
		// connection is redialled before the owner closes it.
		ConnMaxIdle: opts.Limits.withDefaults().Idle / 2,
	})
	if err != nil {
		cancel()
		return errors.Join(err, opts.Listener.Close())
	}
	parts.net = network
	return nil
}

// stateRange is the range this node advertises and answers identity requests with: the Raft's once it
// exists (the declared range with Writes derived from the applied cluster version), else the
// declared one for a node that holds no state yet.
func (n *Node) stateRange() cluster.StateRange {
	if n.cl == nil {
		return cluster.BuildStateRange().WritingAt(0)
	}
	if rf := n.cl.rf.Load(); rf != nil {
		return rf.Range()
	}
	return declaredRange(&n.cl.opts).WritingAt(0)
}

// declaredRange is the range a node with these options declares: the override, else the build's.
func declaredRange(opts *ClusterOptions) cluster.StateRange {
	if opts != nil && opts.StateRange != nil {
		return *opts.StateRange
	}
	return cluster.BuildStateRange()
}

// ringFormatsOf is the level-to-format table a node opens with: the build's, with the test
// override on top.
func ringFormatsOf(opts *ClusterOptions) map[uint8]int {
	if opts == nil || opts.RingFormats == nil {
		return ringFormatOfLevel
	}
	rows := make(map[uint8]int, len(ringFormatOfLevel)+len(opts.RingFormats))
	for level, format := range ringFormatOfLevel {
		rows[level] = format
	}
	for level, format := range opts.RingFormats {
		rows[level] = format
	}
	return rows
}

// RefusedPeers lists the peers this node's acceptors turned away for a state range that does not
// overlap its own; nil before the node's Raft group is open.
func (n *Node) RefusedPeers() []cluster.RefusedPeer {
	if n.cl == nil {
		return nil
	}
	if rf := n.cl.rf.Load(); rf != nil {
		return rf.RefusedPeers()
	}
	return nil
}

func (n *Node) hello() transport.Handshake {
	if rf := n.cl.rf.Load(); rf != nil {
		return rf.Identity()
	}
	return n.stateRange().Stamp(transport.Handshake{NodeID: n.cfg.NodeID, Incarnation: uint64(n.incarnation)})
}

// peerSet is everything of the node that talks to another node, in one place so wire()
// swaps it as a unit.
type peerSet struct {
	link        HandoffLink
	catchUp     HandoffCatchUp
	drain       HandoffDrain
	reads       ReadForwarder
	writes      WriteForwarder
	replication Replication
	decls       DeclarationReader
	lease       ServeChecker
	slots       SlotStates
	reachable   func(slot uint16, db uint64) bool
	// notReady says why the pair's seed record is not ready ("" when it is); nil on a node with no seed records.
	notReady func(slot uint16, db uint64) string
	// advancer moves a pair's record on a networked node; nil takes the Writer's default.
	advancer PairAdvancer
}

// peers returns the one-voter set (NoPeers, NoCopies, the node's own lease) or, for a
// networked node, the real transport over the same interfaces.
func (n *Node) peers(applier Applier, window machine.WindowConfig) (peerSet, error) {
	local := NewLocalDeclarationReader(n.kv, n.cfg.NodeID, n.ringAdvice()).WithVouch(n.pairs, n.topology.Published, n.vouchRefusal)
	if n.cl == nil {
		return peerSet{
			link: NoPeers{}, catchUp: NoPeers{}, drain: NoPeers{}, reads: NoPeers{}, replication: NoCopies{}, decls: local,
			lease: NewServedLease(machine.LeaseConfig{}), slots: SingleVoterSlots{Topology: n.topology},
			reachable: func(uint16, uint64) bool { return false },
		}, nil
	}
	c := n.cl
	c.suspectBelow.Store(suspectBoundary(n.raft.State()))
	c.links = &peerLinks{self: n.cfg.NodeID, net: c.net, hello: n.hello, decl: n.declarationOf, version: func() uint8 { return n.raft.ClusterVersion() }}
	c.positions = newPositionCoalescer(c.ctx, linkCallTimeout, c.links)
	c.cutWalk = c.links
	if n.cl.opts.WrapCutWalk != nil {
		c.cutWalk = n.cl.opts.WrapCutWalk(c.cutWalk)
	}
	var streamLink Link = c.links
	if n.cl.opts.WrapLink != nil {
		streamLink = n.cl.opts.WrapLink(streamLink)
	}
	var err error
	c.repl, err = NewReplicator(ReplicatorConfig{
		Self: n.cfg.NodeID, Committed: func() uint64 { return n.topology.Committed() }, ClusterVersion: func() uint8 { return n.raft.ClusterVersion() }, Pairs: n.pairs, Log: n.logFor(), KV: n.stores,
		Applier: applier, Advancer: copyAdvancer{seeding: &c.seeding}, Link: streamLink, Seeds: nodeSeeder{node: n}, Copies: n.copiesOf, VisitCopies: n.visitCopies, Owner: n.ownerOf, CatchUpSource: n.catchUpSource, OnHorizon: n.noteHorizon,
		FloorCursor: func(uint16, uint64) uint64 {
			first, err := n.wal.FirstSequence()
			if err != nil {
				return 1
			}
			return max(first, 1)
		},
		SchemaReady: n.copySchemaReady,
		Deferred:    n.pairDeferred,
		Ready: func(slot uint16, db uint64) bool { // c.seeding is built after the replicator
			parts := c.seeding.Load()
			return parts != nil && replicaReady(recordSlots{parts: parts})(slot, db)
		},
		Window:         n.cfg.ReplWindow,
		DedupeWindow:   window,
		Buffer:         n.buffers,
		RequestCatchUp: n.startCatchUp,
		ChunkRecords:   c.opts.CatchUpChunkRecords,
		MarkBehind:     func(epoch uint64) { c.lease.MarkBehind(epoch, false) },
		Behind:         func(committed uint64) bool { _, behind := c.lease.BehindEpoch(committed); return behind },
		OnError:        c.report,
	})
	if err != nil {
		return peerSet{}, fmt.Errorf("building the replicator: %w", err)
	}
	c.links.onAck = c.repl.OnWriteAck
	n.floors.add(c.repl.PinnedFloors)
	parts := n.newSeedParts(applier, window)
	c.seeding.Store(parts)
	view := recordSlots{parts: parts}
	slots := SlotStates(view)
	c.seed = n.newSeedSource(view)
	c.dumps = n.newDumpPins()
	c.super = newSupervisor(n)
	c.catchUps = n.newCatchUpQueue()
	c.unwired.Store(false)
	initial := initialLeaseConfig()
	c.leaseCfg.Store(&initial)
	ctrl, err := n.newControl()
	if err != nil {
		// New refuses only a zero StepDown, which newControl sets; a failure here is a bug.
		c.report(err)
	}
	c.ctrl = ctrl
	c.lease = &controlLease{ctrl: ctrl, clock: bootclock.New(), cfg: func() machine.LeaseConfig { return *c.leaseCfg.Load() }}
	return peerSet{
		link: c.links, catchUp: c.repl, drain: c.repl, reads: c.links, writes: c.links, replication: c.repl,
		decls: networkDeclarations{self: n.cfg.NodeID, local: local, links: c.links, miss: n.missRefusal, missInSection: n.missRefusalInSection, wait: n.awaitMissHold, warn: n.warnMissRefused}, lease: c.lease, slots: slots,
		reachable: func(slot uint16, db uint64) bool { return c.super.peerReachable(n.pairs.Snapshot(slot, db).Peer) },
		notReady: func(slot uint16, db uint64) string {
			// The Writer's admission seam (Write and held): a pair the node admits, a record-less
			// one on an active node included, orders; the advancer then creates its record or
			// refuses it against the target set.
			if view.Admits(slot, db) {
				return ""
			}
			return notReadyCause(view.State(slot, db))
		},
		advancer: seedAwareAdvancer{recon: parts.recon},
	}, nil
}

// afterServingStarts, when set, runs in startCluster right after the node begins serving: the seam a
// test uses to read the seeding view at that point, because the window between the two
// statements cannot be observed from outside. Nil in production.
var afterServingStarts func(*Node)

// startCluster starts the replicator and the supervisor and opens the node to its peers.
func (n *Node) startCluster() {
	c := n.cl
	parts := c.seeding.Load()
	c.reporter = newSeedReporter(seedReportDeps{
		Self:      n.cfg.NodeID,
		Committed: n.raft.State,
		Record: func(slot uint16, db uint64) (uint8, bool) {
			record, found := parts.recon.Record(slot, db)
			return record.State, found
		},
		Records: parts.recon.Records,
		Send: func(ctx context.Context, kind byte, body []byte) error {
			_, err := n.propose(ctx, kind, body)
			return err
		},
		OnError: c.report,
		Now:     time.Now,
		Passes:  parts.passes.Load,
		Hold:    c.opts.HoldSeedReports,
	})
	parts.hooks.BeforeReset = func(ctx context.Context, slot uint16, db uint64) error {
		return c.reporter.Clear(ctx, db, slot)
	}
	c.gate = newGateDriver(gateDeps{
		Self: n.cfg.NodeID, Recon: parts.recon, Committed: n.raft.State, Epoch: n.topology.Committed,
		Ask: c.links.QueryPosition, Delete: parts.puller.deleteRangeUnsynced, Sync: n.kv.Sync, Queue: parts.puller.Queue,
		Report: c.reporter, OnError: c.report, Deferred: n.own.isDeferred, Diverged: n.raft.IsDiverged,
	})
	// The view is installed before any goroutine below starts and before serving is set: it is
	// built from parts that exist already, so a status seeding call that finds the node serving
	// finds the engine's view, not the empty NoSeeding one, whatever the goroutines have done.
	n.SetSeedingView(newNodeSeedingView(n))
	if n.startsPepperFetcher() {
		c.pepper.ask = c.ctrl.RequestPepper
		c.runWG.Add(1)
		go func() {
			defer c.runWG.Done()
			n.runPepperFetcher(c.ctx)
		}()
	}
	c.runWG.Add(9)
	go func() {
		defer c.runWG.Done()
		c.seed.Run(c.ctx)
	}()
	go func() {
		defer c.runWG.Done()
		c.dumps.Run(c.ctx)
	}()
	go func() {
		defer c.runWG.Done()
		c.catchUps.Run(c.ctx)
	}()
	go func() {
		defer c.runWG.Done()
		c.seeding.Load().puller.Run(c.ctx)
	}()
	go func() {
		defer c.runWG.Done()
		n.runSeedDriver(c.ctx)
	}()
	go func() {
		defer c.runWG.Done()
		c.repl.Run(c.ctx)
	}()
	// A restored Raft snapshot gives a state before the supervisor's first step: its lease settings
	// are stored before the supervisor can store newer ones and before serving starts (BUG-1162). With
	// no snapshot, the settings stay unknown until the first noteState.
	if n.raft.StateSeq() > 0 {
		restored := leaseConfigOf(n.raft.State(), n.cfg.NodeID)
		c.leaseCfg.Store(&restored)
	}
	go func() {
		defer c.runWG.Done()
		c.super.run(c.ctx)
	}()
	go func() {
		defer c.runWG.Done()
		c.reporter.Run(c.ctx)
	}()
	go func() {
		defer c.runWG.Done()
		c.gate.Run(c.ctx)
	}()
	// A return applied in OpenRaft with no state applied since wiring is offered here.
	n.offerUnofferedReturn(n.raft.State())
	c.serving.Store(true)
	if afterServingStarts != nil {
		afterServingStarts(n)
	}
	c.seeding.Load().signal()
	c.signal()
}

// forwardWrite sends a write this node may not order to the owner, once: the hop count is set
// to one, so the owner refuses NOT_OWNER rather than forwarding again. A refusal of the owner
// that may be a race with a membership change comes back marked (racedForward), for the resend
// in nodeSender.Write (BUG-1028). What is sent, and what is still refused, is forwardTo's.
func (n *Node) forwardWrite(ctx context.Context, req WriteRequest) (WriteAnswer, error) {
	if req.Hop >= 1 {
		return WriteAnswer{}, &cluster.Error{Code: cluster.CodeNotOwner, Message: fmt.Sprintf(
			"this node does not own slot %d of database %d and the write was already forwarded once. Nothing was written. Refresh the topology and send the write to the owner", req.Slot, req.DBID)}
	}
	owner, ok := n.ownerOf(req.Slot, req.DBID)
	if !ok || owner == n.cfg.NodeID {
		if info, known := n.topology.Database(req.DBID); known && isDownCopy(n.topology.Table(), info.RF, req.Slot, n.cfg.NodeID) {
			return WriteAnswer{}, notApplied(&cluster.Error{Code: cluster.CodeUnavailable, Message: downCopyText(
				fmt.Sprintf("slot %d of database %d", req.Slot, req.DBID), n.cfg.NodeID, "Nothing was written.")})
		}
		return WriteAnswer{}, notApplied(&cluster.Error{Code: cluster.CodeUnavailable, Message: fmt.Sprintf(
			"slot %d of database %d has no owner this node can forward to (every copy is down). Nothing was written. Run 'nodes' to see which members are down", req.Slot, req.DBID)})
	}
	return n.forwardTo(ctx, owner, req)
}

// forwardTo sends req to owner, the member forwardWrite chose, with the hop counted.
//
// A closure cannot cross the wire. A claim's sink delivers messages to this node's memory and stays
// refused: the client sends a claim to the key's owner. A drop's or an alter's read-modify-write
// crosses as the data it is built from (WriteRequest.RewriteSpec, FORWARD_REWRITE), and the owner
// builds the same closure and runs it under its pair lock, so those statements complete through
// any member. That needs every member to know the kind, so below the cluster version that carries
// it nothing new is sent and the refusal is the one from before it existed; this is the one place
// the level is read. A rewrite with no spec is refused the same way.
//
// A forward keeps its caller's deadline, and the sweep loop has none: its request sets
// ForwardBound, which bounds the one peer call, so a silent owner costs the loop one timeout.
func (n *Node) forwardTo(ctx context.Context, owner string, req WriteRequest) (WriteAnswer, error) {
	rewrites := req.Rewrite != nil
	sendable := rewrites && req.RewriteSpec != nil && cluster.RequireFeature(n.raft.ClusterVersion(), cluster.FeatureForwardedRewrite) == nil
	if req.ClaimSink != nil || (rewrites && !sendable) {
		return WriteAnswer{}, &cluster.Error{Code: cluster.CodeNotOwner, Message: fmt.Sprintf(
			"%s owns the declaration or the document this statement rewrites (slot %d of database %d), and a statement that rewrites it cannot be forwarded. Nothing was written. Connect to %s and run it there", owner, req.Slot, req.DBID, owner)}
	}
	req.Hop = 1
	if !rewrites {
		answer, err := n.writes.ForwardWrite(ctx, owner, req)
		answer.ServedBy = owner
		return answer, markRacedForward(err)
	}
	if req.ForwardBound > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, req.ForwardBound)
		defer cancel()
	}
	answer, err := n.writes.ForwardRewrite(ctx, owner, req)
	answer.ServedBy = owner
	return answer, markRacedForward(err)
}

// logFor is the retained log the write path and the stream use: the node's own, or the
// wrapped one a test installed.
func (n *Node) logFor() Log {
	if n.cl != nil && n.cl.opts.WrapLog != nil {
		return n.cl.opts.WrapLog(n.wal)
	}
	return n.wal
}

// declarationOf is the declaration a bucket is read under, from the node's own cache.
func (n *Node) declarationOf(db, bucketID uint64) (machine.Declaration, bool) {
	view := n.schema.View(db, bucketID)
	return view.Decl, view.Present
}

// holdRestarted is PairOwnershipConfig.Hold: the first touch of a pair after a restart asks
// the Handoff to hold it if this node owns it. The replication factor and the epoch come
// from the committed state, which already holds a database created at the current epoch.
//
// It stays undecided until the node's own log is applied and the Handoff was fed the state
// applied now: a hold opened earlier would keep the stop bound of a state the replay or the
// supervisor had not yet passed, and a barrier never changes its bound (BUG-0813).
//
// A pair the Handoff says can be no restart pair (a lone member, a database created after boot) is
// decided at once: it opens no barrier, so no stop bound is read (BUG-0987).
func (n *Node) holdRestarted(slot uint16, db uint64) (held, decided bool) {
	if !n.raft.StateLoaded() {
		return false, false
	}
	info, epoch, ok := n.topology.DatabaseAtEpoch(db)
	if !ok {
		return false, false
	}
	if n.handoff.RestartFree(db, epoch) {
		return false, true
	}
	if !n.handoff.SawState(n.raft.StateSeq()) {
		return false, false
	}
	return n.handoff.RestartHold(slot, db, info.RF, epoch)
}

// undecidedCause is the refusal cause while a restarted node does not yet know which pairs it
// owns: the same condition holdRestarted answers undecided for. "" for a node that did not
// restart or has decided.
func (n *Node) undecidedCause() string {
	if !n.restarted {
		return ""
	}
	return restartUndecidedCause(n.raft.StateLoaded(), n.handoff.SawState(n.raft.StateSeq()))
}

// bootedBefore reports whether a previous process of this node had joined a cluster: the
// Raft directory held state, or the store holds pair records. Either alone is enough, so
// a node that lost its Raft directory but kept its data is still not taken for a new one.
// A node with no cluster has no other owner to wait for, so it never holds.
func (n *Node) bootedBefore() (bool, error) {
	if n.cl == nil {
		return false, nil
	}
	if n.raft.Restarted() {
		return true, nil
	}
	snapshot := n.kv.NewSnapshot()
	defer snapshot.Discard()
	lower := storage.NodeKey(storage.NSSeedState)
	iter := snapshot.NewIterator(storage.IterOptions{Lower: lower, Upper: keyRangeEnd(lower)})
	defer iter.Close()
	iter.Seek(lower)
	if err := iter.Err(); err != nil {
		return false, fmt.Errorf("looking for pair records from an earlier boot: %w", err)
	}
	return iter.Valid(), nil
}

// copiesOf lists the other nodes that hold the pair and are not down.
func (n *Node) copiesOf(slot uint16, db uint64) []string {
	info, ok := n.topology.Database(db)
	if !ok {
		return nil
	}
	var out []string
	for _, member := range n.topology.Table().Copies(slot, info.RF) {
		if member.ID != n.cfg.NodeID && member.State != cluster.MemberDown {
			out = append(out, member.ID)
		}
	}
	return out
}

// visitCopies is copiesOf without the slice, for the scan that asks it for every pair.
func (n *Node) visitCopies(slot uint16, db uint64, visit func(id string)) {
	info, ok := n.topology.Database(db)
	if !ok {
		return
	}
	n.topology.Table().ForEachLiveCopy(slot, info.RF, n.cfg.NodeID, visit)
}

func (n *Node) ownerOf(slot uint16, db uint64) (string, bool) {
	info, ok := n.topology.Database(db)
	if !ok {
		return "", false
	}
	return n.topology.Table().OwnerID(slot, info.RF)
}

// catchUpSource chooses where a catch-up reads from: the reachable copy that holds the
// highest position for the pair, asked by POSITION_QUERY, provided it is beyond this
// copy's own. A copy that fell behind its owner picks the owner; the new owner of a pair
// whose old owner died picks the surviving copy that has the most, so failover prefers a survivor
// with the record and the table stays the same on every node. Catching up from a node that is behind
// would be read as a divergent tail, which is why a node is asked for its position first and never
// assumed to be ahead.
//
// Besides the copies, every member that left the copy set and still holds the pair's SEEDED
// bit is asked (Handoff.Holders): an activation adds a copy before that copy holds the data,
// so the copy the activation retired may be the only one with the acknowledged writes, and the
// new owner's target may be its position (BUG-0834). The copies are listed first, so on a tie
// the owner stays the source.
//
// The queries go through the node's positionCoalescer, so the catch-ups a restart runs by the
// thousand share one POSITION_BATCH_QUERY round per peer and database, each answered by a round sent
// after it asked (BUG-0973).
//
// known is the positions the handoff's Tick already holds for the pair (Handoff.advance), nil for
// none. A member it names is not asked again to find that no copy is ahead: the Tick's batch
// asked it after the pair's old owner was proved stopped, for the hold this catch-up runs for,
// and since then nobody orders on the pair, so its position can rise only to what another
// candidate already answered or by a record its stopped owner never acknowledged; the pair's
// target rests on the same answers. They never choose the source: when the answers show a copy
// ahead, each copy the batch had ahead is asked again (a copy at or behind this node's position
// cannot be chosen, and the batch's answer says so) and the source is the furthest of the
// fresh answers, so a copy that moved after the batch is still read from the right member
// (BUG-1049, BUG-1032 cause 5). A copy not named by the batch is asked as before.
//
// This narrows BUG-0926's rule on purpose, from "a copy that does not answer" to "a copy that did
// not answer the batch": a member that answered the batch and cannot be reached now is not asked,
// so it no longer keeps the pair held. Its answer came after the stop proof, when the old owner's
// lease had run out, so it bounds every acknowledged record that member holds.
func (n *Node) catchUpSource(slot uint16, db uint64, known PairPositions) (string, error) {
	if len(known) == 0 {
		return n.catchUpSourceVia(n.cl.positions, slot, db)
	}
	first := &knownFirst{known: known, rest: n.cl.positions}
	source, err := n.catchUpSourceVia(first, slot, db)
	if err != nil || first.used == 0 {
		// Nobody is ahead, a copy the batch did not answer for is silent, or every candidate was
		// asked just now: the answer stands as it would have without known.
		return source, err
	}
	// Only a copy the batch had ahead of this one can be the source, so only those are asked
	// again; a copy the batch had at or behind this node's position stays on its answer, and a
	// restart's pairs that are behind no longer cost a round to every copy (BUG-1032, cause 5).
	own := n.pairs.Snapshot(slot, db).AppliedPos
	again := &knownFirst{known: known, rest: n.cl.positions, askAgain: func(reply PositionReply) bool {
		return own.Less(reply.AppliedPos)
	}}
	return n.catchUpSourceVia(again, slot, db)
}

// knownFirst answers a position query from the positions the caller already holds and asks rest
// for a member they do not name, or whose known answer askAgain says to refresh. used counts the
// answers it gave from known.
type knownFirst struct {
	known    PairPositions
	rest     positionAsker
	askAgain func(PositionReply) bool
	used     int
}

// QueryPosition implements positionAsker.
func (k *knownFirst) QueryPosition(ctx context.Context, peer string, query PositionQuery) (PositionReply, error) {
	reply, held := k.known[peer]
	if !held || (k.askAgain != nil && k.askAgain(reply)) {
		return k.rest.QueryPosition(ctx, peer, query)
	}
	k.used++
	return reply, nil
}

// HandoffBatchStats returns how many position batches this node's restart-hold proofs sent, and
// how many came back late or failed (BUG-0973).
func (n *Node) HandoffBatchStats() HandoffBatchStats { return n.handoff.BatchStats() }

// HandoffHoldCounts counts the pairs of database db this node's Handoff holds (BUG-0973): on-demand
// detail, O(held pairs).
func (n *Node) HandoffHoldCounts(db uint64) HandoffHoldCounts { return n.handoff.HoldCounts(db) }

// positionAsker is the one call catchUpSourceVia makes: a peer's position of one pair, from the
// node's positionCoalescer or, in a unit test, a fake.
type positionAsker interface {
	QueryPosition(ctx context.Context, peer string, query PositionQuery) (PositionReply, error)
}

// catchUpSourceVia is catchUpSource asking through links, so a unit test can answer the
// queries without a peer network.
func (n *Node) catchUpSourceVia(links positionAsker, slot uint16, db uint64) (string, error) {
	own := n.pairs.Snapshot(slot, db).AppliedPos
	candidates := n.copiesOf(slot, db)
	for _, id := range n.handoff.Holders(slot, db) {
		if !slices.Contains(candidates, id) {
			candidates = append(candidates, id)
		}
	}
	var offers []catchUpOffer
	var silent []silentCopy
	for _, id := range candidates {
		ctx, cancel := context.WithTimeout(n.cl.ctx, linkCallTimeout)
		reply, err := links.QueryPosition(ctx, id, PositionQuery{Slot: slot, DB: db})
		cancel()
		if err != nil {
			silent = append(silent, silentCopy{ID: id, Err: err})
			continue // unreachable: not a source
		}
		offers = append(offers, catchUpOffer{ID: id, Reply: reply})
	}
	if len(silent) > 0 && !n.ownerAnswered(slot, db, offers) {
		// A live copy that did not answer may be ahead of every one that did, with a degraded
		// write only it holds: reaching the best answer would mark the pair current on no evidence
		// and let a new owner open behind it (BUG-0926). A copy that is not the owner reads from
		// the owner, which ordered every write of the epoch, whatever another copy does.
		return "", &catchUpSourceError{Slot: slot, DB: db, Silent: silent}
	}
	best, found := chooseCatchUpSource(own, offers)
	if found {
		return best, nil
	}
	return "", &noCatchUpSourceError{ownerReady: n.ownerAnswered(slot, db, offers)}
}

// silentCopy is a candidate source whose position query failed, and how.
type silentCopy struct {
	ID  string
	Err error
}

// catchUpSourceError is Node.catchUpSourceVia's refusal to take a source while a copy did not
// answer. It keeps each silent copy's own error, so a caller judging one member (the catch-up
// queue's gate, BUG-1008) reads that member's error and not another copy's reply in the same chain.
type catchUpSourceError struct {
	Slot   uint16
	DB     uint64
	Silent []silentCopy
}

func (e *catchUpSourceError) Error() string {
	return fmt.Sprintf("%d of the copies of slot %d of database %d did not answer, so no catch-up source is taken and the pair is not taken as current; the catch-up asks again: %s",
		len(e.Silent), e.Slot, e.DB, errors.Join(e.Unwrap()...))
}

// Unwrap keeps every silent copy's error reachable to errors.Is and errors.As.
func (e *catchUpSourceError) Unwrap() []error {
	errs := make([]error, len(e.Silent))
	for i, member := range e.Silent {
		errs[i] = member.Err
	}
	return errs
}

// memberAnswered says whether member answered the position query: it is not among the silent, or
// its failure is a peer's own answer (an error frame, a coded refusal) and not a dial or deadline.
func (e *catchUpSourceError) memberAnswered(member string) bool {
	for _, silent := range e.Silent {
		if silent.ID == member {
			return peerAnswered(silent.Err)
		}
	}
	return true
}

// ownerAnswered reports whether the pair's owner is another node that answered as a ready copy:
// the one source a copy may catch up from while another copy is silent.
func (n *Node) ownerAnswered(slot uint16, db uint64, offers []catchUpOffer) bool {
	owner, ok := n.ownerOf(slot, db)
	if !ok || owner == n.cfg.NodeID {
		return false
	}
	return slices.ContainsFunc(offers, func(offer catchUpOffer) bool {
		return offer.ID == owner && offer.Reply.State == PositionStateReady
	})
}

// catchUpOffer is one copy's answer to POSITION_QUERY.
type catchUpOffer struct {
	ID    string
	Reply PositionReply
}

// chooseCatchUpSource picks the member with the highest position beyond own whose reply is
// evidence, as handoff.positionOf reads it: ready, or retired (out of the copy set, nothing
// deleted yet, its log still serves a catch-up: BUG-0834). A seeding one reports the cut and
// holds no log for it, and a retiring one has started deleting.
func chooseCatchUpSource(own cluster.Position, offers []catchUpOffer) (string, bool) {
	best, bestPos := "", own
	for _, offer := range offers {
		evidence := offer.Reply.State == PositionStateReady || offer.Reply.State == PositionStateRetired
		if evidence && bestPos.Less(offer.Reply.AppliedPos) {
			best, bestPos = offer.ID, offer.Reply.AppliedPos
		}
	}
	return best, best != ""
}

// controlLease is the node's lease for a networked node: the control channel's own lease
// machine, so a grant the renewer accepts is the one the writer checks.
type controlLease struct {
	ctrl   *control.Control
	cfg    func() machine.LeaseConfig
	clock  bootclock.Clock
	quorum atomic.Pointer[quorumStamped]
	behind behindMark
}

// quorumStamped is the last confirmed voter majority: the start of the round that confirmed it
// and the heartbeat that round ran under. The two are one value so a reader never pairs one
// round's start with another's heartbeat.
type quorumStamped struct {
	at, heartbeat time.Duration
}

// MarkBehind implements BehindMarker.
func (l *controlLease) MarkBehind(epoch uint64, fromClient bool) {
	if fromClient {
		l.behind.MarkClient(epoch, l.clock.BootNow())
		return
	}
	l.behind.MarkMember(epoch, l.clock.BootNow())
}

// BehindEpoch implements BehindReporter.
func (l *controlLease) BehindEpoch(committed uint64) (uint64, bool) {
	return l.behind.Behind(committed, l.clock.BootNow())
}

// confirmEpoch is the word of a lease grantor asked at sentAt that the cluster is at epoch:
// a mark above it that was set before the ask was never real.
func (l *controlLease) confirmEpoch(epoch uint64, sentAt time.Duration) {
	l.behind.Confirm(epoch, sentAt)
}

// quorumAgeHeartbeats is the quorum bound in lease-renewal intervals: a node that has not
// confirmed a voter majority for this many heartbeats (the leader by VerifyLeader, a
// follower by an accepted grant, which the leader gives only after its own quorum round)
// answers NO_QUORUM although its lease may still be valid. The interval counts from the start
// of the last round that confirmed one (noteQuorum), so a round's own duration is part of the
// age: two rounds in a row that each take more than about two and a half heartbeats leave a
// window of NO_QUORUM before the second returns. A leader's check can take two answers of a slow
// voter, so five heartbeats ride out answers up to about 100 ms late, and at 120 ms late refuse
// a few writes in an occasional run; three refused most of them with every voter up (bug-1260).
//
// The bound is also how long a node cut off from the majority goes on acknowledging writes, and
// the majority side does not have those: a larger one loses more of them. The owner accepted
// 500 ms at the defaults (heartbeat 100 ms, step_down 2000 ms), a quarter of the step_down window.
//
// The heartbeat it counts is the larger of the one in force now and the one the last confirming
// round ran under: the renewer sleeps the heartbeat it read at its round's start, so lowerings
// applied during that sleep must not age the last round past the bound before the next one starts
// (the same rule as the lease machine's tick gap).
const quorumAgeHeartbeats = 5

// quorumBound is the age bound under cfg for the last confirmed round, stamp (nil before any).
func quorumBound(cfg machine.LeaseConfig, stamp *quorumStamped) time.Duration {
	if stamp == nil {
		return quorumAgeHeartbeats * cfg.Heartbeat
	}
	return quorumAgeHeartbeats * max(stamp.heartbeat, cfg.Heartbeat)
}

// QuorumLost implements QuorumReporter.
func (l *controlLease) QuorumLost() bool {
	cfg := l.cfg()
	if cfg.Members == 1 {
		return false
	}
	// Settings not known yet (Members 0) are not a cluster of one: they wait for a round like any
	// other, and the lease refuses meanwhile.
	stamp := l.quorum.Load()
	if stamp == nil {
		return false // no round yet: the lease itself is not valid either
	}
	return l.clock.BootNow()-stamp.at > quorumBound(cfg, stamp)
}

// noteQuorum records that a voter majority was confirmed by a round that started at start, a
// reading of the lease clock. The age counts from the start, not from the round's return
// (BUG-1012): every answer of that round was given after start (the leader's VerifyLeader runs
// after the tick, and a grantor runs its own after the LEASE_REQ sent at start arrives), so
// start is the latest instant the round proves a majority for no matter how long it took. The
// renewer's rounds are serial and each starts after the one before, so the stamp never moves back.
// heartbeat is the one the round ran under (quorumAgeHeartbeats).
func (l *controlLease) noteQuorum(start, heartbeat time.Duration) {
	l.quorum.Store(&quorumStamped{at: start, heartbeat: heartbeat})
}

// QuorumAge implements QuorumReporter: how long ago a voter majority was last confirmed (the time
// since the start of the last round that confirmed one) and the bound QuorumLost tests that age
// against, so the NO_QUORUM text can print both (BUG-1016).
func (l *controlLease) QuorumAge() (age, bound time.Duration, dated bool) {
	stamp := l.quorum.Load()
	bound = quorumBound(l.cfg(), stamp)
	if stamp == nil {
		return 0, bound, false
	}
	return l.clock.BootNow() - stamp.at, bound, true
}

// initialLeaseConfig is the lease settings a process runs on until it has noted a committed state:
// Members 0, not known yet, under which the lease refuses every event (machine.LeaseState.Apply).
// It is not Members 1, a cluster of one, which needs no lease: a restarted node on that answered a
// Local copy read with no lease ever granted (BUG-1162).
func initialLeaseConfig() machine.LeaseConfig { return machine.LeaseConfig{} }

// Serve implements ServeChecker.
func (l *controlLease) Serve(check machine.ServeCheck) machine.LeaseDecision {
	decision := l.ctrl.Apply(check, l.cfg())
	if _, behind := l.behind.Behind(check.CommittedEpoch, l.clock.BootNow()); behind {
		// Seeing a later epoch stops serving at once, before the FSM applies it. The
		// refusal is the lease's.
		decision.Valid, decision.Behind = false, true
	}
	return decision
}

// newRenewer builds the node's lease renewer; the supervisor starts it once Raft and the control
// channel are open.
func (n *Node) newRenewer() *renewer {
	c := n.cl
	return newRenewer(renewerDeps{
		Self: n.cfg.NodeID, Clock: bootclock.New(), Control: c.ctrl, Seat: raftLeaseSeat{n.raft}, Lease: c.lease,
		NoStallHandOver: c.opts.NoStallHandOver, Counts: &c.leaderState,
		Config:    func() machine.LeaseConfig { return *c.leaseCfg.Load() },
		Committed: n.topology.Committed,
		Applied:   n.leaseApplied,
		Report:    c.report,
		Warn:      c.warn,
		Renewed:   c.opts.OnLeaseRenewal,
		// The handoff's clock is the same boot clock (bootclock), so the receipt time is comparable.
		GrantorApplied: n.handoff.NoteGrantorApplied,
	})
}

// raftLeaseSeat is the node's Raft seat as the renewer reads it: LeaderStateApplied also names the
// log index the FSM is missing.
type raftLeaseSeat struct{ *cluster.Raft }

// LeaderStateApplied is cluster.Raft.LeaderStateMissing.
func (s raftLeaseSeat) LeaderStateApplied() (bool, uint64) { return s.LeaderStateMissing() }

// leaseApplied reads this node's applied state once for the renewer, in place (Raft.LeaseView): O(1)
// in the database count per round.
func (n *Node) leaseApplied() leaseApplied {
	view := n.raft.LeaseView(n.cfg.NodeID)
	return leaseApplied{
		StateSeq: view.StateSeq, LoweredSeq: view.PriorStopBoundSeq,
		SelfServing: view.SelfServing, OwnChangeSeq: n.cl.ownRow.changeSeq.Load(),
	}
}

// LeaseSettingsSeq is the state_seq of the committed state this node's lease settings were last
// read from (machine.LeaseConfig.StateSeq, set by the supervisor's noteState): a renewal round
// runs on those settings, which can lag the state this node applied. 0 before the first state, and
// on a node without a cluster. For tests and diagnostics.
func (n *Node) LeaseSettingsSeq() int64 {
	if n.cl == nil {
		return 0
	}
	return n.cl.leaseCfg.Load().StateSeq
}

// wallClock is the lease's wall reading; only differences are used.
func wallClock() time.Duration { return time.Duration(time.Now().UnixNano()) }

// serveCheckNow builds the serve-time re-check: the boot reading and, beside it, the wall reading
// the lease compares against the last tick (BUG-1178). Every answer path builds its check here, so
// none can ask the lease with the boot clock alone. A nil wall sends no reading.
func serveCheckNow(boot machine.Clock, wall func() time.Duration, committed uint64) machine.ServeCheck {
	check := machine.ServeCheck{At: boot.BootNow(), CommittedEpoch: committed}
	if wall != nil {
		check.Wall = wall()
	}
	return check
}

// grantStepDown is the step_down_ms a lease grant must meet (control.Config.StepDown).
const grantStepDown = 2 * time.Second

// newControl builds the control channel once Raft is open.
func (n *Node) newControl() (*control.Control, error) {
	return control.New(control.Config{
		SelfID: n.cfg.NodeID, StepDown: grantStepDown, Clock: bootclock.New(), Wall: wallClock,
		Committed: func() (uint64, uint64) { return uint64(n.topology.Committed()), uint64(n.raft.StateSeq()) },
		Term:      n.raft.Term,
		State: func() cluster.MemberState {
			for _, m := range n.raft.State().Members {
				if m.ID == n.cfg.NodeID {
					return m.State
				}
			}
			return cluster.MemberJoining
		},
		// A grant waits for nothing but the quorum round, and is refused at once by a leader whose
		// FSM does not cover what the cluster committed (G1; it starts the term's barrier when that is
		// what is missing), so no renewal is held behind the FSM. A follower's read index
		// (Node.UsersReadIndex) is a request of its own, READ_INDEX_REQ, answered only once the term's
		// barrier has applied; it is refused at once before that, so it never holds the control
		// connection a renewal needs.
		VerifyLeader:       func(context.Context) (time.Duration, error) { return n.raft.VerifyLeader() },
		LeaderStateApplied: n.raft.LeaderStateApplied,
		Lowering: func() (int64, int64) {
			applied := n.leaseApplied()
			return applied.StateSeq, applied.LoweredSeq
		},
		ReadIndex: func(context.Context) (uint64, error) {
			seq, err := n.raft.ReadIndexIfApplied()
			return uint64(seq), err
		},
		Hello: n.hello,
		Leader: func() (string, bool) {
			id := n.raft.Leader()
			return id, id != ""
		},
		Members: n.raft.PeerIDs,
		Addr:    n.raft.DialAddr,
		Dial: func(ctx context.Context, member, addr string) (net.Conn, error) {
			return n.cl.net.DialControl(ctx, member, addr)
		},
		RequestSent:    func(ev machine.RequestSent) { n.cl.ctrl.Apply(ev, *n.cl.leaseCfg.Load()) },
		ReportReceived: func(ev machine.ReportReceived) { n.cl.super.onReport(ev) },
		NoticeReceived: func(uint64, uint64) { n.cl.signal() },
		Relay:          n.serveRelay,
		Membership:     n.serveMembershipRelay,
		Pepper:         n.servePepper,
		VoteSign:       n.serveVoteSign,
	})
}

// stopCluster ends the supervisor, the replicator, catch-ups and the network.
func (n *Node) stopCluster() error {
	c := n.cl
	if c == nil {
		return nil
	}
	c.serving.Store(false)
	// From here this node refuses what its copies send, so a write still waiting for an
	// acknowledgement would wait for nothing and then blame the copy (BUG-1003). A node whose
	// open was refused closes before its writer exists.
	if n.writer != nil {
		n.writer.StopWaiting()
	}
	if parts := c.seeding.Load(); parts != nil {
		parts.puller.Close()
	}
	c.cancel()
	c.runWG.Wait()
	// After the supervisor, whose Tick starts the position batches, and before the peer network
	// they ride: a batch a Tick stopped waiting for keeps running until this ends it (BUG-1032).
	// A node whose open was refused has no Handoff.
	if n.handoff != nil {
		n.handoff.Close()
	}
	// Before the control connections close: a read-index round still running uses them, and its
	// goroutine outlives the login that started it. The paced flight first: a round of it waits
	// on a round of readIndex.
	c.pacedRounds.close()
	c.readIndex.close()
	var errs []error
	if c.repl != nil {
		c.repl.Close()
	}
	// After the replicator: a catch-up it still runs may ask for a source, and a round started
	// after the wait would be an Add after Wait. The node's context has ended, so a round ends at once.
	if c.positions != nil {
		c.positions.wait()
	}
	if c.ctrl != nil {
		errs = append(errs, c.ctrl.Close())
	}
	if c.net != nil {
		errs = append(errs, c.net.Close())
	}
	if c.seed != nil {
		c.seed.Close()
	}
	// After the peer network: no peer read arrives, and the driver listener closed before
	// Node.Close, so Close waits only for store reads already running.
	if c.dumps != nil {
		c.dumps.Close()
	}
	return errors.Join(errs...)
}

// startCatchUp asks for a catch-up of one pair from its owner: a copy that saw a gap asks for the
// records it missed. It offers the pair to the copy catch-up queue (BUG-0991) instead of running
// the catch-up on a goroutine of its own, so however many pairs gap at once, after a restart of
// every member, at most catchUpWorkers catch-ups are in flight, a failed one backs off and is
// retried, and its error is counted rather than reported per attempt. The run is still a copy's
// catch-up (Replicator.CatchUpAsCopy): it ends when this node becomes the pair's owner, and the
// handoff's own catch-up cancels it and waits for it before it runs. A pair new to the queue is
// handed at once when a worker is free, so a lone gap does not wait for the next supervisor step.
func (n *Node) startCatchUp(slot uint16, db uint64) {
	if n.cl.catchUps.OfferGap(pairKey{slot, db}) {
		n.cl.catchUps.Step()
	}
}

// ---- the node's own membership API -------------------------------------------------

// Identity is how the cluster names this node: its id, incarnation, internode address and
// the address drivers connect to, when it has one.
func (n *Node) Identity() cluster.Member {
	member := cluster.Member{ID: n.cfg.NodeID, Incarnation: n.incarnation, DataAddr: n.dataAddr(), Witness: n.cfg.Witness}
	if n.cl != nil {
		member.ClientAddr = n.cfg.ClientAddr
	}
	return member
}

// dataAddr is the address this node tells its peers to dial: the configured Advertise, else
// the address its peer listener is bound to (a founder's wildcard bind becomes loopback); empty for a one-voter node, which has no peers.
func (n *Node) dataAddr() string {
	if n.cl == nil {
		return ""
	}
	if n.cfg.Advertise != "" {
		return n.cfg.Advertise
	}
	bound := n.cl.net.Addr().String()
	if n.cl.opts.Join {
		return bound
	}
	// A founder dials nobody, so a wildcard bind is seated at loopback on the same port; a joiner is
	// dialled back and keeps the wildcard, which the cluster then refuses with the fix named.
	if host, port, err := net.SplitHostPort(bound); err == nil {
		if ip := net.ParseIP(host); host == "" || (ip != nil && ip.IsUnspecified()) {
			return net.JoinHostPort("127.0.0.1", port)
		}
	}
	return bound
}

// updateOwnAddress lets a restarted sole member change its own advertised address, and logs what
// it did: an info line for a change, a warning when it is configured at an address a member with
// peers cannot move to. A change that cannot be committed fails the open, so the start that
// follows finishes it from what the disk holds.
func (n *Node) updateOwnAddress() error {
	outcome, err := n.raft.UpdateOwnAddress()
	if err != nil {
		return fmt.Errorf("changing this node's own address: %w", err)
	}
	if outcome.Updated {
		slog.Info(fmt.Sprintf("cluster: node %s was committed at %s and is now at %s; its row and its Raft seat were updated (it is the only member, so no peer held the old address)",
			n.cfg.NodeID, outcome.OldAddr, outcome.NewAddr))
	}
	switch {
	case outcome.Warning != "" && outcome.Provisional:
		// Judged before the log tail replayed: it may be about an address the cluster has moved on from.
		slog.Info("cluster: " + outcome.Warning)
	case outcome.Warning != "":
		slog.Warn("cluster: " + outcome.Warning)
	}
	return nil
}

// LeaseValid reports whether a keyed request would find this node's lease valid now.
func (n *Node) LeaseValid() bool { return n.live.LeaseValid() }

// QuorumLost reports whether a keyed request would be refused NO_QUORUM now: the lease can
// be valid while the last confirmed voter-majority round is older than the quorum bound.
func (n *Node) QuorumLost() bool {
	reporter, ok := n.lease.(QuorumReporter)
	return ok && reporter.QuorumLost()
}

// IsLeader reports whether this node is the Raft leader now.
func (n *Node) IsLeader() bool { return n.raft.IsLeader() }

// RaftTerm is this node's current Raft term, 0 when the library reports none.
func (n *Node) RaftTerm() uint64 { return n.raft.Term() }

// TransferLeadershipForTest asks this node, the leader, to hand leadership to voter id. A test
// moves leadership to the node it means to hold; a server never calls it.
func (n *Node) TransferLeadershipForTest(id string) error {
	return n.raft.TransferLeadershipForTest(id)
}

// LeaderChanges counts the times this node saw a different leader than the last one it saw,
// since it started: the first election counts, a moment with no leader does not.
func (n *Node) LeaderChanges() uint64 { return n.cl.super.leaderChanges.Load() }

// MemberStateCounts counts the committed members by state, read from the shared membership view.
func (n *Node) MemberStateCounts() map[cluster.MemberState]int {
	return countMemberStates(n.raft.MembershipView().Members)
}

// countMemberStates counts members by state: O(members), never per bucket.
func countMemberStates(members []cluster.Member) map[cluster.MemberState]int {
	counts := make(map[cluster.MemberState]int, 6)
	for _, member := range members {
		counts[member.State]++
	}
	return counts
}

// RingFormat is the ring data format number this node's FORMAT marker holds now.
func (n *Node) RingFormat() int { return int(n.format.live.Load()) }

// ClusterVersion is the cluster version the node has applied.
func (n *Node) ClusterVersion() uint8 { return n.raft.ClusterVersion() }

// LeaderID is the id of the leader this node knows, or empty.
func (n *Node) LeaderID() string { return n.raft.Leader() }

// VoterCount is how many voters the committed cluster state lists, 0 when it lists none yet. It
// shares the applied state's slice and copies nothing, so a refusal can print it per frame.
func (n *Node) VoterCount() int { return len(n.raft.MembershipView().Voters) }

// AwaitingAdmission reports whether this node opened to join with no Raft state and no member has
// admitted it yet (BUG-0870), so it refuses every peer connection but the identity channel.
func (n *Node) AwaitingAdmission() bool { return n.raft.AwaitingAdmission() }

// State is a copy of the committed cluster state this node has applied.
func (n *Node) State() cluster.ClusterState { return n.raft.State() }

// MintedAtOpen reports whether this process created the cluster: when it opened, the ring
// directory held no Raft state and this node bootstrapped it. A join and every restart report
// false, including a restart whose state has not loaded yet; a state's sequence cannot tell that
// restart from a mint, because both read as 0 (BUG-1122).
func (n *Node) MintedAtOpen() bool { return (n.cl == nil || !n.cl.opts.Join) && !n.raft.Restarted() }

// ClusterIdentityOnDisk is the cluster identity this node's directory recorded when it opened:
// the anchor of its newest snapshot with its log applied on top, "" for a directory that held no
// cluster state. A start-up line prints it while the live state has not loaded (BUG-1122).
func (n *Node) ClusterIdentityOnDisk() string { return n.raft.DiskAnchorKeyID() }

// SeatOf is the address the Raft library's configuration holds for member id: the one this node
// dials for it, which a member's committed row must agree with.
func (n *Node) SeatOf(id string) (string, bool, error) { return n.raft.SeatOf(id) }

// KeyOf is the key id a connection must have authenticated with to speak as node id, as this
// node holds it: from the committed member row, or what the node knew before it applied any state
// (cluster.Raft.KeyOf).
func (n *Node) KeyOf(id string) (keyID string, known bool) { return n.raft.KeyOf(id) }

// Users is the user table as this node has applied it, read without cloning the rest of the
// state. Its slices are shared with the committed state and must never be written.
func (n *Node) Users() cluster.UserView { return n.raft.Users() }

// UserTableChanged is signalled after each command this node applies (coalesced: at most one
// wake waits), so a reader of Users learns of a change without polling. It is nil on a node with
// no cluster, whose table never changes.
func (n *Node) UserTableChanged() <-chan struct{} {
	if n.cl == nil {
		return nil
	}
	return n.cl.users
}

// TakeRaftSnapshot writes a Raft snapshot of the applied state now, instead of at the library's
// next interval: a test that scans the snapshot files (the user store's no-pepper scan) needs one.
func (n *Node) TakeRaftSnapshot() error {
	if err := n.raft.TakeSnapshot(); err != nil {
		return fmt.Errorf("taking a Raft snapshot on %s: %w", n.cfg.NodeID, err)
	}
	return nil
}

// RaftLastIndex is the index of the last entry of this node's Raft log, for a test that bounds how fast
// an idle leader appends.
func (n *Node) RaftLastIndex() uint64 { return n.raft.LastLogIndex() }

// DropVoterForTest removes id from the Raft configuration and the committed voters, as a leave or a
// half-done replace-node does: a seat is free and the member row stays. A test frees a seat with it,
// because this build has no leave; a server never calls it.
func (n *Node) DropVoterForTest(id string) error {
	if _, err := n.raft.RemoveServer(id); err != nil {
		return fmt.Errorf("dropping the voter %s: %w", id, err)
	}
	return nil
}

// Promote makes a joined non-voter a voter.
func (n *Node) Promote(ctx context.Context, id string) error {
	if _, err := n.raft.PromoteWithin(id, n.cfg.Voters); err != nil {
		return fmt.Errorf("promoting %s: %w", id, err)
	}
	n.topology.Refresh()
	return nil
}

// Activate moves a member from joining to active, which ranks it. It is the activation gate
// itself (the seeding check below), the one call the join, the joiner's ask and the harness make. A joiner that still has
// pairs to pull is refused with ErrStillSeeding: ranking it first would make it the owner of
// a slot it holds no data for. The gate reads the committed SEEDED rows of the joiner's placing set, so it
// makes no round trip to the joiner.
func (n *Node) Activate(ctx context.Context, id string) error {
	if n.cl != nil {
		stateSeq, err := n.seededFor(id)
		if err != nil {
			return err
		}
		// The gate checked the copy sets of one state_seq. The activation is proposed with that
		// base_seq, so the FSM refuses it STATE_MOVED if anything committed since: an epoch
		// change, an RF change (which moves copy sets and not the epoch), or any other command.
		return n.setMemberStateAt(ctx, id, "active", stateSeq)
	}
	return n.setMemberState(ctx, id, "active")
}

// HoldSeedReports stops (true) or restarts (false) this node's reporter deriving and sending
// SEEDED and RETIRE, while every other node keeps reporting; the reseed's one-slot clear still
// goes out. A test holds one copy's bits clear with it while that copy serves; a server never
// calls it. It does nothing on a node with no cluster.
func (n *Node) HoldSeedReports(held bool) {
	if n.cl != nil {
		n.cl.reporter.paused.Store(held)
	}
}

// CheckSeeded runs the activation gate alone: it reads the committed SEEDED rows and asks the
// joiner nothing.
func (n *Node) CheckSeeded(_ context.Context, id string) error {
	_, err := n.seededFor(id)
	return err
}

// ActivateAtStateSeq is Activate with the state_seq the caller decided at. It does not rerun the
// gate: the caller ran it at stateSeq (see Activate), and the FSM refuses the proposal
// STATE_MOVED if anything committed since.
func (n *Node) ActivateAtStateSeq(ctx context.Context, id string, stateSeq int64) error {
	return n.setMemberStateAt(ctx, id, "active", stateSeq)
}

func (n *Node) setMemberState(ctx context.Context, id, state string) error {
	return n.setMemberStateAt(ctx, id, state, 0)
}

// setMemberStateAt proposes the member state against state_seq stateSeq, or against the
// current one (through the relay, which stamps again after STATE_MOVED) when stateSeq is 0. A
// fixed stateSeq is never stamped again: if the state moved, the FSM's STATE_MOVED is the
// answer.
func (n *Node) setMemberStateAt(ctx context.Context, id, state string, stateSeq int64) error {
	// The state word is a string, and removed is a revocation: it is committed only by the
	// removal statement, which builds its own command, never through this door.
	if state == cluster.MemberRemoved.String() {
		return fmt.Errorf("setting %s %s: a member is removed only by the removal statement, never by a state change", id, state)
	}
	elems := bsoncore.AppendStringElement(bsoncore.AppendStringElement(nil, "id", id), "state", state)
	// The command moves the member only from the state and incarnation this node sees, so a
	// repeat of it after the member moved on is refused instead of undoing the newer change.
	for _, m := range n.raft.State().Members {
		if m.ID == id {
			elems = append(elems, bsoncore.AppendStringElement(nil, "expect_state", m.State.String())...)
			elems = append(elems, bsoncore.AppendInt64Element(nil, "incarnation", m.Incarnation)...)
		}
	}
	body := bsoncore.BuildDocument(nil, elems)
	var err error
	if stateSeq == 0 {
		_, err = n.propose(ctx, cluster.CommandSetMemberState, body)
	} else {
		_, err = n.proposeAtSeq(ctx, cluster.CommandSetMemberState, body, uint64(stateSeq))
	}
	if err != nil {
		return fmt.Errorf("setting %s %s: %w", id, state, err)
	}
	return nil
}

// deadCommandBody builds the stage-2 command for id from one read of the members: dead,
// stamped expect_state=down with the incarnation of the down row. It reports false when the row
// is not down (replaced, back, removed, unknown): there is no down run to end, and stamping the
// state the row has now would let apply pass a decision made for an earlier row (BUG-0936).
func deadCommandBody(members []cluster.Member, id string) ([]byte, bool) {
	for _, m := range members {
		if m.ID != id {
			continue
		}
		if m.State != cluster.MemberDown {
			return nil, false
		}
		elems := bsoncore.AppendStringElement(bsoncore.AppendStringElement(nil, "id", id), "state", cluster.MemberDead.String())
		elems = bsoncore.AppendStringElement(elems, "expect_state", cluster.MemberDown.String())
		elems = bsoncore.AppendInt64Element(elems, "incarnation", m.Incarnation)
		return bsoncore.BuildDocument(nil, elems), true
	}
	return nil, false
}

// setMemberDead commits id dead if, and only if, the committed state this node reads (once)
// shows it down. It reports whether a command was proposed.
func (n *Node) setMemberDead(ctx context.Context, id string) (bool, error) {
	body, ok := deadCommandBody(n.raft.State().Members, id)
	if !ok {
		return false, nil
	}
	if _, err := n.propose(ctx, cluster.CommandSetMemberState, body); err != nil {
		return true, fmt.Errorf("setting %s dead: %w", id, err)
	}
	return true, nil
}

// SetSetting commits one cluster setting (heartbeat_ms, probe_interval_ms, ...). It applies
// only while the setting holds the value this node sees now.
func (n *Node) SetSetting(ctx context.Context, key string, millis int64) error {
	elems := bsoncore.AppendStringElement(nil, "key", key)
	current, _ := n.raft.State().Settings.Value(key)
	if key == "probe_failures" {
		elems = bsoncore.AppendInt32Element(elems, "value", int32(millis))
	} else {
		elems = bsoncore.AppendInt64Element(elems, "value", millis)
	}
	switch now := current.(type) {
	case int32:
		elems = bsoncore.AppendInt32Element(elems, "expect_value", now)
	case int64:
		elems = bsoncore.AppendInt64Element(elems, "expect_value", now)
	case bool:
		elems = bsoncore.AppendBooleanElement(elems, "expect_value", now)
	}
	if _, err := n.propose(ctx, cluster.CommandSetSetting, bsoncore.BuildDocument(nil, elems)); err != nil {
		return fmt.Errorf("setting %s to %d: %w", echoName(key), millis, err)
	}
	return nil
}

// SetBoolSetting commits one boolean cluster setting (stale_reads), the single-key SET_SETTING every
// 1.4 build applies. It carries the value this node sees as expect_value, so a flip proposed from a
// view another flip has overtaken is refused CONFLICT by the state machine instead of undoing it.
func (n *Node) SetBoolSetting(ctx context.Context, key string, on bool) error {
	current, known := n.raft.State().Settings.Value(key)
	now, isBool := current.(bool)
	if !known || !isBool {
		return &cluster.Error{Code: cluster.CodeInvalidArgument, Message: fmt.Sprintf(
			"setting %s is not a boolean cluster setting: stale_reads is the only one", echoName(key))}
	}
	elems := bsoncore.AppendStringElement(nil, "key", key)
	elems = bsoncore.AppendBooleanElement(elems, "value", on)
	elems = bsoncore.AppendBooleanElement(elems, "expect_value", now)
	if _, err := n.propose(ctx, cluster.CommandSetSetting, bsoncore.BuildDocument(nil, elems)); err != nil {
		return fmt.Errorf("setting %s to %t: %w", echoName(key), on, err)
	}
	return nil
}

// CreateDatabaseRF creates database name with rf copies of every slot.
func (n *Node) CreateDatabaseRF(ctx context.Context, name string, rf int) (uint64, error) {
	return n.CreateDatabaseWithStorage(ctx, name, rf, "")
}

// CreateDatabaseWithStorage creates database name with rf copies of every slot and the
// storage word "disk" or "memory"; "" is disk.
func (n *Node) CreateDatabaseWithStorage(ctx context.Context, name string, rf int, storage string) (uint64, error) {
	return n.CreateDatabaseWithOptions(ctx, CreateDatabaseRequest{Name: name, RF: rf, Storage: storage})
}

// CreateDatabaseRequest is a create database with every option it can carry.
type CreateDatabaseRequest struct {
	// Name is the database to create.
	Name string
	// RF is the number of copies of every slot.
	RF int
	// Storage is the storage word "disk" or "memory"; "" is disk.
	Storage string
	// Durability is the durability word "durable" or "buffered"; "" is durable.
	Durability string
}

// CreateDatabaseWithOptions creates a database as req says. The refusals the state machine holds
// for a buffered database run here first, with the same text, before anything is proposed, and a
// cluster below the level that carries durability refuses it with RequireFeature's text.
func (n *Node) CreateDatabaseWithOptions(ctx context.Context, req CreateDatabaseRequest) (uint64, error) {
	name, rf := req.Name, req.RF
	if err := databaseNameRefusal(name, n.cfg.StorageNames); err != nil {
		return 0, err
	}
	durability := cluster.DurabilityDurable
	if req.Durability != "" {
		parsed, err := cluster.ParseDurabilityWord(req.Durability)
		if err != nil {
			return 0, err
		}
		durability = parsed
	}
	if durability == cluster.DurabilityBuffered {
		if err := n.bufferedCreateRefusal(req); err != nil {
			return 0, err
		}
	}
	state := n.topology.Refresh()
	storageKind := cluster.StorageDisk
	if req.Storage == AdminStorageMemory {
		storageKind = cluster.StorageMemory
	}
	if err := cluster.CheckCreateRF1(state, name, rf, storageKind); err != nil {
		return 0, err
	}
	id := state.NextDatabaseID
	body := createDatabaseBody(name, id, rf, req.Storage, req.Durability)
	if _, err := n.propose(ctx, cluster.CommandCreateDatabase, body); err != nil {
		return 0, fmt.Errorf("creating database %q with %d copies: %w", name, rf, err)
	}
	return uint64(id), nil
}

// bufferedCreateRefusal runs the refusals of a buffered create in the state machine's order (memory,
// copies) and then asks the cluster version whether it carries durability.
func (n *Node) bufferedCreateRefusal(req CreateDatabaseRequest) error {
	if req.Storage == AdminStorageMemory {
		return &cluster.Error{Code: cluster.CodeInvalidArgument, Message: cluster.BufferedMemoryRefusal(req.Name)}
	}
	if req.RF > 1 {
		return &cluster.Error{Code: cluster.CodeInvalidArgument, Message: cluster.BufferedRFRefusal(req.Name, int32(req.RF))}
	}
	if err := cluster.RequireFeature(n.raft.ClusterVersion(), cluster.FeatureBufferedDurability); err != nil {
		return err
	}
	return nil
}

// createDatabaseBody is the create command body. The storage element is written only for a
// non-empty word, and the durability element only for a buffered database, so a create that names
// neither keeps the body every earlier build wrote.
func createDatabaseBody(name string, id int64, rf int, storage, durability string) []byte {
	parts := [][]byte{
		bsoncore.AppendStringElement(nil, "name", name),
		bsoncore.AppendInt64Element(nil, "id", id),
		bsoncore.AppendInt32Element(nil, "rf", int32(rf)),
		bsoncore.AppendInt64Element(nil, "schema_version", 1),
	}
	if storage != "" {
		parts = append(parts, bsoncore.AppendStringElement(nil, "storage", storage))
	}
	if durability == cluster.DurabilityWordBuffered {
		parts = append(parts, bsoncore.AppendStringElement(nil, "durability", durability))
	}
	return bsoncore.BuildDocument(nil, joinElements(parts...))
}

func joinElements(parts ...[]byte) []byte {
	var out []byte
	for _, part := range parts {
		out = append(out, part...)
	}
	return out
}

// LocalDoc is a document as one node's Badger holds it.
type LocalDoc struct {
	Slot  uint16
	EncID []byte
	// Fields are the stored values by field id (type byte then value).
	Fields map[uint16][]byte
}

// LocalDocument reads document id of bucket from this node's own Badger, whatever the
// table says: no gate, no forward. It is how a test proves a copy holds a document.
func (n *Node) LocalDocument(ctx context.Context, db, bucket, id string) (LocalDoc, bool, error) {
	ref, err := n.bucket(ctx, db, bucket)
	if err != nil {
		return LocalDoc{}, false, err
	}
	encID, err := encodeID(id)
	if err != nil {
		return LocalDoc{}, false, err
	}
	snapshot := n.stores.NewSnapshot()
	defer snapshot.Discard()
	slot := ref.slot(encID)
	scanned, found, err := readStoredDocument(snapshot, ReadRequest{Slot: slot, DBID: ref.dbID, BucketID: ref.entry.Decl.BucketID, EncID: encID}, n.ringAdvice())
	if err != nil || !found {
		return LocalDoc{}, false, err
	}
	doc := LocalDoc{Slot: slot, EncID: encID, Fields: make(map[uint16][]byte, len(scanned.fields))}
	for _, field := range scanned.fields {
		doc.Fields[field.id] = append([]byte(nil), field.stored...)
	}
	return doc, true, nil
}

func encodeID(id string) ([]byte, error) {
	enc, err := store.EncodeComponent(id)
	if err != nil {
		return nil, fmt.Errorf("encoding the _id_ %q: %w", id, err)
	}
	return enc, nil
}

// PairPosition is the applied position of the pair a document lives in on this node.
func (n *Node) PairPosition(ctx context.Context, db, bucket, id string) (cluster.Position, error) {
	ref, err := n.bucket(ctx, db, bucket)
	if err != nil {
		return cluster.Position{}, err
	}
	encID, err := encodeID(id)
	if err != nil {
		return cluster.Position{}, err
	}
	return n.pairs.Snapshot(ref.slot(encID), ref.dbID).AppliedPos, nil
}

// Owner names the node that owns the slot a document lives in, and its copies in rank order.
func (n *Node) Owner(ctx context.Context, db, bucket, id string) (owner string, copies []string, err error) {
	ref, err := n.bucket(ctx, db, bucket)
	if err != nil {
		return "", nil, err
	}
	encID, err := encodeID(id)
	if err != nil {
		return "", nil, err
	}
	info, _ := n.topology.Database(ref.dbID)
	slot := ref.slot(encID)
	if m, ok := n.topology.Table().Owner(slot, info.RF); ok {
		owner = m.ID
	}
	for _, m := range n.topology.Table().Copies(slot, info.RF) {
		copies = append(copies, m.ID)
	}
	return owner, copies, nil
}

// PlacementOf is the slot a document id places at in db.bucket, for a caller that must
// pick an id owned by a chosen node.
func PlacementOf(db, bucket, id string) (uint16, error) {
	encID, err := encodeID(id)
	if err != nil {
		return 0, err
	}
	return storage.SlotOf(storage.PlacementKey(db, bucket, encID)), nil
}

// Hello is this node's handshake, as it presents itself to a peer.
func (n *Node) Hello() transport.Handshake { return n.hello() }

// wcTimeout is replication.wc_timeout_ms: the option when set, one second otherwise.
func (n *Node) wcTimeout() time.Duration {
	if n.cl != nil && n.cl.opts.WCTimeout > 0 {
		return n.cl.opts.WCTimeout
	}
	return time.Second
}

// stopDrain is replication.stop_drain_ms: the option when the node has a cluster, 0 otherwise.
func (n *Node) stopDrain() time.Duration {
	if n.cl == nil {
		return 0
	}
	return n.cl.opts.StopDrain
}

// nextIncarnation is this process's incarnation: the wall clock in nanoseconds, but never
// at or below the last one the directory recorded, so a clock stepped back (a VM restore,
// an NTP correction) cannot make peers refuse the restarted node as a stopped process
// speaking for a replaced identity. The high-water mark is written before it is used.
func nextIncarnation(cfg NodeConfig) (int64, error) {
	if err := os.MkdirAll(cfg.Dir, 0o700); err != nil {
		return 0, fmt.Errorf("creating the node directory %s: %w", cfg.Dir, err)
	}
	path := filepath.Join(cfg.Dir, "incarnation")
	last := int64(0)
	raw, err := os.ReadFile(path)
	switch {
	case err == nil:
		parsed, perr := strconv.ParseInt(strings.TrimSpace(string(raw)), 10, 64)
		if perr != nil || parsed < 1 {
			// Guessing a value could undo the monotonic guarantee and lock the node out of
			// its cluster, so an unreadable record stops the start.
			return 0, fmt.Errorf("the incarnation record %s holds %q, which is not an incarnation. It is written atomically, so this is a hand edit or a damaged disk. Check the disk, then delete %s once the clock is right (the node takes the clock's value, which must be later than its last run) and start again", path, strings.TrimSpace(string(raw)), path)
		}
		last = parsed
	case !errors.Is(err, os.ErrNotExist):
		return 0, fmt.Errorf("reading the incarnation record %s: %w", path, err)
	}
	next := max(cfg.Now().UnixNano(), last+1)
	if err := storage.WriteFileDurably(path, []byte(strconv.FormatInt(next, 10)+"\n")); err != nil {
		return 0, fmt.Errorf("recording the incarnation in %s: %w", path, err)
	}
	return next, nil
}

// missUnvouched reports that a declaration fetch failed because the owner of the reverse-index
// document's slot could not say the document is absent (BUG-0981 answers UNAVAILABLE while its pair
// is not proven current), not because the entry was read and found missing (ErrReverseMissing).
// Such a miss is still answered from the other members' stores: a copy that applies a record of the
// bucket would otherwise refuse it until the pair it is catching up is proven current, which is
// the very pair the record belongs to (BUG-1065).
func missUnvouched(err error) bool {
	var refusal *cluster.Error
	return errors.As(err, &refusal) && refusal.Code == cluster.CodeUnavailable
}

// copySchemaReady holds a replicated record until this copy has published the declaration
// version the owner wrote it under, for at most schemaWait. The owner's alter commits in
// Raft and the pairs publish it; a record can arrive between the two, and appending it
// then failing to resolve its store field would fence the pair. A refusal is retryable: the owner re-sends,
// or the copy catches up.
//
// A copy that is ahead of the declaration's owner (it has published a bump the owner has not) meets the
// vouched read's wait here: Refetch has only schemaFetchWait (300 ms), below vouchWait (500 ms), so its
// context ends the leader's polling and the read answers DECL_UNAVAILABLE, which is not CodeUnavailable.
// A failed read evicts the entry, so the cold branch refuses UNAVAILABLE ("does not hold the declaration
// ... could not fetch it"). The refusal writes nothing and the owner re-sends, as it does for any copy that
// has not caught up (BUG-1050). The budgets are not raised: a longer wait would hold the owner's call past
// linkCallTimeout.
func (n *Node) copySchemaReady(db uint64, op cluster.Op) error {
	if op.DeclVersion == 0 || op.BucketID == 0 {
		return nil
	}
	deadline := time.Now().Add(schemaWait)
	for {
		view := n.schema.View(db, op.BucketID)
		if view.Present && view.Stale {
			if _, version := machine.EffectiveTable(view.Decl, view.Published); version < op.DeclVersion {
				// An entry fetched before this member published the record's version is not
				// refreshed by anything on a copy that serves no client (BUG-1183): read it once
				// again. The read replaces the entry, so it repeats only if the version moved once more;
				// a failed read evicts the entry and the cold branch below answers.
				ctx, cancel := context.WithTimeout(context.Background(), schemaFetchWait)
				_ = n.schema.Refetch(ctx, db, op.BucketID)
				cancel()
				view = n.schema.View(db, op.BucketID)
			}
		}
		if !view.Present {
			ctx, cancel := context.WithTimeout(context.Background(), schemaFetchWait)
			err := n.schema.Refetch(ctx, db, op.BucketID)
			cancel()
			if errors.Is(err, ErrReverseMissing) || missUnvouched(err) {
				// The reverse-index document is missing here, or its slot's owner could not vouch for
				// the miss (BUG-0981 answers UNAVAILABLE while the pair is not proven current). Either
				// way it may sit in another member's store (the stand-in's, behind this very record in
				// the log): read it there before refusing (BUG-0938, BUG-1065).
				fillCtx, fillCancel := context.WithTimeout(context.Background(), schemaFetchWait)
				fillErr := n.fillFromPeerStores(fillCtx, db, op.BucketID)
				fillCancel()
				if fillErr == nil {
					view = n.schema.View(db, op.BucketID)
					err = nil
				}
			}
			if errors.Is(err, ErrReverseMissing) {
				// Still missing: after a replace, or because the bucket was dropped. The text says
				// both; each member that holds the declaration rebuilds the entry after a replace
				// (reverserepair.go), so the owner's retry finds it.
				dbName, named := n.topology.DatabaseName(db)
				if !named {
					dbName = "id " + strconv.FormatUint(db, 10)
				}
				return &cluster.Error{Code: cluster.CodeUnavailable, Message: cluster.CodeUnavailable.Text(cluster.CondBucketIndexLost, map[string]string{
					"id": id16(op.BucketID), "db": dbName})}
			}
			if err != nil {
				// Without the declaration the copy cannot resolve the record's store fields,
				// and appending it would fence the pair when the apply fails. The owner
				// retries; the copy answers once it holds the declaration.
				return &cluster.Error{Code: cluster.CodeUnavailable, Message: fmt.Sprintf(
					"this copy does not hold the declaration of bucket %d in database %d yet and could not fetch it (%v). Nothing was applied. The owner retries it; if it keeps failing run 'nodes' to see whether the node that owns the declaration is up", op.BucketID, db, err)}
			}
			if !view.Present {
				view = n.schema.View(db, op.BucketID)
			}
		}
		if _, version := machine.EffectiveTable(view.Decl, view.Published); version >= op.DeclVersion {
			return nil
		}
		if time.Now().After(deadline) {
			return &cluster.Error{Code: cluster.CodeUnavailable, Message: fmt.Sprintf(
				"this copy has published schema version %d of bucket %d in database %d and the record was written under %d. Nothing was applied. The owner retries it; if it keeps failing run 'nodes' to see whether this node is applying cluster changes", viewVersion(view), op.BucketID, db, op.DeclVersion)}
		}
		select {
		case <-n.cl.ctx.Done():
			return n.cl.ctx.Err()
		case <-time.After(20 * time.Millisecond):
		}
	}
}

func viewVersion(view SchemaView) int64 {
	_, version := machine.EffectiveTable(view.Decl, view.Published)
	return version
}

// schemaWait bounds how long a copy waits for its own schema publication before it
// refuses a replicated record. It is well under the owner's linkCallTimeout (2 s), or the
// owner's call would time out first and the refusal text would never be seen.
const schemaWait = 800 * time.Millisecond

// schemaFetchWait bounds the declaration fetch a copy makes when it holds none. It is well
// under the owner's linkCallTimeout: a fetch from an owner that has stopped answering must
// give up while the replicated write that asked can still be answered, or the write fails
// with the call and every retry waits the same way. A fetch that fails is a retryable
// refusal: the copy appends nothing without the declaration.
const schemaFetchWait = 300 * time.Millisecond

// SchemaReady is the check a copy makes before it appends a replicated record: nil once the
// copy has published the record's declaration version, a retryable refusal after a bounded
// wait otherwise. It is exported so a test can drive it at the node, not at a stub.
func (n *Node) SchemaReady(db uint64, op cluster.Op) error { return n.copySchemaReady(db, op) }

// beforePublish is the test hook the schema publisher calls, nil when there are no cluster parts or
// none was set.
func (c *clusterParts) beforePublish() func(dbID uint64, to int64) {
	if c == nil {
		return nil
	}
	return c.opts.BeforePublish
}
