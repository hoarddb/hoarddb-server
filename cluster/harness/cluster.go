// Package harness runs N cluster nodes in one process for tests: each node has its own
// directory, a real Badger, a real log, a real Raft group and the real peer transport
// (pinned mutual TLS over loopback TCP on 127.0.0.1:0), and the fault layer of faults.go
// sits between TCP and TLS on every dial. It is a non-test package so tests in other
// packages can use it.
//
// It uses the same transport code path as a deployed node, not an in-memory pipe: the only
// difference is the thin connection wrapper that can delay and cut a dialed connection.
// The node clock is the real one (the nodes read bootclock directly, so a clock jump
// cannot be injected without a clock seam in the node).
package harness

import (
	"context"
	"crypto/ed25519"
	"crypto/tls"
	"errors"
	"fmt"
	"math/bits"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hashicorp/go-hclog"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/peer"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
	"github.com/hoarddb/hoarddb-server/clusterpepper"
	"github.com/hoarddb/hoarddb-server/transport"
)

// Options configure NewCluster.
type Options struct {
	// BeforeReverseRepair runs at the start of every node's reverse-index repair pass and may wait.
	BeforeReverseRepair func(ctx context.Context)
	// BeforeReadIndexAsk runs at the start of every read-index ask of every node, with the node's id,
	// and may wait: a test parks a round or commits an unrelated change per round (BUG-1186).
	BeforeReadIndexAsk func(id string)
	// BeforeSeedPass runs before a node's seeding driver reconciles a new state_seq, with the node's id
	// and that state_seq, and may wait: it holds one node's records from appearing while the others
	// carry on, or records which state_seq each pass judged.
	BeforeSeedPass func(ctx context.Context, id string, stateSeq uint64)
	// AwaitingSeedPasses runs when AwaitSeedPassesCurrent begins to wait. A test that holds a node's pass
	// with BeforeSeedPass lets it go here, so it can tell a caller that waits for the passes before it
	// stops a node from one that stops the node inside a pass.
	AwaitingSeedPasses func()
	// FastDetection commits short probe settings (100 ms interval, 2 failures) so a dead
	// node is marked down within about a second; false keeps the committed defaults
	// (1 s interval, 3 failures).
	FastDetection bool
	// NoDetection commits probe_failures 1000 so no member is marked down during the test:
	// a node that is killed and restarted stays an active member. Without it (and without
	// FastDetection) the committed defaults mark a node down after about three seconds.
	NoDetection bool
	// NoProbes commits a one-hour probe interval so the failure detector never probes during
	// the test: nothing but the replicator's own retry can notice that a copy came back.
	NoProbes bool
	// RaftTimeout is the Raft heartbeat and election timeout; 0 takes 150 ms with a lease of the same
	// length, and a value set here takes a lease of half of it. A test that
	// stalls a peer raises it so the stall is not also a leadership flap.
	RaftTimeout time.Duration
	// ProductRaftTimings passes no Raft timer to the nodes, so each runs the product's defaults
	// (config.DefaultClusterConfig) instead of the harness's 150 ms. A test of the defaults
	// themselves sets it; the harness's own timers would hide a change to them. It overrides
	// RaftTimeout.
	ProductRaftTimings bool
	// WCTimeout is replication.wc_timeout_ms for every node; 0 takes 500 ms.
	WCTimeout time.Duration
	// StopDrain is replication.stop_drain_ms for every node; 0, the default here, does not wait, so a
	// clean stop behaves as it did before the drain unless a test or a schedule sets it.
	StopDrain time.Duration
	// ClientAddr names the client address a node registers, given its id and its data address
	// (the cluster refuses a client address on any other host); nil registers none.
	ClientAddr func(id, dataAddr string) string
	// Seed is the replication.seed_* bounds of every node; zero fields take the defaults, except
	// DiskUsedPct, which reads 0 so the host disk does not pause a pull.
	Seed wire.SeedOptions
	// Late is how many extra identities are keyed and pinned at the start but not opened:
	// AddNode opens and joins them one at a time, the way a node is added to a running
	// database.
	Late int
	// Learners is how many of the last nodes are joined as non-voting, inactive members: they
	// are registered and replicate but are neither promoted nor activated.
	Learners int
	// ProposalBudget is how long a cluster command waits for a Raft leader; 0 takes the node's default.
	ProposalBudget time.Duration
	// Voters is cluster.voters on every node (3 or 5): a promotion past it is refused and a join
	// takes a voter slot only while one is free. 0 sets no cap.
	Voters int
	// Witnesses lists the nodes configured with cluster.witness: they say so when asked who
	// they are, and a join registers them as witnesses.
	Witnesses []string
	// LockMembership lists the nodes opened with cluster.allow_membership false.
	LockMembership []string
	// JoinerActivation lets a joining node ask the leader to activate it once its pairs are
	// ready, as a server does. Off by default, so a test that holds a joiner joining keeps it
	// joining.
	JoinerActivation bool
	// HoldPromotionRetry stops the leader's retry of a joiner's promotion, so only the promotion the
	// activation makes is seen.
	HoldPromotionRetry bool
	// AfterJoinerAdded runs on the leader after it added a joining node to the Raft configuration and
	// before it proposes the node's REGISTER_MEMBER, with the node's id. A test uses it to commit a
	// cluster version move inside that window.
	AfterJoinerAdded func(id string)
	// HoldSeedReports stops every node's seed reporter from sending SEEDED and RETIRE, so
	// state_seq moves only when the test moves it. A test that builds a command on an exact
	// state_seq, or counts the steps state_seq took, sets it; a test about the reporter
	// itself does not.
	HoldSeedReports bool
	// StateRanges names the nodes that declare a state-level range other than the build's, by
	// node id; SetStateRange changes it for a node's next open. Nil declares the build's range
	// everywhere.
	StateRanges map[string]cluster.StateRange
	// Timings is the profile committed on the leader after formation, before NewCluster
	// returns. It is a test bug to set it together with FastDetection, NoDetection or
	// NoProbes.
	Timings map[string]int64
	// CatchUpChunkRecords is how many records one catch-up chunk carries on every node; 0
	// takes the default (1,024). A test lowers it so a copy a few records behind needs
	// several requests to catch up.
	CatchUpChunkRecords int
	// ForwardCatchUpCap is, on every node, the cap on the wait of a request about a database the node
	// has not applied; 0 takes the default (2 s). A test raises it so a wait that runs out the cap
	// cannot be mistaken for one that ended when the state arrived.
	ForwardCatchUpCap time.Duration
	// ReclaimKeysPerSecond is storage.reclaim_keys_per_second on every node; 0 takes the
	// default (10,000). A test lowers it so the rate-limited delete of a range takes seconds.
	ReclaimKeysPerSecond int
	// NoDeferredGate opens every node with the deferred-pair gate switched off, so a pair whose
	// boot replay has not finished answers its peers from its low applied position, as before
	// the gate. Only the experiment that shows what the gate removes sets it.
	NoDeferredGate bool
	// CaptureLog replaces the null Raft logger with one the test can read through LogLines, so a
	// test sees the operator lines the nodes write at Info and above (the lease lapse line).
	CaptureLog bool
	// ClusterPepper gives every node a cluster password key file (auth.cluster.pepper beside its
	// data directory, the plaintext form), so it generates, serves and fetches the key as a server
	// does. Off, a node keeps no key.
	ClusterPepper bool
	// AtRest, when set, gives node id the keys its ring store and log are sealed under
	// (wire.NodeConfig.AtRest); nil runs every node in plaintext.
	AtRest func(id string) wire.AtRestKeys
	// BeforePepperFetch, when set, runs before each PEPPER_REQUEST node id sends to member; an
	// error stops that ask. A test holds a joiner without the key with it.
	BeforePepperFetch func(id, member string) error
	// DocumentCacheMB is storage.document_cache_mb on every node; 0 builds no cache. The read
	// cache harness tests set it.
	DocumentCacheMB int
	// MemTableMB is storage.memtable_mb by node id; a node absent from it takes the node's default.
	// A test gives members different memtables, so their own batch bounds differ, as nothing in a
	// ring makes them agree.
	MemTableMB map[string]int
	// DumpPins overrides the dump snapshot bounds by node id; a node absent from it takes the
	// defaults, and a zero field of an override takes its default.
	DumpPins map[string]wire.DumpPinOptions
	// RetentionCheck is the period of each node's retention tick, which also looks for an armed log cut;
	// 0 takes the node's default of a minute.
	RetentionCheck time.Duration
	// LogPolicy is each node's automatic log retention (wire.NodeConfig.LogPolicy). nil, the default, runs
	// no pass, so the harness's other tests see the log as the armed cut alone shortens it.
	LogPolicy *wire.LogPolicy
	// LogSegmentBytes, when above 0, is the size at which every node's log rotates, set again each time a node
	// opens (a restart forgets Cluster.SmallLogSegments).
	LogSegmentBytes int64
	// OnOpenRefused, when set, is told of a node that refuses to open before the harness fails the test, so a
	// schedule can report it as what it is (the log cut schedule's loss marker).
	OnOpenRefused func(id string, err error)
	// NoStallHandOver keeps every node that leads with its apply held leading (wire.ClusterOptions
	// NoStallHandOver). A test that holds the leader's apply and asserts it still leads at the end
	// (AssertLeadershipHeld) sets it; the handover tests do not.
	NoStallHandOver bool
	// CutWalk, when set, wraps the link node id's armed log cut asks the other copies through: a test
	// counts the calls, records the lane or holds an answer.
	CutWalk func(id string, link wire.CutWalkLink) wire.CutWalkLink
}

// Cluster is N nodes in one process.
type Cluster struct {
	tb     testing.TB
	root   string
	opts   Options
	faults *Faults
	// promotionFailures is how many more promotions of an active joiner fail (FailPromotions).
	promotionFailures atomic.Int32
	// registrationFailures is how many more registrations of a joiner fail after the leader added
	// it to the Raft configuration (FailRegistrations).
	registrationFailures atomic.Int32

	mu      sync.Mutex
	ids     []string
	members map[string]*member
	errs    []string
	// errWatch counts, per watched text, every background error that contains it, with no cap: errs
	// stops at 200, and a loaded host's leadership noise can fill it before a test's error arrives.
	errWatch map[string]int
	// spare holds the keys of identities that are in the id=fingerprint map but are not
	// cluster members (a decommissioned node, a joiner not yet registered).
	spare map[string]string
	// late are the identities keyed at the start and not yet opened, with their listeners.
	late     []string
	lateLsnr map[string]net.Listener
	// logs holds the nodes' Raft log lines when Options.CaptureLog is set.
	logs logLines
	// heldReplays says HoldBootReplays installed the process-wide hold, which close removes.
	heldReplays bool
}

type member struct {
	id   string
	dir  string
	addr string
	// advertise is the data address the node tells its peers (SetAdvertise); empty advertises addr.
	advertise string
	trust     *peer.Trust
	// key is the node's own key, the one its certificate carries.
	key    ed25519.PrivateKey
	fp     string
	disk   *diskFault
	acks   *ackFault
	node   *wire.Node
	killed bool
	// stopResult is what the drain of the member's last clean stop found.
	stopResult wire.StopDrainResult
	// slowStep is how long each supervisor step of the node waits before its control calls.
	slowStep atomic.Int64
	// slowStepOutlastsStop makes that wait ignore the node's stop (HoldStop).
	slowStepOutlastsStop atomic.Bool
	// applyHold is closed when the node's apply hold ends (HoldApply); nil while it is not held.
	applyHold atomic.Pointer[chan struct{}]
	// publishHold is closed when the node's publish hold ends (HoldPublish); nil while it is not held.
	publishHold atomic.Pointer[chan struct{}]
	// stepGate is the supervisor gate GateSupervisor installed; nil while there is none.
	stepGate atomic.Pointer[supervisorGate]
	// renewals is the node's lease trace (Renewals), guarded by renewalMu.
	renewalMu sync.Mutex
	renewals  []Renewal
}

// supervisorGate is a shut gate in a node's supervisor step: the first step to reach it closes
// entered, and every step waits at it until release is closed.
type supervisorGate struct {
	entered, release chan struct{}
	enteredOnce      sync.Once
}

// Renewal is one renewal a node's lease accepted, and when the harness saw it.
type Renewal struct {
	Seen time.Time
	wire.LeaseRenewal
}

// maxRenewals bounds a node's lease trace: at the default heartbeat that is minutes of renewals.
const maxRenewals = 100_000

// NewCluster opens n nodes named n1..nN as one cluster of n voters: n1 bootstraps, the
// others join, are promoted and are activated, and the call returns when every node has
// applied the same committed state.
func NewCluster(tb testing.TB, n int, opts Options) *Cluster {
	tb.Helper()
	if len(opts.Timings) > 0 {
		for name, set := range map[string]bool{"FastDetection": opts.FastDetection, "NoDetection": opts.NoDetection, "NoProbes": opts.NoProbes} {
			if set {
				tb.Fatalf("harness: Options.Timings and Options.%s both set probe settings; use one", name)
			}
		}
		MustValidateTimings(tb, opts.Timings)
	}
	if opts.WCTimeout == 0 {
		opts.WCTimeout = 500 * time.Millisecond
	}
	if opts.Seed.DiskUsedPct == nil {
		// The disk the nodes sit on is the host's, and a host above seed_disk_high_water_pct pauses
		// every pull for ever: a test judges the cluster, not the host (BUG-1096). A test that is
		// about a full disk sets its own reader.
		opts.Seed.DiskUsedPct = func() (int, error) { return 0, nil }
	}
	c := &Cluster{tb: tb, root: tb.TempDir(), opts: opts, faults: newFaults(), members: map[string]*member{}, spare: map[string]string{}}
	tb.Cleanup(c.close)
	listeners := map[string]net.Listener{}
	identities := map[string]string{}
	c.lateLsnr = map[string]net.Listener{}
	for i := 1; i <= n+opts.Late; i++ {
		id := fmt.Sprintf("n%d", i)
		dir := filepath.Join(c.root, id)
		if err := os.MkdirAll(dir, 0o700); err != nil {
			tb.Fatalf("creating %s: %v", dir, err)
		}
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			tb.Fatalf("listening for %s: %v", id, err)
		}
		_, fp, err := transport.MakeServerTLSConfig(filepath.Join(dir, "keys"))
		if err != nil {
			tb.Fatalf("making the key of %s: %v", id, err)
		}
		listeners[id], identities[id] = listener, fp
		_ = identities
		if i > n {
			c.late = append(c.late, id)
			c.lateLsnr[id] = listener
		} else {
			c.ids = append(c.ids, id)
		}
		c.members[id] = &member{id: id, dir: dir, addr: listener.Addr().String(), disk: &diskFault{}, acks: &ackFault{}, fp: fp}
		c.faults.register(id, c.members[id].addr)
	}
	for _, id := range append(append([]string(nil), c.ids...), c.late...) {
		serverCfg, _, err := transport.MakeServerTLSConfig(filepath.Join(c.members[id].dir, "keys"))
		if err != nil {
			tb.Fatalf("loading the key of %s: %v", id, err)
		}
		// A node is started knowing its own key only, as a production node is: what it believes of
		// its peers comes from the cluster, through a leader's pushed ledger and then the
		// committed rows.
		trust, err := peer.NewTrust(serverCfg, []string{c.members[id].fp})
		if err != nil {
			tb.Fatalf("pinning for %s: %v", id, err)
		}
		c.members[id].trust = trust
		c.members[id].key = serverCfg.Certificates[0].PrivateKey.(ed25519.PrivateKey)
	}
	for i, id := range c.ids {
		c.open(id, listeners[id], i > 0)
	}
	leader := c.members["n1"].node
	for i, id := range c.ids[1:] {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		joiner, err := c.joinForming(ctx, leader, id)
		if err != nil {
			cancel()
			tb.Fatalf("harness: joining %s: %v", id, err)
		}
		leader = joiner
		if i+2 > n-opts.Learners {
			cancel()
			continue
		}
		promoter, err := c.promoteForming(ctx, leader, id)
		if err != nil {
			cancel()
			tb.Fatalf("harness: promoting %s: %v", id, err)
		}
		leader = promoter
		if err := activateForming(ctx, leader, id); err != nil {
			cancel()
			tb.Fatalf("harness: activating %s: %v", id, err)
		}
		cancel()
	}
	if len(opts.Timings) > 0 {
		commitProfile(tb, leader, opts.Timings)
	}
	if opts.NoDetection {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		if err := leader.SetSetting(ctx, "probe_failures", 1000); err != nil {
			cancel()
			tb.Fatalf("harness: setting probe_failures: %v", err)
		}
		cancel()
	}
	if opts.NoProbes {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		if err := leader.SetSetting(ctx, "probe_interval_ms", int64(time.Hour/time.Millisecond)); err != nil {
			cancel()
			tb.Fatalf("harness: setting probe_interval_ms: %v", err)
		}
		cancel()
	}
	if opts.FastDetection {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		for key, millis := range map[string]int64{"probe_interval_ms": 100, "probe_timeout_ms": 150, "probe_failures": 2, "failover_ms": 2000} {
			if err := leader.SetSetting(ctx, key, millis); err != nil {
				cancel()
				tb.Fatalf("harness: setting %s: %v", key, err)
			}
		}
		cancel()
	}
	c.AwaitConverged(30 * time.Second)
	c.AwaitLeases(30 * time.Second)
	return c
}

// promoteForming promotes id through leader while the cluster forms. Going from one voter to
// two, the leader needs the new voter's acknowledgement for every commit, and on a slow disk
// (under -race, on a test VM) it can lose the leadership between the library's AddVoter and
// SET_VOTERS. The promotion then answers a not-leader error that says the node already votes
// (BUG-0900); the harness waits for the next leader and promotes again through it, which
// records the voter or finds it recorded. It returns the node that leads afterwards.
func (c *Cluster) promoteForming(ctx context.Context, leader *wire.Node, id string) (*wire.Node, error) {
	for {
		err := leader.Promote(ctx, id)
		var notLeader *cluster.NotLeaderError
		if err == nil || !errors.As(err, &notLeader) {
			return leader, err
		}
		next, waitErr := c.formingLeader(ctx)
		if waitErr != nil {
			return leader, errors.Join(err, waitErr)
		}
		leader = next
	}
}

// formingLeader waits for one of the opened members to lead.
func (c *Cluster) formingLeader(ctx context.Context) (*wire.Node, error) {
	for {
		for _, id := range c.ids {
			if node := c.members[id].node; node != nil && node.IsLeader() {
				return node, nil
			}
		}
		select {
		case <-ctx.Done():
			return nil, fmt.Errorf("waiting for a leader while the cluster forms: %w", ctx.Err())
		case <-time.After(20 * time.Millisecond):
		}
	}
}

// AddNode opens the next late identity and registers it with the leader as a joining,
// promoted member. It does not activate it: the caller does, once the node has pulled what
// it will hold (Node.Activate refuses until then). It returns the new node's id.
func (c *Cluster) AddNode() string {
	c.tb.Helper()
	if len(c.late) == 0 {
		c.tb.Fatal("harness: no late identity left; set Options.Late")
	}
	id := c.late[0]
	listener := c.lateLsnr[id]
	c.late = c.late[1:]
	delete(c.lateLsnr, id)
	c.ids = append(c.ids, id)
	c.open(id, listener, true)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	// A leader change under load is not the test's business: ask the current leader again.
	// So is STATE_MOVED: the seed reporters of the existing nodes commit between the moment the
	// command is built and the moment it is proposed, and the refusal says nothing was changed.
	for _, step := range []struct {
		name string
		run  func(leader *wire.Node) error
	}{
		{"joining", func(leader *wire.Node) error { return leader.JoinRegisterOnly(ctx, id, c.Addr(id)) }},
		{"promoting", func(leader *wire.Node) error { return leader.Promote(ctx, id) }},
	} {
		for {
			err := step.run(c.Node(c.AwaitLeader(30 * time.Second)))
			if err == nil {
				break
			}
			if ctx.Err() != nil || (!strings.Contains(err.Error(), "leader") && !stateMoved(err)) {
				c.tb.Fatalf("harness: %s %s: %v", step.name, id, err)
			}
			time.Sleep(100 * time.Millisecond)
		}
	}
	return id
}

// OpenJoiner opens the next late identity in join mode and leaves it unjoined: it holds no
// cluster state and serves the identity channel, which is all a leader needs to add it. The
// membership commands (join, promote) then run against it. It returns the new node's id.
func (c *Cluster) OpenJoiner() string {
	c.tb.Helper()
	return c.openLate(true)
}

// OpenBootstrapped opens the next late identity as a cluster of its own: it bootstraps, so it
// holds Raft state and names a cluster that is not this one. It returns the new node's id.
func (c *Cluster) OpenBootstrapped() string {
	c.tb.Helper()
	return c.openLate(false)
}

func (c *Cluster) openLate(join bool) string {
	if len(c.late) == 0 {
		c.tb.Fatal("harness: no late identity left; set Options.Late")
	}
	id := c.late[0]
	listener := c.lateLsnr[id]
	c.late = c.late[1:]
	delete(c.lateLsnr, id)
	c.ids = append(c.ids, id)
	c.open(id, listener, join)
	return id
}

// DataDir is the directory node id keeps its data in (its Badger, log and Raft state), for a
// test that edits the store of a killed node between its kill and its restart.
func (c *Cluster) DataDir(id string) string {
	c.tb.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	m, ok := c.members[id]
	if !ok {
		c.tb.Fatalf("harness: no node %q", id)
	}
	return filepath.Join(m.dir, "data")
}

// Membership is the membership commands as node id serves them: the statements an operator
// enters on that member.
func (c *Cluster) Membership(id string) wire.MembershipOps { return wire.NewMembership(c.Node(id)) }

// SetAdvertise makes node id advertise addr the next time it opens (a Restart, or a late node not
// yet opened), as HOARDDB_CLUSTER_ADVERTISE does, while it keeps listening where it listens. Every
// dial of addr in the harness reaches that listener, so a test can give a node a routable-looking
// address (a documentation address such as 192.0.2.7:4433) with no second network interface.
func (c *Cluster) SetAdvertise(id, addr string) {
	c.tb.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	m, ok := c.members[id]
	if !ok {
		c.tb.Fatalf("harness: no node %q", id)
	}
	m.advertise = addr
	c.faults.advertise(id, addr, m.addr)
}

// DataAddr is the internode address node id advertises: what a join of it types and what its
// member row holds. It is Addr unless SetAdvertise gave the node another.
func (c *Cluster) DataAddr(id string) string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.dataAddrLocked(c.members[id])
}

func (c *Cluster) dataAddrLocked(m *member) string {
	if m.advertise != "" {
		return m.advertise
	}
	return m.addr
}

// Addr is the internode address node id listens on.
func (c *Cluster) Addr(id string) string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.members[id].addr
}

// ActivateWhileSeedingMoves activates id through the leader as soon as the node has pulled every
// pair it will hold, for a joiner whose seeding speed the test does not control. A refusal for
// pairs left to pull, or a leader that changed under the call, is asked again; anything else fails
// the test. The wait fails when the joiner's queued pair count (Node.SeedingPairs) has not changed
// for stall, or when ceiling has passed, instead of after one fixed time: a slow host that keeps
// pulling pairs passes, a seeding that stopped fails at stall.
func (c *Cluster) ActivateWhileSeedingMoves(id string, stall, ceiling time.Duration) {
	c.tb.Helper()
	began := time.Now()
	lastQueued, lastMoved := c.Node(id).SeedingPairs(), began
	for {
		leader := c.Node(c.AwaitLeader(30 * time.Second))
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		err := leader.Activate(ctx, id)
		cancel()
		if err == nil {
			c.tb.Logf("harness: activated %s %s after the first try (stall bound %s, ceiling %s)", id, time.Since(began).Round(time.Millisecond), stall, ceiling)
			return
		}
		if queued := c.Node(id).SeedingPairs(); queued != lastQueued {
			lastQueued, lastMoved = queued, time.Now()
		}
		retryable := errors.Is(err, wire.ErrStillSeeding) || strings.Contains(err.Error(), "lead") || stateMoved(err)
		switch {
		case !retryable:
			c.tb.Fatalf("harness: activating %s: %v", id, err)
		case time.Since(began) > ceiling:
			c.tb.Fatalf("harness: activating %s: still seeding after the %s ceiling: %v", id, ceiling, err)
		case time.Since(lastMoved) > stall:
			c.tb.Fatalf("harness: activating %s: the queued pairs stayed at %d for %s (stall bound %s): %v", id, lastQueued, time.Since(lastMoved).Round(time.Second), stall, err)
		}
		time.Sleep(250 * time.Millisecond)
	}
}

// AwaitWhileSeedingMoves waits for cond as Await does, but bounds the wait by the cluster's seeding
// rather than by one fixed time: it fails when neither the pairs queued for a pull on the running
// nodes (Node.SeedingPairs) nor the SEEDED bits the leader has committed have changed for stall, or
// when ceiling has passed. It is the wait for a joiner or a replaced node to finish seeding (and for
// what follows from it: its bits, its activation) on a host whose speed the test does not control:
// a slow host that keeps pulling passes, a seeding that stopped fails at stall.
func (c *Cluster) AwaitWhileSeedingMoves(what string, stall, ceiling time.Duration, cond func() bool) {
	c.tb.Helper()
	began := time.Now()
	last, lastMoved := c.seedingProgress(), began
	for !cond() {
		if now := c.seedingProgress(); now != last {
			last, lastMoved = now, time.Now()
		}
		switch {
		case time.Since(began) > ceiling:
			c.tb.Fatalf("harness: gave up after the %s ceiling waiting for %s (%d pairs queued, %d bits committed); background errors: %v", ceiling, what, last[0], last[1], c.BackgroundErrors())
		case time.Since(lastMoved) > stall:
			c.tb.Fatalf("harness: gave up waiting for %s: the seeding did not move for %s (stall bound %s; %d pairs queued, %d bits committed); background errors: %v", what, time.Since(lastMoved).Round(time.Second), stall, last[0], last[1], c.BackgroundErrors())
		}
		time.Sleep(50 * time.Millisecond)
	}
	c.tb.Logf("harness: %s after %s (stall bound %s, ceiling %s)", what, time.Since(began).Round(time.Millisecond), stall, ceiling)
}

// AwaitActiveWhileSeedingMoves waits until the leader's committed row of id is active, for a node
// that is activated without the test's help (Options.JoinerActivation, replace-node), bounded as
// AwaitWhileSeedingMoves.
func (c *Cluster) AwaitActiveWhileSeedingMoves(id string, stall, ceiling time.Duration) {
	c.tb.Helper()
	c.AwaitWhileSeedingMoves(id+" to be active", stall, ceiling, func() bool {
		for _, m := range c.Node(c.AwaitLeader(30 * time.Second)).State().Members {
			if m.ID == id {
				return m.State == cluster.MemberActive
			}
		}
		return false
	})
}

// seedingProgress is what AwaitWhileSeedingMoves watches: the pairs queued for a pull on the
// running nodes, and the SEEDED bits the leader has committed over every node and database.
func (c *Cluster) seedingProgress() [2]int {
	var progress [2]int
	for _, id := range c.Running() {
		progress[0] += c.Node(id).SeedingPairs()
	}
	for _, row := range c.Node(c.AwaitLeader(30 * time.Second)).State().SeedBitmaps {
		for _, b := range row.Bits {
			progress[1] += bits.OnesCount8(b)
		}
	}
	return progress
}

// AwaitLeases waits until every running node holds a valid lease and a quorum round fresh
// enough to serve on, so a write sent now is refused neither LEASE_LAPSED nor NO_QUORUM by a
// cluster that has only just formed. A lease alone is not enough: the node refuses with
// NO_QUORUM while its lease is valid once its last confirmed majority round is older than
// the quorum bound (five heartbeats), and a loaded VM can make a round that late.
func (c *Cluster) AwaitLeases(timeout time.Duration) {
	c.tb.Helper()
	c.awaitLeasesAmong(nil, timeout, func() {})
}

// AwaitLeasesOn is AwaitLeases over only the given nodes. A test that has cut a node off names
// the nodes it still expects to serve: a node the test has partitioned away cannot reach the
// leader and so cannot hold a valid lease, and AwaitLeases would wait on it until it gave up.
// An id that is not running is skipped, as AwaitLeases skips it.
func (c *Cluster) AwaitLeasesOn(ids []string, timeout time.Duration) {
	c.tb.Helper()
	c.awaitLeasesAmong(ids, timeout, func() {})
}

// awaitLeasesWhile is AwaitLeases that calls waiting between two looks (see awaitWhile). When
// it gives up it names the nodes that were still without a lease or a fresh round, and the
// leader: which node it is says whether a fault in force explains it.
func (c *Cluster) awaitLeasesWhile(timeout time.Duration, waiting func()) {
	c.tb.Helper()
	c.awaitLeasesAmong(nil, timeout, waiting)
}

// awaitLeasesAmong is the wait behind AwaitLeases, AwaitLeasesOn and awaitLeasesWhile: every
// running node when only is nil, otherwise those of the given ids that are running.
func (c *Cluster) awaitLeasesAmong(only []string, timeout time.Duration, waiting func()) {
	c.tb.Helper()
	what := "every running node"
	if only != nil {
		what = fmt.Sprintf("the running nodes of %s", strings.Join(only, ", "))
	}
	var missing []string
	c.awaitWhile(func() string {
		return fmt.Sprintf("%s to hold a valid lease and a fresh quorum round (still without: %s; leader: %s; members: %s)",
			what, strings.Join(missing, ", "), strings.Join(c.leaders(), ", "), c.memberStates())
	}, timeout, func() bool {
		if dead := c.runningCommittedDead(only); dead != "" {
			// A committed-dead row is terminal: the lease is refused for good, so waiting out the
			// timeout would only report a missing lease that no amount of waiting brings.
			c.tb.Fatalf("PRECONDITION NOT REACHED: member %s is running but committed dead (the failure detector removed it; a dead member needs replace-node to come back); the schedule's timed faults on a live member may have outlasted dead_ms (not shown); members: %s; background errors: %v", dead, c.memberStates(), c.BackgroundErrors())
		}
		missing = missing[:0]
		for _, id := range c.Running() {
			if only != nil && !slices.Contains(only, id) {
				continue
			}
			node := c.Node(id)
			switch {
			case !node.LeaseValid():
				missing = append(missing, id+" (no valid lease)")
			case node.QuorumLost():
				missing = append(missing, id+" (no fresh quorum round)")
			}
		}
		return len(missing) == 0
	}, waiting)
}

// runningCommittedDead is the first running node (among only, when it is not nil) whose committed
// row is dead as the first leader sees it, or "" when there is none.
func (c *Cluster) runningCommittedDead(only []string) string {
	running := c.Running()
	if len(running) == 0 {
		return ""
	}
	from := running[0]
	if leaders := c.leaders(); len(leaders) > 0 {
		from = leaders[0]
	}
	for _, member := range c.Node(from).State().Members {
		if member.State == cluster.MemberDead && slices.Contains(running, member.ID) && (only == nil || slices.Contains(only, member.ID)) {
			return member.ID
		}
	}
	return ""
}

// memberStates is every member's committed state as the first leader sees it (the first running
// node when there is no leader): a member committed dead is refused its lease for good, and the
// words of a wait that gave up should say so.
func (c *Cluster) memberStates() string {
	running := c.Running()
	if len(running) == 0 {
		return "no node is running"
	}
	from := running[0]
	if leaders := c.leaders(); len(leaders) > 0 {
		from = leaders[0]
	}
	var words []string
	for _, member := range c.Node(from).State().Members {
		words = append(words, member.ID+"="+member.State.String())
	}
	return strings.Join(words, " ")
}

// leaders lists the running nodes that say they are the Raft leader: one on a settled cluster,
// none during an election.
func (c *Cluster) leaders() []string {
	var out []string
	for _, id := range c.Running() {
		if c.Node(id).IsLeader() {
			out = append(out, id)
		}
	}
	return out
}

// IsTransientRefusal reports whether err is a refusal that passes by itself: LEASE_LAPSED
// or NO_QUORUM. Both are documented as retryable later (clients/handbook/wire.md), and on
// a loaded host either can fire on a healthy cluster, so a test that is not about them
// waits (AwaitLeases) and sends again. It reads the code, never the message text.
func IsTransientRefusal(err error) bool {
	var refusal *cluster.Error
	return errors.As(err, &refusal) && (refusal.Code == cluster.CodeLeaseLapsed || refusal.Code == cluster.CodeNoQuorum)
}

// declarationHoldWait bounds how long RetryThroughDeclarationHold waits: the hold a restarted
// owner keeps on its bucket declarations clears by itself in about two seconds, so ten is a
// wide margin on a loaded host and still ends a node that never proves its copies.
const declarationHoldWait = 10 * time.Second

// IsDeclarationHold reports whether err is DECL_UNAVAILABLE, the refusal a restarted owner
// gives a declaration read until it has proved its copies current. It is retryable by
// design (the Go driver retries it), but it is not IsTransientRefusal: a test about a
// lease or a quorum must not mistake it for one. An in-process call returns the wire
// sentinel and a client call the coded refusal; it reads either, never the message.
func IsDeclarationHold(err error) bool {
	var refusal *cluster.Error
	if errors.As(err, &refusal) && refusal.Code == cluster.CodeDeclUnavailable {
		return true
	}
	return errors.Is(err, wire.ErrDeclUnavailable)
}

// RetryThroughDeclarationHold runs call until it stops answering a declaration hold, for at
// most declarationHoldWait, and returns the last answer. A test that reads once right after
// a restart uses it to wait out the hold and then judge the real answer; any other
// refusal, and a hold that outlasts the wait, come back unchanged.
func RetryThroughDeclarationHold(call func() error) error {
	err := call()
	for deadline := time.Now().Add(declarationHoldWait); IsDeclarationHold(err) && time.Now().Before(deadline); {
		// sleep-lint:allow polling a restarted owner's declaration hold; the node exposes no signal for 'the pair is proved current'
		time.Sleep(50 * time.Millisecond)
		err = call()
	}
	return err
}

func (c *Cluster) open(id string, listener net.Listener, join bool) {
	c.tb.Helper()
	if err := c.openErr(id, listener, join); err != nil {
		if c.opts.OnOpenRefused != nil {
			c.opts.OnOpenRefused(id, err)
		}
		c.tb.Fatalf("harness: opening %s: %v", id, err)
	}
}

// openErr is open that returns the node's refusal instead of failing the test.
func (c *Cluster) openErr(id string, listener net.Listener, join bool) error {
	c.tb.Helper()
	m := c.members[id]
	// A node that is being opened is alive again: its own dials during the open must go out.
	c.faults.setDead(id, false)
	c.mu.Lock()
	advertised := m.advertise
	c.mu.Unlock()
	if listener == nil {
		var err error
		for range 50 {
			if listener, err = net.Listen("tcp", m.addr); err == nil {
				break
			}
			time.Sleep(20 * time.Millisecond) // the port is still closing after a kill
		}
		if err != nil {
			return fmt.Errorf("relistening on %s for %s: %w", m.addr, id, err)
		}
	}
	node, err := wire.OpenNode(context.Background(), wire.NodeConfig{
		Dir: filepath.Join(m.dir, "data"), NodeID: id, NodeKey: m.key, Anchor: cluster.AnchorFile{Path: filepath.Join(m.dir, cluster.AnchorFileName)}, ClientAddr: c.clientAddrOf(id, c.DataAddr(id)), Advertise: advertised, Voters: c.opts.Voters, Witness: slices.Contains(c.opts.Witnesses, id),
		ReclaimKeysPerSecond: c.opts.ReclaimKeysPerSecond, RetentionCheck: c.opts.RetentionCheck, LogPolicy: c.opts.LogPolicy, AtRest: c.atRestOf(id), DocumentCacheMB: c.opts.DocumentCacheMB, MemTableMB: c.opts.MemTableMB[id], DumpSnapshots: c.opts.DumpPins[id],
		Cluster: &wire.ClusterOptions{
			MembershipLocked: slices.Contains(c.opts.LockMembership, id), HoldActivation: !c.opts.JoinerActivation, HoldSeedReports: c.opts.HoldSeedReports,
			UngatedDeferredPairsTestOnly: c.opts.NoDeferredGate,
			NoStallHandOver:              c.opts.NoStallHandOver,
			StateRange:                   c.stateRangeOf(id),
			RingFormats:                  standInRingFormats(c.stateRangeOf(id)),
			Listener:                     m.trust.Listener(listener), TLS: func(_, addr string) (*tls.Config, error) { return m.trust.ClientConfig(addr) }, TLSAny: m.trust.ClientConfigAny, BindTrust: m.trust.BindCommitted, Dial: c.faults.dialer(id, m.trust), Join: join,
			WCTimeout: c.opts.WCTimeout, StopDrain: c.opts.StopDrain, RaftHeartbeat: c.raftTimeout(), RaftElection: c.raftTimeout(), RaftLease: c.raftLease(), RaftLogger: c.raftLogger(),
			WrapLog:     func(log wire.Log) wire.Log { return faultyLog{Log: log, fault: m.disk} },
			WrapLink:    func(link wire.Link) wire.Link { return ackFaultLink{Link: link, fault: m.acks} },
			WrapCutWalk: c.cutWalkOf(id),
			OnError:     c.recordError, Seed: c.opts.Seed, ProposalBudget: c.opts.ProposalBudget, CatchUpChunkRecords: c.opts.CatchUpChunkRecords, ForwardCatchUpCap: c.opts.ForwardCatchUpCap,
			BeforeSupervisorWork:  m.waitSlowStep,
			ApplyGate:             m.waitApplyHold,
			BeforePublish:         m.waitPublishHold,
			BeforeReadIndexAsk:    c.readIndexAskHookOf(id),
			OnLeaseRenewal:        m.noteRenewal,
			BeforeReverseRepair:   c.opts.BeforeReverseRepair,
			BeforeSeedPass:        c.beforeSeedPassOf(id),
			BeforeJoinerPromotion: c.failPromotion, BeforeJoinerRegistration: c.failRegistration, HoldPromotionRetry: c.opts.HoldPromotionRetry,
			Pepper:            c.pepperFileOf(id),
			BeforePepperFetch: c.beforePepperFetchOf(id),
		},
	})
	if err != nil {
		if listener != nil {
			_ = listener.Close() // the refused node never took it; free the port for a later open
		}
		return err
	}
	if c.opts.LogSegmentBytes > 0 {
		node.SetLogSegmentBytes(c.opts.LogSegmentBytes)
	}
	c.mu.Lock()
	m.node, m.killed = node, false
	c.mu.Unlock()
	return nil
}

// cutWalkOf is the wrapper of node id's cut walk link, or nil when the test gave none.
func (c *Cluster) cutWalkOf(id string) func(wire.CutWalkLink) wire.CutWalkLink {
	if c.opts.CutWalk == nil {
		return nil
	}
	return func(link wire.CutWalkLink) wire.CutWalkLink { return c.opts.CutWalk(id, link) }
}

// atRestOf is node id's AtRestKeys, or nil when the cluster runs in plaintext. A nil interface,
// not a typed nil, so the node asks for nothing.
func (c *Cluster) atRestOf(id string) wire.AtRestKeys {
	if c.opts.AtRest == nil {
		return nil
	}
	return c.opts.AtRest(id)
}

// PepperFile is node id's cluster password key file; it exists once the node holds the key.
func (c *Cluster) PepperFile(id string) clusterpepper.File {
	return clusterpepper.File{Path: filepath.Join(c.members[id].dir, clusterpepper.FileName)}
}

func (c *Cluster) pepperFileOf(id string) wire.PepperFile {
	if !c.opts.ClusterPepper {
		return nil
	}
	return c.PepperFile(id)
}

func (c *Cluster) beforePepperFetchOf(id string) func(context.Context, string) error {
	if c.opts.BeforePepperFetch == nil {
		return nil
	}
	return func(_ context.Context, member string) error { return c.opts.BeforePepperFetch(id, member) }
}

// SetStateRange makes node id declare r the next time it opens (a Restart, or a node not yet
// opened), standing in for a build at another level.
func (c *Cluster) SetStateRange(id string, r cluster.StateRange) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.opts.StateRanges == nil {
		c.opts.StateRanges = map[string]cluster.StateRange{}
	}
	c.opts.StateRanges[id] = r
}

func (c *Cluster) stateRangeOf(id string) *cluster.StateRange {
	c.mu.Lock()
	defer c.mu.Unlock()
	if r, ok := c.opts.StateRanges[id]; ok {
		return &r
	}
	return nil
}

// standInRingFormats gives every level of a stand-in's declared range that the build's table
// lacks a ring format, one above the build's per level, so a node that stands in for a later build
// can open; nil when the build knows every declared level.
func standInRingFormats(r *cluster.StateRange) map[uint8]int {
	if r == nil || *r == (cluster.StateRange{}) {
		return nil
	}
	own, _ := wire.RingFormatOfLevel(cluster.StateLevel)
	var rows map[uint8]int
	for level := int(r.Min); level <= int(r.Max); level++ {
		if _, ok := wire.RingFormatOfLevel(uint8(level)); ok {
			continue
		}
		if rows == nil {
			rows = map[uint8]int{}
		}
		rows[uint8(level)] = own + level - int(cluster.StateLevel)
	}
	return rows
}

func (c *Cluster) clientAddrOf(id, dataAddr string) string {
	if c.opts.ClientAddr == nil {
		return ""
	}
	return c.opts.ClientAddr(id, dataAddr)
}

// KeyID is node id's key id: what the node prints on its start-up line, and what join --key-id takes.
func (c *Cluster) KeyID(id string) string {
	c.tb.Helper()
	keyID, ok := c.fingerprintOf(id)
	if !ok {
		c.tb.Fatalf("harness: no key for %s", id)
	}
	return keyID
}

// fingerprintOf is node id's key id.
func (c *Cluster) fingerprintOf(id string) (string, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if m, ok := c.members[id]; ok {
		return m.fp, true
	}
	fp, ok := c.spare[id]
	return fp, ok
}

func (c *Cluster) raftTimeout() time.Duration {
	if c.opts.ProductRaftTimings {
		return 0
	}
	if c.opts.RaftTimeout > 0 {
		return c.opts.RaftTimeout
	}
	return 150 * time.Millisecond
}

// raftLease is the leader lease: the whole heartbeat timeout unless a test set RaftTimeout, which
// keeps the library's half of it. Five nodes share one process, and under -race that process stops
// for 50 to 80 ms whenever the heap grows (BUG-1088), which a 75 ms lease cannot ride out: the
// leader stepped down with four of five voters answering.
func (c *Cluster) raftLease() time.Duration {
	if c.opts.RaftTimeout > 0 {
		return c.raftTimeout() / 2
	}
	return c.raftTimeout()
}

func (c *Cluster) recordError(err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	text := err.Error()
	for watched := range c.errWatch {
		if strings.Contains(text, watched) {
			c.errWatch[watched]++
		}
	}
	if len(c.errs) < 200 {
		c.errs = append(c.errs, text)
	}
}

// WatchErrors starts counting the background errors that contain text, from now on.
func (c *Cluster) WatchErrors(text string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.errWatch == nil {
		c.errWatch = map[string]int{}
	}
	c.errWatch[text] = 0
}

// ErrorsSeen is how many background errors containing text arrived since WatchErrors(text).
func (c *Cluster) ErrorsSeen(text string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.errWatch[text]
}

// BackgroundErrors are the errors nodes reported from background work, for a failing test
// to print.
func (c *Cluster) BackgroundErrors() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string(nil), c.errs...)
}

func (c *Cluster) close() {
	c.mu.Lock()
	var nodes []*wire.Node
	for _, m := range c.members {
		if m.node != nil && !m.killed {
			nodes = append(nodes, m.node)
		}
	}
	c.mu.Unlock()
	// A stalled node's reads block until it is unstalled, and a test that fails while one is
	// stalled would hang its own cleanup; a node whose applies are held would hold its close.
	for _, id := range c.ids {
		c.faults.Stall(id, false)
		c.members[id].releaseApplyHold()
		c.members[id].releasePublishHold()
		c.members[id].openStepGate()
	}
	for _, n := range nodes {
		// Abruptly: a test that ends is not a restart, and a handover per leader would only
		// make every multi-node test's end slower.
		if err := n.CloseAbruptly(); err != nil {
			c.tb.Logf("harness: closing a node: %v", err)
		}
	}
	c.mu.Lock()
	held := c.heldReplays
	c.mu.Unlock()
	if held {
		// Every node is closed, so no replay pass can be reading the hold.
		wire.HoldBootReplaysForTest(nil)
	}
	if c.tb.Failed() {
		for _, e := range c.BackgroundErrors() {
			c.tb.Logf("background error: %s", e)
		}
	}
}

// IDs lists the node ids in creation order.
func (c *Cluster) IDs() []string { return append([]string(nil), c.ids...) }

// Node returns the running node id, or fails the test when it is killed.
func (c *Cluster) Node(id string) *wire.Node {
	c.tb.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	m, ok := c.members[id]
	if !ok || m.node == nil || m.killed {
		c.tb.Fatalf("harness: node %q is not running; running nodes are %v", id, c.runningLocked())
	}
	return m.node
}

// nodeIfRunning is Node without the Fatalf: a node a schedule kills between a caller's
// Running check and its use is reported as not running, so a client goroutine can record
// the write as refused instead of ending the whole test.
func (c *Cluster) nodeIfRunning(id string) (*wire.Node, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	m, ok := c.members[id]
	if !ok || m.node == nil || m.killed {
		return nil, false
	}
	return m.node, true
}

func (c *Cluster) runningLocked() []string {
	var out []string
	for _, id := range c.ids {
		if m := c.members[id]; m.node != nil && !m.killed {
			out = append(out, id)
		}
	}
	return out
}

// Running lists the nodes that are up.
func (c *Cluster) Running() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.runningLocked()
}

// Await polls cond every 10 ms until it holds, failing the test with what was awaited.
func (c *Cluster) Await(what string, timeout time.Duration, cond func() bool) {
	c.tb.Helper()
	c.awaitWhile(func() string { return what }, timeout, cond, func() {})
}

// awaitWhile is Await that calls waiting between two looks at cond, and asks what for its words
// only when it gives up, so they can say what was still missing. The fault schedule's runner
// waits with it: a timed fault whose hold runs out during the wait is lifted by waiting, where
// a plain Await would keep the fault on for as long as it waits (BUG-0995).
func (c *Cluster) awaitWhile(what func() string, timeout time.Duration, cond func() bool, waiting func()) {
	c.tb.Helper()
	deadline := time.Now().Add(timeout)
	for !cond() {
		if time.Now().After(deadline) {
			c.tb.Fatalf("harness: gave up after %s waiting for %s; background errors: %v", timeout, what(), c.BackgroundErrors())
		}
		waiting()
		time.Sleep(10 * time.Millisecond)
	}
}

// AwaitSeedPassesCurrent waits until every running data member's seeding driver has finished a
// pass over the state it holds. A node that is stopped inside a pass is not stopped where a real
// stop leaves it: it has no record of the pairs the pass had not reached, so on its return it pulls
// each one as a down member (BUG-1011), which takes tens of seconds and is not what a test about
// a stop or a kill is judging. A witness runs no pass and is not waited for.
func (c *Cluster) AwaitSeedPassesCurrent(timeout time.Duration) {
	c.tb.Helper()
	if hook := c.opts.AwaitingSeedPasses; hook != nil {
		hook()
	}
	c.Await("every running member's seeding pass to cover its committed state", timeout, func() bool {
		for _, id := range c.Running() {
			node := c.Node(id)
			for _, member := range node.State().Members {
				if member.ID == id && !member.Witness && node.SeedPassedSeq() < uint64(node.State().StateSeq) {
					return false
				}
			}
		}
		return true
	})
}

// MoveLeader makes node id the Raft leader, asking whoever leads to hand over until id leads. A
// test that holds a chosen node's apply moves leadership to it first. It fails the test, as a
// precondition, when id does not lead within 20 s.
func (c *Cluster) MoveLeader(id string) {
	c.tb.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for !c.Node(id).IsLeader() {
		if !time.Now().Before(deadline) {
			c.tb.Fatalf("PRECONDITION NOT REACHED: %s did not become the leader within 20 s (leaders now: %v)", id, c.leaders())
		}
		for _, other := range c.Running() {
			if other != id && c.Node(other).IsLeader() {
				// The library can refuse or time out after a transfer that worked (BUG-0820): only
				// who leads decides, so the error is a reason to look again.
				_ = c.Node(other).TransferLeadershipForTest(id)
			}
		}
		// sleep-lint:allow polling interval inside a loop bounded by the 20 s deadline
		time.Sleep(20 * time.Millisecond)
	}
}

// AssertLeadershipHeld fails the test as a precondition unless leader still leads in term. A test
// that holds an apply and depends on who leads calls it at its end: an election in between means
// the test measured another schedule than its own, which is rig noise, not a verdict.
func (c *Cluster) AssertLeadershipHeld(leader string, term uint64) {
	c.tb.Helper()
	node := c.Node(leader)
	if now := node.RaftTerm(); !node.IsLeader() || now != term {
		c.tb.Fatalf("PRECONDITION NOT REACHED: %s was to lead term %d throughout; it leads: %v, its term is now %d (leaders now: %v)", leader, term, node.IsLeader(), now, c.leaders())
	}
}

// AwaitLeader waits for a leader among the running nodes and returns its id.
func (c *Cluster) AwaitLeader(timeout time.Duration) string {
	c.tb.Helper()
	var leader string
	c.Await("a Raft leader among "+fmt.Sprint(c.Running()), timeout, func() bool {
		for _, id := range c.Running() {
			if c.Node(id).IsLeader() {
				leader = id
				return true
			}
		}
		return false
	})
	return leader
}

// ProposeAsLeader sends a cluster command through the node that leads the cluster now and,
// when the refusal says nothing was changed, asks which node leads and sends again through that
// one, until within is spent. It is the bounded condition for a test step that needs a leader: a
// leader of five voters steps down for an instant after a member is killed and again after its
// dead row commits (BUG-1088), and the node found before that no longer leads and may not even
// know who does, so it refuses every command it cannot relay (BUG-1103).
func (c *Cluster) ProposeAsLeader(within time.Duration, send func(ctx context.Context, leader *wire.Node) error) error {
	c.tb.Helper()
	deadline := time.Now().Add(within)
	ctx, cancel := context.WithDeadline(context.Background(), deadline)
	defer cancel()
	for {
		err := send(ctx, c.Node(c.AwaitLeader(time.Until(deadline))))
		if err == nil {
			return nil
		}
		if !mayPassOnRetry(err) || !time.Now().Before(deadline) {
			return err
		}
		// sleep-lint:allow polling interval inside a loop that already has the failover budget as its deadline
		time.Sleep(50 * time.Millisecond)
	}
}

// mayPassOnRetry reports whether err is a refusal that says nothing was changed and asks for a
// retry: UNAVAILABLE (no leader is elected yet, a leader that stepped down, a node that could
// not relay the command), LEASE_LAPSED and NO_QUORUM.
func mayPassOnRetry(err error) bool {
	if IsTransientRefusal(err) {
		return true
	}
	var refusal *cluster.Error
	return errors.As(err, &refusal) && refusal.Code == cluster.CodeUnavailable
}

// AwaitConverged waits until every running node has applied the same state_seq and epoch.
func (c *Cluster) AwaitConverged(timeout time.Duration) cluster.ClusterState {
	c.tb.Helper()
	return c.awaitConvergedWhile(timeout, func() {})
}

// awaitConvergedWhile is AwaitConverged that calls waiting between two looks (see awaitWhile).
func (c *Cluster) awaitConvergedWhile(timeout time.Duration, waiting func()) cluster.ClusterState {
	c.tb.Helper()
	var agreed cluster.ClusterState
	c.awaitWhile(func() string { return "every running node to apply the same epoch and state_seq" }, timeout, func() bool {
		var first *cluster.ClusterState
		for _, id := range c.Running() {
			state := c.Node(id).State()
			if state.StateSeq == 0 {
				return false
			}
			if first == nil {
				first = &state
				continue
			}
			if state.Epoch != first.Epoch || state.StateSeq != first.StateSeq {
				return false
			}
		}
		if first != nil {
			agreed = *first
		}
		return first != nil
	}, waiting)
	return agreed
}

// ---- faults ------------------------------------------------------------------------

// Partition cuts every node of one group from every node of the others, in both
// directions: connections across the cut are severed and new dials refused. A node not
// named is in no group and stays connected to everyone.
func (c *Cluster) Partition(groups ...[]string) {
	for i, group := range groups {
		for _, other := range groups[i+1:] {
			for _, a := range group {
				for _, b := range other {
					c.faults.block(a, b)
				}
			}
		}
	}
}

// Pause cuts one node from all the others while its process keeps running.
func (c *Cluster) Pause(id string) {
	var rest []string
	for _, other := range c.ids {
		if other != id {
			rest = append(rest, other)
		}
	}
	c.Partition([]string{id}, rest)
}

// Stall makes a node stop answering while every connection to it stays open (true), or
// answer again (false): a stopped process, not a closed one.
func (c *Cluster) Stall(id string, stalled bool) { c.faults.Stall(id, stalled) }

// Heal removes every partition.
func (c *Cluster) Heal() { c.faults.Heal() }

// DelayChannel adds d to every write from one node to another on a channel.
func (c *Cluster) DelayChannel(from, to string, ch transport.Channel, d time.Duration) {
	c.faults.DelayChannel(from, to, ch, d)
}

// DropReplies loses the answers on a channel between two nodes while on is true; see Faults.DropReplies.
func (c *Cluster) DropReplies(from, to string, ch transport.Channel, on bool) {
	c.faults.DropReplies(from, to, ch, on)
}

// DropChannel cuts the channel between two nodes and refuses its next dials.
func (c *Cluster) DropChannel(from, to string, ch transport.Channel, dials int) {
	c.faults.DropChannel(from, to, ch, dials)
}

// FailDisk makes a node's log refuse appends (true) or work again (false).
func (c *Cluster) FailDisk(id string, failing bool) { c.members[id].disk.failing.Store(failing) }

// FailAcks makes every acknowledgement a node's copy side tries to send fail (true) or work again
// (false). The attempt is counted either way: AckAttempts says how many were made, so a test can
// see that a record was applied and its ack tried before it kills the node.
func (c *Cluster) FailAcks(id string, failing bool) { c.members[id].acks.failing.Store(failing) }

// AckAttempts is how many acknowledgements the node has tried to send since it was created.
func (c *Cluster) AckAttempts(id string) int64 { return c.members[id].acks.attempts.Load() }

// StreamCounts is how many calls and records a node has sent on the replication stream since it
// was created. A call carries one record or ack on the per-record path and several on the
// batched one, so a test reads Calls below Entries as the batch in use.
type StreamCounts struct {
	// AckCalls and AckEntries are the node's copy-side acknowledgement calls and the acks in them.
	AckCalls, AckEntries int64
	// WriteCalls and WriteEntries are the node's owner-side WRITE calls and the records in them.
	WriteCalls, WriteEntries int64
}

// StreamCounts reports the stream traffic the node has sent, counted in front of its replication link.
func (c *Cluster) StreamCounts(id string) StreamCounts {
	acks := c.members[id].acks
	return StreamCounts{AckCalls: acks.calls.Load(), AckEntries: acks.entries.Load(), WriteCalls: acks.writeCalls.Load(), WriteEntries: acks.writeEntries.Load()}
}

// CatchUpRequests is how many catch-up requests node id has sent to node source, counted in front of its replication link.
func (c *Cluster) CatchUpRequests(id, source string) int64 {
	return c.members[id].acks.catchUpsTo(source).Load()
}

// SlowSupervisor makes every supervisor step of node id wait d before its control calls (0
// removes the delay): a slow activation ask, voter reconcile or disk on a loaded host, while
// the network and the node's quorum rounds stay as fast as ever (BUG-0808).
func (c *Cluster) SlowSupervisor(id string, d time.Duration) { c.members[id].slowStep.Store(int64(d)) }

// HoldStop is SlowSupervisor with a wait the node's stop does not end: a stop of node id that
// finds a supervisor step waiting takes up to d longer, with the node's background work already
// ended and its connections still open. It stands in for a control call that is slow to return
// while a server shuts down.
func (c *Cluster) HoldStop(id string, d time.Duration) {
	c.members[id].slowStepOutlastsStop.Store(d > 0)
	c.members[id].slowStep.Store(int64(d))
}

// SetVoters changes cluster.voters for the nodes opened from now on, as an operator does by editing the
// setting and restarting each node in turn.
func (c *Cluster) SetVoters(voters int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.opts.Voters = voters
}

// FailPromotions makes the next count promotions of an active joiner (the vote a joiner waited for)
// fail on whichever node leads, as PromoteWithin is refused on a slow disk; the leader retries on its
// own. PromotionFailuresLeft says how many have not yet been used.
func (c *Cluster) FailPromotions(count int) { c.promotionFailures.Store(int32(count)) }

// PromotionFailuresLeft is how many of the failures FailPromotions set are still to come.
func (c *Cluster) PromotionFailuresLeft() int { return int(c.promotionFailures.Load()) }

// FailRegistrations makes the next count registrations of a joining node fail after the leader
// added it to the Raft configuration, the way a leader change or three STATE_MOVED answers cut a
// join between its two commits (BUG-0971).
func (c *Cluster) FailRegistrations(count int) { c.registrationFailures.Store(int32(count)) }

// failRegistration is the nodes' BeforeJoinerRegistration: it fails while FailRegistrations has
// failures left.
func (c *Cluster) failRegistration(id string) error {
	if hook := c.opts.AfterJoinerAdded; hook != nil {
		hook(id)
	}
	for {
		left := c.registrationFailures.Load()
		if left <= 0 {
			return nil
		}
		if c.registrationFailures.CompareAndSwap(left, left-1) {
			// The cut that matters is the one after the leader sent the joiner its state, so the
			// failure waits (bounded) until the joiner names this cluster.
			if joiner, running := c.nodeIfRunning(id); running {
				deadline := time.Now().Add(10 * time.Second)
				for joiner.State().ClusterID == ([16]byte{}) && time.Now().Before(deadline) {
					time.Sleep(10 * time.Millisecond)
				}
			}
			return fmt.Errorf("harness: registration of %s failed on purpose (%d failures left)", id, left-1)
		}
	}
}

// failPromotion is the nodes' BeforeJoinerPromotion: it fails while FailPromotions has failures left.
func (c *Cluster) failPromotion(id string) error {
	for {
		left := c.promotionFailures.Load()
		if left <= 0 {
			return nil
		}
		if c.promotionFailures.CompareAndSwap(left, left-1) {
			return fmt.Errorf("harness: promotion of %s failed on purpose (%d failures left)", id, left-1)
		}
	}
}

// GateSupervisor shuts a gate in node id's supervisor steps: the next step to reach its
// BeforeSupervisorWork point closes entered and waits, as does every step after it, until release
// runs or the node stops. That point is after the step's noteState, so while the gate is shut the
// node's lease settings stay those of the state its supervisor last noted, however far its state
// machine applies. release is idempotent, and closing the cluster opens every gate.
func (c *Cluster) GateSupervisor(id string) (entered <-chan struct{}, release func()) {
	c.tb.Helper()
	m := c.members[id]
	gate := &supervisorGate{entered: make(chan struct{}), release: make(chan struct{})}
	if !m.stepGate.CompareAndSwap(nil, gate) {
		c.tb.Fatalf("harness: %s's supervisor is already gated; release it first", id)
	}
	return gate.entered, func() {
		if m.stepGate.CompareAndSwap(gate, nil) {
			close(gate.release)
		}
	}
}

// waitStepGate waits at the node's supervisor gate while one is shut.
func (m *member) waitStepGate(ctx context.Context) {
	gate := m.stepGate.Load()
	if gate == nil {
		return
	}
	gate.enteredOnce.Do(func() { close(gate.entered) })
	select {
	case <-gate.release:
	case <-ctx.Done():
	}
}

// openStepGate opens the node's supervisor gate, if one is shut.
func (m *member) openStepGate() {
	if gate := m.stepGate.Swap(nil); gate != nil {
		close(gate.release)
	}
}

// noteRenewal is the node's OnLeaseRenewal: it keeps the renewal in the node's lease trace.
func (m *member) noteRenewal(renewal wire.LeaseRenewal) {
	m.renewalMu.Lock()
	defer m.renewalMu.Unlock()
	if len(m.renewals) == maxRenewals {
		m.renewals = append(m.renewals[:0], m.renewals[maxRenewals/2:]...)
	}
	m.renewals = append(m.renewals, Renewal{Seen: time.Now(), LeaseRenewal: renewal})
}

// Renewals is node id's lease trace: every renewal its lease accepted since the cluster opened
// it, oldest first (the newest maxRenewals at most), across restarts.
func (c *Cluster) Renewals(id string) []Renewal {
	m := c.members[id]
	m.renewalMu.Lock()
	defer m.renewalMu.Unlock()
	return slices.Clone(m.renewals)
}

// HoldApply stops node id applying committed commands from now on, until release runs: its
// committed state stays where it is while its Raft log still takes and acknowledges entries, so
// commits go on without it, and its control channel and lease renewer keep running. release is
// idempotent, and closing the cluster releases every hold, so no state machine is left blocked.
//
// A held node stops acknowledging Raft entries after about 128 commits. Hold the leader (as H2b
// does) past that, and its VerifyLeader stops answering, so every member's lease lapses. Commit a
// handful of entries while a node is held.
//
// (Measured: the library hands applies to the state machine through a channel of 128 batches; a
// probe with two voters and the follower held committed 130 entries and the 131st did not finish
// in 3 s.)
func (c *Cluster) HoldApply(id string) (release func()) {
	c.tb.Helper()
	m := c.members[id]
	held := make(chan struct{})
	if !m.applyHold.CompareAndSwap(nil, &held) {
		c.tb.Fatalf("harness: %s is already held; release it before holding it again", id)
	}
	// Whoever takes the channel out closes it, so a release after the cluster's close (or a
	// second release) closes nothing twice.
	return func() {
		if m.applyHold.CompareAndSwap(&held, nil) {
			close(held)
		}
	}
}

// HoldPublish parks node id's schema publisher from now on, until release runs: a schema bump it
// applies is committed on the node (its state_seq and committed schema version move) and its published
// version stays where it was, which is the window of BUG-1186 between "applied" and "published". The
// publisher runs on the node's state machine goroutine, so the node applies nothing further while it
// is held; hold it for a handful of commits only (HoldApply's limit applies). release is idempotent,
// and closing the cluster releases every hold.
func (c *Cluster) HoldPublish(id string) (release func()) {
	c.tb.Helper()
	m := c.members[id]
	held := make(chan struct{})
	if !m.publishHold.CompareAndSwap(nil, &held) {
		c.tb.Fatalf("harness: %s publish is already held; release it before holding it again", id)
	}
	return func() {
		if m.publishHold.CompareAndSwap(&held, nil) {
			close(held)
		}
	}
}

// waitPublishHold is the node's BeforePublish: it waits while the node's publish is held.
func (m *member) waitPublishHold(uint64, int64) {
	if held := m.publishHold.Load(); held != nil {
		<-*held
	}
}

// releasePublishHold ends the node's publish hold, if any.
func (m *member) releasePublishHold() {
	if held := m.publishHold.Swap(nil); held != nil {
		close(*held)
	}
}

// readIndexAskHookOf is node id's ClusterOptions.BeforeReadIndexAsk: Options.BeforeReadIndexAsk with the
// node's id, nil when the test set none.
func (c *Cluster) readIndexAskHookOf(id string) func() {
	hook := c.opts.BeforeReadIndexAsk
	if hook == nil {
		return nil
	}
	return func() { hook(id) }
}

// AppliedSeq is the state_seq node id has applied.
func (c *Cluster) AppliedSeq(id string) int64 { return c.Node(id).State().StateSeq }

// waitApplyHold is the node's ApplyGate: it waits while the node is held (HoldApply).
func (m *member) waitApplyHold(byte) {
	if held := m.applyHold.Load(); held != nil {
		<-*held
	}
}

// releaseApplyHold ends the node's apply hold, if any.
func (m *member) releaseApplyHold() {
	if held := m.applyHold.Swap(nil); held != nil {
		close(*held)
	}
}

// waitSlowStep is the node's BeforeSupervisorWork: it waits the configured delay, or until
// the node closes.
func (m *member) waitSlowStep(ctx context.Context) {
	m.waitStepGate(ctx)
	delay := time.Duration(m.slowStep.Load())
	if delay <= 0 {
		return
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	stopped := ctx.Done()
	if m.slowStepOutlastsStop.Load() {
		stopped = nil
	}
	select {
	case <-stopped:
	case <-timer.C:
	}
}

// SlowDisk makes every append to a node's log take at least d (0 removes the fault).
func (c *Cluster) SlowDisk(id string, d time.Duration) { c.members[id].disk.slowNanos.Store(int64(d)) }

// HoldDisk makes every append to node id's log wait until release is called: the node receives what
// it is sent and answers its peers, and writes none of it down. Where SlowDisk acts by time, this
// acts by order, so a test can keep a copy behind for as long as its setup takes on any host and let
// it catch up at the moment it chooses. release may be called more than once; call it before the
// node closes, or the close waits on the held append. Holding a disk that is already held fails the
// test: release the first hold before taking another.
func (c *Cluster) HoldDisk(id string) (release func()) {
	c.tb.Helper()
	release, held := c.members[id].disk.hold()
	if !held {
		c.tb.Fatalf("HoldDisk(%s): the disk of %s is already held; call the first hold's release before holding it again", id, id)
	}
	return release
}

// Kill stops a node and keeps its directory and address. It is a clean stop of the
// process's work, not a crash of the disk; peers see their connections to it die. A leader
// that is killed hands nothing over (wire.Node.CloseAbruptly): to the other voters it is a
// leader lost without notice, which is what the failure tests are about. Stop is the stop
// an operator's restart makes.
//
// It stands for a process that died, so from the moment it is called the node is dead to
// everyone outside it (BUG-1000). Its connections are cut first, in both directions: Node.Close
// takes a second or more on a loaded host, and until it returned the half-closed node kept
// sending and receiving. And a call already inside the node, made through the in-process API
// the tests use, may still return an answer while or after the node closes; the ledger does
// not take one (answeredAlive), because no client of a dead process receives it.
func (c *Cluster) Kill(id string) {
	c.tb.Helper()
	c.stop(id, (*wire.Node).CloseAbruptly, true)
}

// Stop stops a node the way a server stops on SIGTERM (wire.Node.Close): a leader hands
// leadership to another voter first, so its connections stay up until Close returns: the
// handover needs them. Otherwise it is Kill.
func (c *Cluster) Stop(id string) {
	c.tb.Helper()
	c.stop(id, (*wire.Node).Close, false)
}

// StoppingNode is the node a Stop is closing. Node refuses it from the moment Stop begins, and the
// drain is the time a test wants to talk to it: its reads and its refusals are what the drain is about.
func (c *Cluster) StoppingNode(id string) *wire.Node {
	c.tb.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	m, ok := c.members[id]
	if !ok || m.node == nil {
		c.tb.Fatalf("harness: node %q was never opened", id)
	}
	return m.node
}

// StopDrainResult is what the drain of node id's last Stop found: the zero value when the node was
// killed, or stopped with no drain to run.
func (c *Cluster) StopDrainResult(id string) wire.StopDrainResult {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.members[id].stopResult
}

// stop closes node id with closeNode. A died process (died) is dead to its peers before the
// close begins; a stop that hands over is cut off only once the close has returned.
func (c *Cluster) stop(id string, closeNode func(*wire.Node) error, died bool) {
	c.tb.Helper()
	c.mu.Lock()
	m := c.members[id]
	node := m.node
	if node == nil || m.killed {
		c.mu.Unlock()
		c.tb.Fatalf("harness: node %q is not running", id)
	}
	m.killed = true
	c.mu.Unlock()
	involves := func(conn *faultConn) bool { return conn.to == id || conn.from == id }
	if died {
		c.faults.setDead(id, true)
		c.faults.sever(involves)
	}
	err := closeNode(node)
	c.mu.Lock()
	m.stopResult = node.StopDrainResult()
	c.mu.Unlock()
	if err != nil {
		// A TLS close-notify on a connection the kill already tore down is not a failure.
		if !strings.Contains(err.Error(), "closeNotify") {
			c.tb.Fatalf("harness: stopping %s: %v", id, err)
		}
	}
	c.faults.setDead(id, true)
	c.faults.sever(involves)
}

// answeredAlive reports whether an answer that node gave for id can have reached a client: the
// node is the one running under that id now. A node Kill has begun to stop, or one that was
// killed and replaced by a restart while the call was inside it, is a dead process, and what
// its in-process call returns afterwards was never sent to anyone.
func (c *Cluster) answeredAlive(id string, node *wire.Node) bool {
	running, up := c.nodeIfRunning(id)
	return up && running == node
}

// Restart reopens a killed node on its own directory and address.
func (c *Cluster) Restart(id string) {
	c.tb.Helper()
	c.restartWhile(id, func() {})
}

// RestartFounder is Restart for a node a zero-config server restarts: it opens as the founder it
// was (no seed list), the way a server with no seeds does, instead of in join mode. A founder that
// is the sole member then moves its own address when its advertise changed (Raft.UpdateOwnAddress).
func (c *Cluster) RestartFounder(id string) {
	c.tb.Helper()
	c.reopenAs(id, false)
	c.awaitConvergedWhile(30*time.Second, func() {})
	c.awaitLeasesWhile(30*time.Second, func() {})
}

// TryRestartFounder is TryRestart for a node opened as the founder it was (see RestartFounder): it
// returns the node's refusal, or the error an update of its own address ends with, and leaves the
// node killed.
func (c *Cluster) TryRestartFounder(id string) error {
	c.tb.Helper()
	c.mu.Lock()
	m := c.members[id]
	killed := m != nil && m.node != nil && m.killed
	c.mu.Unlock()
	if !killed {
		c.tb.Fatalf("harness: node %q is running; kill it before restarting", id)
	}
	return c.openErr(id, nil, false)
}

// restartWhile is Restart that calls waiting between two looks at the cluster (see awaitWhile).
func (c *Cluster) restartWhile(id string, waiting func()) {
	c.tb.Helper()
	c.reopen(id)
	// The reopened node has applied nothing until its leader reaches it: wait for it to hold
	// the cluster's state and a lease, as a client would before sending it a write.
	c.awaitConvergedWhile(30*time.Second, waiting)
	c.awaitLeasesWhile(30*time.Second, waiting)
}

// reopen reopens a killed node without waiting for it to catch up: a test about a node the
// cluster refuses (another build) would wait forever.
func (c *Cluster) reopen(id string) {
	c.tb.Helper()
	c.reopenAs(id, true)
}

// reopenAs is reopen in join mode or as a founder.
func (c *Cluster) reopenAs(id string, join bool) {
	c.tb.Helper()
	c.mu.Lock()
	m := c.members[id]
	if m.node == nil || !m.killed {
		c.mu.Unlock()
		c.tb.Fatalf("harness: node %q is running; kill it before restarting", id)
	}
	c.mu.Unlock()
	c.open(id, nil, join)
}

// TryRestart reopens a killed node on its own directory and returns the node's refusal, if it
// refuses to open, instead of failing the test: for a test about a directory the node must not
// start on. The node stays killed after a refusal, so the directory can be put back and the node
// restarted.
func (c *Cluster) TryRestart(id string) error {
	c.tb.Helper()
	c.mu.Lock()
	m := c.members[id]
	if m.node == nil || !m.killed {
		c.mu.Unlock()
		c.tb.Fatalf("harness: node %q is running; kill it before restarting", id)
	}
	c.mu.Unlock()
	return c.openErr(id, nil, true)
}

// NewKey gives the killed node id a fresh key (its keys directory is made again) and keeps its
// directory, Raft state and address: the node comes back as another machine on the same address
// holding the old log. RestartUnsynced starts it again (BUG-0971).
func (c *Cluster) NewKey(id string) {
	c.tb.Helper()
	c.mu.Lock()
	m := c.members[id]
	killed := m != nil && m.killed
	c.mu.Unlock()
	if !killed {
		c.tb.Fatalf("harness: node %q must be killed before NewKey", id)
	}
	keys := filepath.Join(m.dir, "keys")
	if err := os.RemoveAll(keys); err != nil {
		c.tb.Fatalf("harness: removing the keys of %s: %v", id, err)
	}
	serverCfg, fp, err := transport.MakeServerTLSConfig(keys)
	if err != nil {
		c.tb.Fatalf("harness: making a new key for %s: %v", id, err)
	}
	trust, err := peer.NewTrust(serverCfg, []string{fp})
	if err != nil {
		c.tb.Fatalf("harness: pinning the new key of %s: %v", id, err)
	}
	c.mu.Lock()
	m.fp, m.trust = fp, trust
	m.key = serverCfg.Certificates[0].PrivateKey.(ed25519.PrivateKey)
	c.mu.Unlock()
}

// WipeRing kills node id (if it runs) and removes its ring directory (its Badger store, its log and its Raft
// state) while keeping its key, its pin on every member and its address: the start the vouched-cut
// and encryption refusals once advised ("move the ring directory aside, keep keys/"). The node stays
// killed; RestartUnsynced starts it again on the empty directory (BUG-0870).
func (c *Cluster) WipeRing(id string) {
	c.tb.Helper()
	// A node killed already (a member removed while it was down) has only its directory to wipe.
	c.mu.Lock()
	member, known := c.members[id]
	running := known && member.node != nil && !member.killed
	c.mu.Unlock()
	if !known {
		c.tb.Fatalf("harness: WipeRing of %s: no such node", id)
	}
	if running {
		c.Kill(id)
	}
	dir := c.DataDir(id)
	if err := os.RemoveAll(dir); err != nil {
		c.tb.Fatalf("harness: removing the ring directory of %s: %v", id, err)
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		c.tb.Fatalf("harness: recreating the empty ring directory of %s: %v", id, err)
	}
}

// RestartUnsynced reopens a killed node on its own directory and address and returns at once,
// without waiting for it to hold the cluster's state.
func (c *Cluster) RestartUnsynced(id string) { c.tb.Helper(); c.reopen(id) }

// joinForming registers id through leader, and while the answer is that no leader is elected yet, through
// whichever opened node leads a moment later: promoting the member before can start an election in a
// cluster that is still forming, on a loaded host more than on a quiet one. It returns the node that
// registered id, or the last refusal when ctx ends.
func (c *Cluster) joinForming(ctx context.Context, leader *wire.Node, id string) (*wire.Node, error) {
	for {
		err := leader.JoinRegisterOnly(ctx, id, c.members[id].addr)
		if err == nil || !strings.Contains(err.Error(), "retry in a moment") {
			return leader, err
		}
		select {
		case <-ctx.Done():
			return leader, err
		case <-time.After(100 * time.Millisecond):
		}
		c.mu.Lock()
		for _, m := range c.members {
			if m.node != nil && m.node.IsLeader() {
				leader = m.node
			}
		}
		c.mu.Unlock()
	}
}

// activateForming activates a member while the cluster forms. With Options.JoinerActivation the
// member asks for its own activation at the same time, and whichever commits second is refused
// STATE_MOVED: that refusal is asked again, and a member another activation already made active is
// done. Anything else is returned.
func activateForming(ctx context.Context, leader *wire.Node, id string) error {
	for {
		err := leader.Activate(ctx, id)
		if err == nil || !stateMoved(err) {
			return err
		}
		for _, m := range leader.State().Members {
			if m.ID == id && m.State == cluster.MemberActive {
				return nil
			}
		}
		if ctx.Err() != nil {
			return err
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// stateMoved says the FSM refused a command because the state moved under it.
func stateMoved(err error) bool {
	var refusal *cluster.Error
	return errors.As(err, &refusal) && refusal.Code == cluster.CodeStateMoved
}

// logLines is a Raft logger's output, kept for a test to read.
type logLines struct {
	mu    sync.Mutex
	lines []string
}

// Write implements io.Writer: hclog hands it one line per call.
func (l *logLines) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.lines = append(l.lines, strings.TrimRight(string(p), "\n"))
	return len(p), nil
}

// raftLogger is the nodes' Raft logger: silent, or captured when Options.CaptureLog is set.
func (c *Cluster) raftLogger() hclog.Logger {
	if !c.opts.CaptureLog {
		return hclog.NewNullLogger()
	}
	// Info, so a test also reads the operator lines a node writes at Info (the cluster password
	// key's creation, hand-out and heal).
	return hclog.New(&hclog.LoggerOptions{Name: "peer", Level: hclog.Info, Output: &c.logs})
}

// LogLines is every line the nodes logged at WARN or above since the cluster opened, when
// Options.CaptureLog is set; nil otherwise.
func (c *Cluster) LogLines() []string {
	c.logs.mu.Lock()
	defer c.logs.mu.Unlock()
	return slices.Clone(c.logs.lines)
}

// beforeSeedPassOf is the node's BeforeSeedPass: the option with the node's id, or nil.
func (c *Cluster) beforeSeedPassOf(id string) func(ctx context.Context, stateSeq uint64) {
	if c.opts.BeforeSeedPass == nil {
		return nil
	}
	return func(ctx context.Context, stateSeq uint64) { c.opts.BeforeSeedPass(ctx, id, stateSeq) }
}
