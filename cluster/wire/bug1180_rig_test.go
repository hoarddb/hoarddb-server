package wire_test

import (
	"bytes"
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/harness"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
	"github.com/hoarddb/hoarddb-server/transport"
)

// The rigs of the BUG-1180 tests: a three-node RF 2 ring with one bucket whose declaration pair a
// follower owns, and the restart that leaves that follower with its state not loaded.

const (
	bug1180DB    = "bug1180"
	bug1180Bound = 90 * time.Second
)

// bug1180Rig is a three-node ring, a bucket, and the roles of its members.
type bug1180Rig struct {
	c                            *harness.Cluster
	leader                       *wire.Node
	leaderID, owner, coordinator string
	bucket                       string
	dbID                         uint64
	bucketID                     uint64
	declSlot                     uint16
}

func newBug1180Rig(t *testing.T) bug1180Rig {
	t.Helper()
	return newBug1180RigWith(t, harness.Options{})
}

// newBug1180RigWith is newBug1180Rig with test hooks in the cluster's options; the rig's own settings
// (joiner activation, the write concern timeout, a 1 s Raft timeout unless options choose one, and no
// stall handover) are set on top of them. The tests hold applies and depend on who leads: the Raft
// timeout keeps a loaded host's pauses from electing another leader, and AssertLeadershipHeld reports
// one that happened anyway.
func newBug1180RigWith(t *testing.T, options harness.Options) bug1180Rig {
	t.Helper()
	return newBug1180RigDeclaredOn(t, options, func(rig bug1180Rig) string { return rig.owner })
}

// newBug1186Rig is newBug1180Rig with the bucket's declaration on the coordinator, not on the owner.
// BUG-1186's tests hold the owner's apply to keep it the lagging entry node. With the declaration on
// the held node nobody else can learn the altered table: a member ahead of a declaration owner that has
// not published the version is refused DECL_UNAVAILABLE (BUG-1050), so a client could never get the new
// header from the alter node. With it on the coordinator the entry node still lags and the alter node
// still hands out the header.
func newBug1186Rig(t *testing.T) bug1180Rig {
	t.Helper()
	return newBug1180RigDeclaredOn(t, harness.Options{}, func(rig bug1180Rig) string { return rig.coordinator })
}

// newBug1186RigDeclaredOnLeader is newBug1186Rig with the declaration stored on the leader, which a test
// that kills the coordinator does not stop. A declaration whose owner is killed moves to a member that
// has to prove its copy current (BUG-1177) before it vouches for it, and a test about something else
// would be refused UNAVAILABLE in that window.
func newBug1186RigDeclaredOnLeader(t *testing.T) bug1180Rig {
	t.Helper()
	return newBug1180RigDeclaredOn(t, harness.Options{}, func(rig bug1180Rig) string { return rig.leaderID })
}

func newBug1180RigDeclaredOn(t *testing.T, options harness.Options, declaredOn func(bug1180Rig) string) bug1180Rig {
	t.Helper()
	options.JoinerActivation, options.WCTimeout = true, 5*time.Second
	// A held leader keeps the leadership: these tests depend on who leads.
	options.NoStallHandOver = true
	// The harness's 150 ms Raft timeout elects on a short stall of a loaded host. These tests hold a node's
	// apply, and a held node that then leads grants no lease and keeps the leadership, so every node
	// answers NO_QUORUM until the release.
	if options.RaftTimeout == 0 && !options.ProductRaftTimings {
		options.RaftTimeout = time.Second
	}
	c := harness.NewCluster(t, 3, options)
	ctx := context.Background()
	rig := bug1180Rig{c: c}
	rig.leaderID = c.AwaitLeader(10 * time.Second)
	rig.leader = c.Node(rig.leaderID)
	if _, err := rig.leader.CreateDatabaseRF(ctx, bug1180DB, 2); err != nil {
		t.Fatalf("creating the database: %v", err)
	}
	c.AwaitConverged(10 * time.Second)
	rig.dbID = uint64(rig.leader.State().Databases[0].ID)
	for _, id := range c.IDs() {
		switch {
		case id == rig.leaderID:
		case rig.owner == "":
			rig.owner = id
		default:
			rig.coordinator = id
		}
	}
	declarer := declaredOn(rig)
	for i := range 5000 {
		name := fmt.Sprintf("b%d", i)
		slot, err := wire.PlacementOf(bug1180DB, "_buckets", name)
		if err != nil {
			t.Fatal(err)
		}
		if owner, ok := c.Node(rig.owner).OwnerOfSlot(slot, rig.dbID); ok && owner == declarer {
			rig.bucket, rig.declSlot = name, slot
			break
		}
	}
	if rig.bucket == "" {
		t.Fatal("no bucket name places its declaration on the chosen node")
	}
	bug1180Retry(t, c, "creating the bucket", func() error {
		id, err := rig.leader.CreateBucket(ctx, bug1180DB, rig.bucket, wire.Field{Name: "name", Type: "string"})
		rig.bucketID = id
		return err
	})
	c.AwaitLeases(30 * time.Second)
	return rig
}

// addField alters the bucket through node, adding one string field.
func (rig bug1180Rig) addField(ctx context.Context, node *wire.Node, field string) error {
	_, err := node.AlterBucket(ctx, bug1180DB, rig.bucket, wire.AlterChange{Add: []wire.FieldEntry{{Name: field, Type: "string"}}})
	return err
}

// declaration is the owner's stored declaration pair: its position and bytes.
func (rig bug1180Rig) declaration(t *testing.T) (cluster.Position, []transport.SeedEntry) {
	t.Helper()
	position, entries, err := rig.c.Node(rig.owner).PairDump(rig.declSlot, rig.dbID)
	if err != nil {
		t.Fatalf("reading the declaration pair on %s: %v", rig.owner, err)
	}
	return position, entries
}

// bug1180Gate holds the apply of the first alter's bump on one node. It is the HoldAppliesForTest gate,
// set before the ring opens and armed only for the reopen of the chosen node.
type bug1180Gate struct {
	mu      sync.Mutex
	node    string
	armed   bool
	bumps   int
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func newBug1180Gate() *bug1180Gate {
	return &bug1180Gate{entered: make(chan struct{}), release: make(chan struct{})}
}

func (g *bug1180Gate) hold(id string, kind byte) {
	g.mu.Lock()
	if !g.armed || id != g.node {
		g.mu.Unlock()
		return
	}
	holdHere := false
	if kind == cluster.CommandBumpSchema {
		g.bumps++
		holdHere = g.bumps == 1
	}
	g.mu.Unlock()
	if holdHere {
		select {
		case <-g.entered:
		default:
			close(g.entered)
		}
		<-g.release
	}
}

func (g *bug1180Gate) let() { g.once.Do(func() { close(g.release) }) }

// bug1180Retry repeats send until it succeeds, pausing for leases between tries.
func bug1180Retry(t *testing.T, c *harness.Cluster, what string, send func() error) {
	t.Helper()
	var last error
	for deadline := time.Now().Add(60 * time.Second); time.Now().Before(deadline); {
		if last = send(); last == nil {
			return
		}
		c.AwaitLeases(30 * time.Second)
		time.Sleep(300 * time.Millisecond)
	}
	t.Fatalf("%s: %v", what, last)
}

func bug1180WaitMember(t *testing.T, c *harness.Cluster, watcher, member string, state cluster.MemberState) {
	t.Helper()
	c.Await(fmt.Sprintf("%s to show %s as %v", watcher, member, state), 30*time.Second, func() bool {
		for _, m := range c.Node(watcher).State().Members {
			if m.ID == member {
				return m.State == state
			}
		}
		return false
	})
}

// bug1180PairHolds reports whether any key or value of the dumped pair contains word.
func bug1180PairHolds(entries []transport.SeedEntry, word string) bool {
	for _, entry := range entries {
		if bytes.Contains(entry.Key, []byte(word)) || bytes.Contains(entry.Value, []byte(word)) {
			return true
		}
	}
	return false
}

// requireHeldNotLeading keeps the leadership off the nodes whose apply the test holds: such a leader cannot
// apply its term barrier, so it grants no lease and no probe can be answered before the release. A held node
// that leads hands the leadership over, and the run fails as not having reached its precondition if it
// still leads after three hand-overs.
func (rig bug1180Rig) requireHeldNotLeading(t *testing.T) {
	t.Helper()
	for attempt := 0; ; attempt++ {
		held := ""
		for _, id := range rig.c.Running() {
			if (id == rig.owner || id == rig.coordinator) && rig.c.Node(id).IsLeader() {
				held = id
			}
		}
		if held == "" {
			return
		}
		if attempt == 3 {
			t.Fatalf("PRECONDITION NOT REACHED: held node %s is the leader", held)
		}
		successor, err := rig.c.Node(held).HandOverForTest()
		t.Logf("held node %s led; handed the leadership to %q (error: %v)", held, successor, err)
	}
}

// requireDeclarationHolder fails at once when the member reads the declaration from a node other than the
// restarted owner: its slot moved, and the run cannot show what that owner vouches for.
func (rig bug1180Rig) requireDeclarationHolder(t *testing.T) {
	t.Helper()
	if holder, known := rig.leader.OwnerOfSlot(rig.declSlot, rig.dbID); !known || holder != rig.owner {
		t.Fatalf("PRECONDITION NOT REACHED: the declaration slot %d is held by %q (known %v), not by the restarted owner %s", rig.declSlot, holder, known, rig.owner)
	}
}

// bug1180Restarted is a ring whose declaration owner restarted with the apply of the first alter's bump
// held, so its Raft state stops below that bump and StateLoaded stays false. The coordinator's apply is
// held at the version below the bump too, so the admission fence does not refuse the next alter first.
type bug1180Restarted struct {
	bug1180Rig
	committed int64
	// term is the Raft term the rig's leader led when the holds were in place.
	term uint64
	gate *bug1180Gate
	// releaseCoordinator ends the hold of the coordinator's apply.
	releaseCoordinator func()
}

// restartOwnerBelowFirstAlter builds that ring. The first alter (adding Email) is acknowledged; the
// owner is then killed and reopened with that alter's bump held, and the replayed move's holds are over.
func restartOwnerBelowFirstAlter(t *testing.T) bug1180Restarted {
	t.Helper()
	gate := newBug1180Gate()
	wire.HoldAppliesForTest(gate.hold)
	t.Cleanup(func() { wire.HoldAppliesForTest(nil) })
	rig := newBug1180Rig(t)
	// Registered after the ring's own cleanup, so it runs first: a held node cannot close.
	t.Cleanup(gate.let)
	c, ctx := rig.c, context.Background()

	c.Kill(rig.owner)
	bug1180WaitMember(t, c, rig.leaderID, rig.owner, cluster.MemberDown)
	c.Await("the survivors to hold a lease", 30*time.Second, func() bool {
		for _, id := range c.Running() {
			if !c.Node(id).LeaseValid() {
				return false
			}
		}
		return true
	})
	c.Restart(rig.owner)
	c.Await(rig.owner+" committed active at every node", 60*time.Second, func() bool {
		for _, id := range c.Running() {
			for _, member := range c.Node(id).State().Members {
				if member.ID == rig.owner && member.State != cluster.MemberActive {
					return false
				}
			}
		}
		return true
	})
	c.Await("every hold of the move back to end", 5*time.Minute, func() bool {
		for _, id := range c.Running() {
			if c.Node(id).HandoffHoldCounts(rig.dbID).Held != 0 {
				return false
			}
		}
		return true
	})
	rig.requireHeldNotLeading(t)
	releaseCoordinator := c.HoldApply(rig.coordinator)
	t.Cleanup(releaseCoordinator)
	term := rig.leader.RaftTerm()
	c.AssertLeadershipHeld(rig.leaderID, term)
	bug1180Retry(t, c, "the first alter", func() error { return rig.addField(ctx, rig.leader, "Email") })
	committed := rig.leader.State().Databases[0].SchemaVersion

	// The restarted owner answers no probe until its apply is released, so with the default three failures a
	// slow restart commits it down and its slots move to another copy. Then the owner of the declaration is
	// not the node under test: a member reads the whole declaration from the new owner, which is correct and
	// makes the tests' premise false (seen: an insert answered nil from the member's own copy).
	if err := rig.leader.SetSetting(ctx, "probe_failures", 1000); err != nil {
		t.Fatalf("setting probe_failures: %v", err)
	}
	rig.requireHeldNotLeading(t)
	c.Kill(rig.owner)
	gate.mu.Lock()
	gate.node, gate.armed, gate.bumps = rig.owner, true, 0
	gate.mu.Unlock()
	c.RestartUnsynced(rig.owner)
	select {
	case <-gate.entered:
	case <-time.After(bug1180Bound):
		t.Fatalf("PRECONDITION NOT REACHED: %s never reached the apply of the first alter's bump", rig.owner)
	}
	owner := c.Node(rig.owner)
	c.Await("the replayed move's holds to end on the restarted owner", bug1180Bound, func() bool {
		return owner.HandoffHoldCounts(rig.dbID).Held == 0
	})
	if owner.StateLoaded() {
		t.Fatalf("PRECONDITION NOT REACHED: %s loaded with its bump apply held", rig.owner)
	}
	if got := c.Node(rig.coordinator).State().Databases[0].SchemaVersion; got >= committed {
		t.Fatalf("PRECONDITION NOT REACHED: coordinator %s is at schema_version %d, the cluster at %d", rig.coordinator, got, committed)
	}
	rig.requireHeldNotLeading(t)
	rig.requireDeclarationHolder(t)
	t.Logf("restarted owner %s: StateLoaded=false, schema_version %d (cluster %d), applied state_seq %d (leader %d)",
		rig.owner, owner.State().Databases[0].SchemaVersion, committed, owner.State().StateSeq, rig.leader.State().StateSeq)
	return bug1180Restarted{bug1180Rig: rig, committed: committed, term: term, gate: gate, releaseCoordinator: releaseCoordinator}
}
