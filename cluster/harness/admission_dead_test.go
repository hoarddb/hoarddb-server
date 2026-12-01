package harness_test

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/harness"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
	"github.com/hoarddb/hoarddb-server/transport"
)

// The admission spec's S1 tests (replication-admission-spec section 9): what a dead member may do,
// and how a down or dead member comes back.

// deadSoon is P0 with a three-second dead_ms, so a member that stays down is committed dead within
// the test's patience.
func deadSoon() harness.Profile {
	profile := maps.Clone(harness.P0)
	profile["dead_ms"] = 3000
	return profile
}

// handlerRan reports whether a call's answer shows the receiver admitted the connection and ran a
// handler: a reply, or a refusal the handler wrote. Any other error is a connection the receiver
// closed at the handshake.
func handlerRan(err error) bool {
	var refused *transport.WireError
	return err == nil || errors.As(err, &refused)
}

// TestADeadMemberIsRefusedAtTheHandshakeNotOnlyDialledAround: [admission spec S1: a member that a
// partition kept away past dead_ms is committed dead while its process runs on, so it comes back
// presenting the incarnation its row holds and the incarnation check passes it. The members stopped
// dialling it when it went dead; here it dials them. A new control connection it opens to a live
// member, on its own pinned key, is closed at the handshake. The same connection was served while
// the member was active]. Red while admission looks the row up and never reads its state.
func TestADeadMemberIsRefusedAtTheHandshakeNotOnlyDialledAround(t *testing.T) {
	c := harness.NewCluster(t, 3, harness.Options{Timings: deadSoon()})
	leader := c.AwaitLeader(10 * time.Second)
	victim := followerOf(t, c)
	msg, err := transport.NewControlMessage(transport.Envelope{}, transport.PepperRequest{Nonce: [transport.PepperNonceLen]byte{7}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.CallAs(victim, leader, transport.ChannelControl, msg); !handlerRan(err) {
		t.Fatalf("%s as an active member was not served by %s, so the test would prove nothing: %v", victim, leader, err)
	}

	var others []string
	for _, id := range c.IDs() {
		if id != victim {
			others = append(others, id)
		}
	}
	c.Partition([]string{victim}, others)
	row := awaitRowIn(t, c, victim, 40*time.Second, cluster.MemberDead)
	if hello := c.Node(victim).Hello(); int64(hello.Incarnation) != row.Incarnation {
		t.Fatalf("%s presents incarnation %d and its dead row holds %d; the test needs them equal, so only the state can refuse it", victim, hello.Incarnation, row.Incarnation)
	}
	for _, to := range others {
		c.Await(to+" to apply "+victim+" dead", 20*time.Second, func() bool {
			applied, ok := memberOf(c.Node(to).State(), victim)
			return ok && applied.State == cluster.MemberDead
		})
		// CallAs dials directly, past the partition: the dead member reaches the live one.
		if _, err := c.CallAs(victim, to, transport.ChannelControl, msg); handlerRan(err) {
			t.Fatalf("%s served a new control connection from %s, whose committed row is dead (answer: %v)", to, victim, err)
		}
	}
}

// TestARepairOfADownMemberIsAllowedBeforeDead: [admission spec S1 delta, section 4.10: replace-node
// is accepted as soon as the member is committed down; the operator does not wait dead_ms (ten
// minutes) for dead. A member whose ring directory was lost is committed down, replaced at once,
// and is active again under a newer incarnation]. Guard-only: the behaviour ships
// (cluster/wire:Node.replaceOnLeader). BREAK: take MemberDown out of the states it accepts.
func TestARepairOfADownMemberIsAllowedBeforeDead(t *testing.T) {
	c := harness.NewCluster(t, 3, harness.Options{FastDetection: true, JoinerActivation: true})
	victim := followerOf(t, c)
	before := wipeAndAwaitDown(t, c, victim)
	if before.State != cluster.MemberDown {
		t.Fatalf("%s is %s, and the test needs it down, not dead, when it is replaced", victim, before.State)
	}
	if _, err := c.Membership(c.AwaitLeader(10*time.Second)).ReplaceNode(replaceCtx(t), victim, c.Addr(victim), c.KeyID(victim), false); err != nil {
		t.Fatalf("replace-node of %s while it is down, before it is dead: %v", victim, err)
	}
	after := awaitRowIn(t, c, victim, 60*time.Second, cluster.MemberActive)
	if after.Incarnation <= before.Incarnation {
		t.Fatalf("the replaced %s is active at incarnation %d, not newer than the %d it was down at", victim, after.Incarnation, before.Incarnation)
	}
}

// deadOwnedID returns an id of replaceBucket that node owns, so a write node takes alone is one
// only node holds.
func deadOwnedID(t *testing.T, c *harness.Cluster, database, node string) string {
	t.Helper()
	for i := range 2000 {
		id := fmt.Sprintf("only-%d", i)
		owner, _, err := c.Node(node).Owner(proofCtx(t), database, replaceBucket, id)
		if err != nil {
			t.Fatal(err)
		}
		if owner == node {
			return id
		}
	}
	t.Fatalf("no id among 2000 is owned by %s", node)
	return ""
}

// TestAReAdmittedDeadMemberReseedsAndDoesNotCatchUp: [admission spec S1 delta, section 4.7 (the
// BUG-0858 shape): a member cut off from the others takes one write at concern one inside its lease,
// which no other copy ever receives, and is committed dead. It is re-admitted the way the refusal
// says: its ring directory is moved aside, it starts on an empty one and replace-node gives it its
// identity back. It then holds the documents the survivors hold, pulled from them, and the record
// only it held is on no member and in no read]. Guard-only: the behaviour ships. BREAK: start the
// node again on the ring directory it had (the statement must then refuse it, or the record returns).
func TestAReAdmittedDeadMemberReseedsAndDoesNotCatchUp(t *testing.T) {
	const database = "back"
	c := harness.NewCluster(t, 3, harness.Options{Timings: deadSoon(), JoinerActivation: true, WCTimeout: 5 * time.Second})
	ids := replaceSeed(t, c, database, 3, 12)
	victim := followerOf(t, c)
	only := deadOwnedID(t, c, database, victim)
	var others []string
	for _, id := range c.IDs() {
		if id != victim {
			others = append(others, id)
		}
	}

	// The write must land inside the cut-off member's lease, before its last majority round is
	// older than the quorum bound (three heartbeats). A loaded host can let that bound pass between
	// the partition and the insert, and the member then refuses until the partition ends, so a
	// refusal of that kind starts the cut over from a healed cluster with fresh rounds; any other
	// refusal fails the test.
	var err error
	for attempt := 1; attempt <= 5; attempt++ {
		c.Heal()
		c.AwaitLeases(30 * time.Second)
		c.Partition([]string{victim}, others)
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		_, err = c.Node(victim).Insert(ctx, database, replaceBucket, bson.D{{Key: "_id_", Value: only}, {Key: "name", Value: "held by one"}}, wire.WithConcern(machine.ConcernOne))
		cancel()
		if err == nil || !harness.IsTransientRefusal(err) {
			break
		}
	}
	if err != nil {
		t.Fatalf("%s, cut off but inside its lease, did not take the write only it will hold: %v", victim, err)
	}
	if _, found, err := c.Node(victim).LocalDocument(proofCtx(t), database, replaceBucket, only); err != nil || !found {
		t.Fatalf("%s does not hold %s after acknowledging it (found %v, err %v); the test would prove nothing", victim, only, found, err)
	}
	awaitRowIn(t, c, victim, 40*time.Second, cluster.MemberDead)

	c.Kill(victim)
	ring := c.DataDir(victim)
	if err := os.Rename(ring, filepath.Join(filepath.Dir(ring), "moved-aside")); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(ring, 0o700); err != nil {
		t.Fatal(err)
	}
	c.Heal()
	c.RestartUnsynced(victim)
	if _, err := replaceOnceReported(t, c, c.AwaitLeader(10*time.Second), victim); err != nil {
		t.Fatalf("replace-node of the dead %s on an empty ring directory: %v", victim, err)
	}
	c.AwaitActiveWhileSeedingMoves(victim, replaceSeedStall, replaceSeedCeiling)
	if held := requireCopiesHeld(t, c, database, victim, ids); held != len(ids) {
		t.Fatalf("%s holds %d of the %d documents after its re-seed; at replication factor 3 it holds a copy of each", victim, held, len(ids))
	}
	for _, id := range c.IDs() {
		if _, found, err := c.Node(id).LocalDocument(proofCtx(t), database, replaceBucket, only); err != nil || found {
			t.Errorf("%s holds %s, which only the dead member's old directory held (found %v, err %v)", id, only, found, err)
		}
		// A read forwarded to the member that just came back may find its connection in backoff;
		// only an answer about the record counts.
		var last error
		c.Await("a read of "+only+" through "+id+" to answer NOT_FOUND", 30*time.Second, func() bool {
			_, last = c.Node(id).Get(proofCtx(t), database, replaceBucket, only)
			var refusal *cluster.Error
			if last == nil {
				t.Fatalf("a read of %s through %s found it: the record only the dead member held came back with it", only, id)
			}
			return errors.As(last, &refusal) && refusal.Code == cluster.CodeNotFound
		})
	}
	c.Await(victim+" to vote again", 30*time.Second, func() bool {
		return slices.Contains(c.Node(c.AwaitLeader(10*time.Second)).State().Voters, victim)
	})
}

// TestADeadVoterThatRunsStillLetsTheClusterElect: [admission review finding F1: a
// member committed dead stays a voter in the Raft configuration (nothing demotes it before a
// countersigned removal), so the leader counts its acknowledgements. Here n2 is partitioned past
// dead_ms, restarted on its own directory, and healed: its row is dead, its process runs, and it
// acknowledges entries from the leader. An entry then commits on the leader and n2 only, and the
// leader stops. The two nodes left must be able to elect a leader; if a dead row's Raft
// connections are refused, n2 (whose log is ahead) cannot win and n3 (whose log is behind) cannot
// either, with two of three processes up, and no replace-node can commit to repair it.]
// Red while Raft.AdmitPeer refuses a dead row on the Raft channel; green when it judges a dead row
// only on the channels that need state.
func TestADeadVoterThatRunsStillLetsTheClusterElect(t *testing.T) {
	c := harness.NewCluster(t, 3, harness.Options{Timings: deadSoon()})
	leader := c.AwaitLeader(10 * time.Second)
	victim := followerOf(t, c)
	var other string
	for _, id := range c.IDs() {
		if id != leader && id != victim {
			other = id
		}
	}
	c.Partition([]string{victim}, []string{leader, other})
	awaitRowIn(t, c, victim, 40*time.Second, cluster.MemberDead)
	c.Kill(victim)
	c.Heal()
	c.RestartUnsynced(victim)
	// Its connections of before the dead commit are gone with the process, so every dial it makes
	// is a new one that admission judges. The leader keeps dialling it.
	time.Sleep(3 * time.Second)
	if state := c.Node(leader).State(); len(state.Voters) != 3 {
		t.Fatalf("voters are %v: the test needs the dead member still a voter", state.Voters)
	}
	c.Partition([]string{other}, []string{leader, victim})
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	_, err := c.Node(leader).CreateDatabase(ctx, "onlyab")
	cancel()
	if err != nil {
		t.Skipf("the entry did not commit on %s and %s, so the scenario was not reached: %v", leader, victim, err)
	}
	c.Kill(leader)
	c.Heal()
	c.Await("a leader among the two nodes left, one of them committed dead", 40*time.Second, func() bool {
		return c.Node(victim).IsLeader() || c.Node(other).IsLeader()
	})
}

// TestAReplaceIsHeldToTheKeyIDTheOperatorGave: [owner ruling 2026-11-24, S3-e: replace-node takes
// --key-id like join. The machine that answers for a down member may be a new one, so the key id
// the operator copied from its start-up line is the check: a replace without it is refused and says
// to run it with that key id; one under another key id is refused naming both, and the node there
// is sent nothing; neither changes the row. The right key id replaces it]. Red while replace-node
// commits whatever key answers at the address.
func TestAReplaceIsHeldToTheKeyIDTheOperatorGave(t *testing.T) {
	c := harness.NewCluster(t, 3, harness.Options{FastDetection: true, JoinerActivation: true})
	victim := followerOf(t, c)
	before := wipeAndAwaitDown(t, c, victim)
	refused := func(what, keyID string, want ...string) {
		t.Helper()
		_, err := c.Membership(c.AwaitLeader(10*time.Second)).ReplaceNode(replaceCtx(t), victim, c.Addr(victim), keyID, false)
		if err == nil {
			t.Fatalf("a replace %s was not refused", what)
		}
		for _, text := range want {
			if !strings.Contains(err.Error(), text) {
				t.Errorf("the refusal of a replace %s does not say %q: %v", what, text, err)
			}
		}
		row, _ := memberOf(c.Node(c.AwaitLeader(10*time.Second)).State(), victim)
		if row.Incarnation != before.Incarnation {
			t.Fatalf("a replace %s moved %s to incarnation %d", what, victim, row.Incarnation)
		}
	}
	refused("without --key-id", "", "needs --key-id", "start-up line", "Nothing was changed")
	wrong := c.KeyID(c.AwaitLeader(10 * time.Second))
	refused("under another node's key id", wrong, wrong, c.KeyID(victim), "sent nothing")
	// S4-f: the replace's identity dial is held to the named key, and nothing after it compares the
	// key: with the hold removed this replace is not refused at all. (The node's own trust cannot show
	// what the replace sent: the leader's probe of a down member pushes it the ledger anyway.)
	if _, err := c.Membership(c.AwaitLeader(10*time.Second)).ReplaceNode(replaceCtx(t), victim, c.Addr(victim), c.KeyID(victim), false); err != nil {
		t.Fatalf("a replace under the node's own key id: %v", err)
	}
	awaitRowIn(t, c, victim, 60*time.Second, cluster.MemberActive)
}
