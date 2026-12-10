package harness_test

import (
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/harness"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
)

// RU-2 acceptance tests through the harness (the ru2-note record). L is this build's level. The
// personas are this build with a declared range, as in rolling_contract_test.go: {L, L+1} stands in
// for the next release and {L+1, L+2} for the one after it. Every persona here declares a Writes
// that RU-2 must not read (contract R1: Writes is max(applied version, Min)), so these tests also
// pin that the declared override seams stub Min and Max only (cluster-version spec 6.2).

// ru2Identity asks node asker for target's identity and returns the range target advertises.
func ru2Identity(t *testing.T, c *harness.Cluster, asker, target string) (cluster.StateRange, error) {
	t.Helper()
	identity, err := c.Node(asker).AskIdentity(proofCtx(t), target, c.Addr(target))
	return identity.Range, err
}

// ru2AwaitAdvertised waits until n1 hears target advertise want and also holds, and fails with
// requirement and the last answer heard when it does not within timeout.
func ru2AwaitAdvertised(t *testing.T, c *harness.Cluster, target string, want cluster.StateRange, timeout time.Duration, also func() bool, requirement string) {
	t.Helper()
	var got cluster.StateRange
	var err error
	// sleep-lint:allow spaces the identity asks inside the deadline; the answer, not the sleep, decides
	for deadline := time.Now().Add(timeout); ; time.Sleep(50 * time.Millisecond) {
		got, err = ru2Identity(t, c, "n1", target)
		if err == nil && got == want && also() {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("after %s, not met: %s; last answer %+v, %v", timeout, requirement, got, err)
		}
	}
}

// TestTheNextReleaseAdvertisesTheClusterVersionThroughARollALeaderChangeAndARollback (R1 in every
// state RU-2 reaches inside one release): three nodes of this build at RF 2 advertise {L, L, L}
// (before any upgrade). n3 is killed and restarted on its own directory as the next release
// declaring Writes L+1, its Max, as a build without dynamic Writes would; it must advertise
// {L, L+1, L}, because the applied cluster version is L, and so rejoin and serve (mixed). It then
// takes the leadership through a leader kill, and still writes L: the leader's Max is not the
// cluster's version. Killed and restarted again it writes L after the replay (nothing of RU-2's is
// stored). Rolled back to this build it advertises {L, L, L}, every acknowledged write reads back
// through every node, and no node's FORMAT or CLUSTER_VERSION moved. Against: the declared Writes
// read as it stands: this build's acceptors refuse a peer writing L+1 and n3 never rejoins (the red
// case of the rolling-upgrades contract, section 4).
func TestTheNextReleaseAdvertisesTheClusterVersionThroughARollALeaderChangeAndARollback(t *testing.T) {
	const persona = "n3"
	level := cluster.StateLevel
	this := cluster.BuildStateRange() // the build reads the release before it too: {L-1, L, L}
	mixed := cluster.StateRange{Min: level, Max: level + 1, Writes: level}
	c, acked := t3Cluster(t, 2, 24, harness.Options{})
	before := map[string]rollingMarkers{}
	for _, id := range c.IDs() {
		before[id] = readRollingMarkers(t, c.DataDir(id))
		if got, err := ru2Identity(t, c, "n1", id); id != "n1" && (err != nil || got != this) {
			t.Fatalf("before any upgrade %s advertises %+v (%v), want %+v", id, got, err, this)
		}
	}

	c.Kill(persona)
	c.SetStateRange(persona, cluster.StateRange{Min: level, Max: level + 1, Writes: level + 1})
	c.RestartUnsynced(persona)
	ru2AwaitAdvertised(t, c, persona, mixed, 30*time.Second, func() bool {
		return c.Node(persona).State().StateSeq == c.Node("n1").State().StateSeq
	}, fmt.Sprintf("%s, the next release declaring Writes %d, advertises %+v at cluster version %d and rejoins", persona, level+1, mixed, level))
	c.AwaitLeases(30 * time.Second)
	requireActiveMember(t, c, persona)
	acked = append(acked, rollingWrites(t, c, persona, "rolled", 8)...)
	rollingReadEverywhere(t, c, acked)

	rollingMakeLeader(t, c, persona)
	if got, err := ru2Identity(t, c, "n1", persona); err != nil || got != mixed {
		t.Errorf("leading, the next release advertises %+v (%v), want %+v: the leader's Max is not the cluster's version", got, err, mixed)
	}
	acked = append(acked, rollingWrites(t, c, persona, "led", 8)...)

	c.Kill(persona)
	c.Restart(persona)
	if got, err := ru2Identity(t, c, "n1", persona); err != nil || got != mixed {
		t.Errorf("killed and restarted, the next release advertises %+v (%v), want %+v", got, err, mixed)
	}

	c.Kill(persona)
	c.SetStateRange(persona, cluster.BuildStateRange())
	c.Restart(persona)
	c.AwaitLeases(30 * time.Second)
	if got, err := ru2Identity(t, c, "n1", persona); err != nil || got != this {
		t.Errorf("rolled back, %s advertises %+v (%v), want %+v", persona, got, err, this)
	}
	acked = append(acked, rollingWrites(t, c, persona, "back", 8)...)
	rollingReadEverywhere(t, c, acked)
	for _, id := range c.IDs() {
		if got := readRollingMarkers(t, c.DataDir(id)); got != before[id] {
			t.Errorf("%s's markers moved: %+v, want %+v", id, got, before[id])
		}
	}
	if got := c.Node("n1").State().ClusterVersion; got != level {
		t.Errorf("the cluster version is %d after the roll, the leader change and the rollback, want %d", got, level)
	}
}

// TestAJoinerWhoseRangeContainsTheClusterVersionJoinsALeaderOneReleaseAhead (R6, the join rule,
// and the stateless acceptor of cluster-version spec 6.3): a one-node cluster bootstrapped by the
// next release ({L, L+1}) is at version L+1 (after finalize, as far as RU-2 reaches: the bootstrap
// commits the bootstrapper's Max); its node is rolled on to the release after ({L+1, L+2}). A fresh
// node on the next release ({L, L+1}) contains L+1, so the leader must admit it although the
// joiner, holding no state, writes its Min L, below the leader's Min; the joiner must take the
// leader's Raft dial (it skips its own Writes half while it holds no state); once it applied the
// state it advertises Writes L+1, and again after a kill and restart. Against: Overlaps as the join
// rule (refused: the joiner writes L below the leader's Min L+1).
func TestAJoinerWhoseRangeContainsTheClusterVersionJoinsALeaderOneReleaseAhead(t *testing.T) {
	level := cluster.StateLevel
	next := cluster.StateRange{Min: level, Max: level + 1, Writes: level}
	c := joinCluster(t, 1, 1, func(o *harness.Options) {
		o.StateRanges = map[string]cluster.StateRange{"n1": {Min: level, Max: level + 1, Writes: level + 1}, "n2": next}
	})
	c.Await(fmt.Sprintf("n1 at cluster version %d (its bootstrap)", level+1), 30*time.Second, func() bool {
		return c.Node("n1").State().ClusterVersion == level+1
	})
	c.Kill("n1")
	c.SetStateRange("n1", cluster.StateRange{Min: level + 1, Max: level + 2, Writes: level + 1})
	c.Restart("n1")

	joiner := c.OpenJoiner()
	if _, err := joinAt(t, c, "n1", joiner, false); err != nil {
		t.Fatalf("a joiner on {%d, %d}, whose range contains the cluster version %d, was refused by a leader on {%d, %d}: %v",
			level, level+1, level+1, level+1, level+2, err)
	}
	want := cluster.StateRange{Min: level, Max: level + 1, Writes: level + 1}
	ru2AwaitAdvertised(t, c, joiner, want, 30*time.Second, func() bool {
		return c.Node(joiner).State().ClusterVersion == level+1
	}, fmt.Sprintf("the joiner applies version %d and advertises %+v", level+1, want))
	c.Kill(joiner)
	c.Restart(joiner)
	if got, err := ru2Identity(t, c, "n1", joiner); err != nil || got != want {
		t.Errorf("killed and restarted, the joiner advertises %+v (%v), want %+v", got, err, want)
	}
}

// TestAJoinerMoreThanOneReleaseNewerIsRefusedAndNothingIsRegistered (R6's refusal, end to end): a
// node on the release after next ({L+1, L+2}) asks to join a cluster of this build at version L. Its
// range does not contain L, so it is refused with the text of
// cluster/wire TestAJoinerMoreThanOneReleaseNewerIsToldBothWaysOut, and the cluster commits nothing.
// Against: today's "a newer build cannot join an older cluster" text.
func TestAJoinerMoreThanOneReleaseNewerIsRefusedAndNothingIsRegistered(t *testing.T) {
	level := cluster.StateLevel
	c := joinCluster(t, 1, 1, func(o *harness.Options) {
		o.StateRanges = map[string]cluster.StateRange{"n2": {Min: level + 1, Max: level + 2, Writes: level + 1}}
	})
	joiner := c.OpenJoiner()
	before := c.Node("n1").State()
	_, err := joinAt(t, c, "n1", joiner, false)
	var refusal *cluster.Error
	if !errors.As(err, &refusal) || refusal.Code != cluster.CodeClusterMismatch {
		t.Fatalf("a joiner more than one release newer: %v, want a CLUSTER_MISMATCH refusal", err)
	}
	released := ""
	if release := cluster.ReleaseOf(level); release != "" {
		released = " (first released in " + release + ")"
	}
	want := fmt.Sprintf("cannot join %[1]s@%[2]s: node %[1]s runs build devel, which supports cluster versions %[3]d to %[4]d and is more than one release newer than this cluster, "+
		"and this cluster runs version %[5]d%[6]s. A cluster moves one release at a time: "+
		"upgrade every member to the next release and finalize the cluster ('status upgrade', 'finalize to <n>'), one release at a time, until it runs version %[3]d, "+
		"or start %[1]s on a build whose state_range includes %[5]d (hoarddb-server -v prints state_range on each), "+
		"then run 'join %[1]s@%[2]s' again.", joiner, c.Addr(joiner), level+1, level+2, level, released)
	if refusal.Message != want {
		t.Errorf("the text is\n%s\nwant\n%s", refusal.Message, want)
	}
	after := c.Node("n1").State()
	if _, ok := memberOf(after, joiner); ok || after.StateSeq != before.StateSeq {
		t.Fatalf("a refused join changed the cluster: state_seq %d to %d, member row present %v", before.StateSeq, after.StateSeq, ok)
	}
}

// TestAFreshNextReleaseNodeDeclaringItsMaxJoinsThisReleasesCluster (R1 before the node holds
// state, which is the next release's production path): the next release's BuildStateRange declares
// Writes = Max, so a fresh node of it declares {L, L+1, Writes L+1}. Holding no state, it must
// advertise Writes L (its Min) on the identity channel, so that this build's leader, whose check is
// Overlaps and never changes, admits it; it joins and, at version L, still writes L. Against: a node
// that reads its declared range until its state exists (this build refuses it: it writes L+1, above
// this build's Max), which breaks guarantee G2 of the rolling-upgrades contract.
func TestAFreshNextReleaseNodeDeclaringItsMaxJoinsThisReleasesCluster(t *testing.T) {
	level := cluster.StateLevel
	want := cluster.StateRange{Min: level, Max: level + 1, Writes: level}
	c := joinCluster(t, 1, 1, func(o *harness.Options) {
		o.StateRanges = map[string]cluster.StateRange{"n2": {Min: level, Max: level + 1, Writes: level + 1}}
	})
	joiner := c.OpenJoiner()
	if got, err := ru2Identity(t, c, "n1", joiner); err != nil || got != want {
		t.Fatalf("before it joins, a fresh next-release node declaring Writes %d (its Max) advertises %+v (%v), want %+v: a node with no state writes its Min",
			level+1, got, err, want)
	}
	if _, err := joinAt(t, c, "n1", joiner, false); err != nil {
		t.Fatalf("a fresh next-release node joining this build's cluster at version %d: %v", level, err)
	}
	ru2AwaitAdvertised(t, c, joiner, want, 30*time.Second, func() bool {
		row, ok := memberOf(c.Node("n1").State(), joiner)
		return ok && row.State == cluster.MemberActive && c.Node(joiner).State().ClusterVersion == level
	}, fmt.Sprintf("the joiner is active at version %d and advertises %+v", level, want))
}

// TestASkippedReleaseNodeIsRefusedAtOpenAndRollsBack (guard, green before RU-2; why the hold
// cannot form a cluster of its own today): three nodes on the next release ({L, L+1}) run at version
// L; n3 is restarted on the release after ({L+1, L+2}), an upgrade that skipped the finalize in
// between. While every level bump bumps the ring format (TestEveryStateLevelBumpBumpsTheRingFormat),
// its directory is in format f(L), below f(L+1), so RU-1's behind-format refusal stops it at the
// open, before any state is read: it never becomes a held member, and no set of such nodes can elect
// each other. The operator's way out is the one the text names: start it again on a build whose
// range includes L, which opens, is loaded and advertises {L, L+1, L}. Against: a dynamic range that
// widened the formats a node opens (it would open as a held node, and a cluster of them would lead
// and commit with no member refusing them).
func TestASkippedReleaseNodeIsRefusedAtOpenAndRollsBack(t *testing.T) {
	level := cluster.StateLevel
	next := cluster.StateRange{Min: level, Max: level + 1, Writes: level}
	c := harness.NewCluster(t, 3, harness.Options{Voters: 3, NoDetection: true,
		StateRanges: map[string]cluster.StateRange{"n2": next, "n3": next}})
	c.AwaitConverged(15 * time.Second)
	c.Kill("n1")
	c.SetStateRange("n1", next)
	c.Restart("n1")
	if got := c.Node("n1").State().ClusterVersion; got != level {
		t.Fatalf("SCENARIO NOT REACHED: the cluster is at version %d, want %d", got, level)
	}

	c.Kill("n3")
	c.SetStateRange("n3", cluster.StateRange{Min: level + 1, Max: level + 2, Writes: level + 2})
	err := c.TryRestart("n3")
	var behind *wire.RingFormatBehindRefusal
	if !errors.As(err, &behind) {
		t.Fatalf("a node on {%d, %d} opening a directory at cluster version %d: %v, want a *wire.RingFormatBehindRefusal", level+1, level+2, level, err)
	}
	if !strings.Contains(err.Error(), "Keep this directory: start the release that wrote it on it once") {
		t.Errorf("the refusal does not name the way back:\n%v", err)
	}

	c.SetStateRange("n3", next)
	c.Restart("n3")
	ru2AwaitAdvertised(t, c, "n3", next, 30*time.Second, func() bool { return c.Node("n3").StateLoaded() },
		fmt.Sprintf("rolled back to {%d, %d}, n3 is loaded and advertises %+v", level, level+1, next))
}
