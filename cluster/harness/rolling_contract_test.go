package harness_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/harness"
)

// nextReleaseRange is the range the stand-in for the next release declares (rolling-upgrades
// contract, "The acceptance test"): it runs this release's level and the one above, and writes at
// this release's level because the committed cluster version is this release's. Min is
// StateLevel, not BuildStateRange().Min: the next release's Min is the level this release ships at,
// whatever this release's own Min is.
func nextReleaseRange() cluster.StateRange {
	return cluster.StateRange{Min: cluster.StateLevel, Max: cluster.StateLevel + 1, Writes: cluster.StateLevel}
}

// rollingMarkers are the bytes of a node's two directory markers, FORMAT and CLUSTER_VERSION.
type rollingMarkers struct{ format, clusterVersion string }

func readRollingMarkers(t *testing.T, dataDir string) rollingMarkers {
	t.Helper()
	format, err := os.ReadFile(filepath.Join(dataDir, "FORMAT"))
	if err != nil {
		t.Fatalf("reading the ring format marker of %s: %v", dataDir, err)
	}
	clusterVersion, err := os.ReadFile(filepath.Join(dataDir, "CLUSTER_VERSION"))
	if err != nil {
		t.Fatalf("reading the cluster version marker of %s: %v", dataDir, err)
	}
	return rollingMarkers{format: string(format), clusterVersion: string(clusterVersion)}
}

// TestANextReleaseNodeRollsInAndBackOnItsOwnDirectory is the rolling-upgrade acceptance test of
// the rolling-upgrades contract spec: what a release must let the next one do. Three nodes of
// this build at RF 2 hold acknowledged writes; one restarts on its own directory as a stand-in for
// the next release (it declares nextReleaseRange and is otherwise this build: it reads and writes
// this release's formats and writes at the committed cluster version, which is the minimum the
// next release must do below finalize). It rejoins at this release's cluster version and serves,
// becomes the Raft leader, admits and seeds a fourth node of this build, and then rolls back to this
// build on the same directory. Every acknowledged write reads back through every node, and no
// node's FORMAT or CLUSTER_VERSION marker ever changes. A refusal or a crash here is this release
// standing in the next one's way, which no later release can repair. Against: the stand-in writing
// its own Max (L+1) instead of the committed version, as a newer build without dynamic Writes
// would: this build's acceptors refuse its connections and the restarted node never converges
// (observed 2026-11-23). Every later release copies this test with its own persona.
func TestANextReleaseNodeRollsInAndBackOnItsOwnDirectory(t *testing.T) {
	const persona = "n3"
	c, acked := t3Cluster(t, 2, 24, harness.Options{})
	before := map[string]rollingMarkers{}
	for _, id := range c.IDs() {
		before[id] = readRollingMarkers(t, c.DataDir(id))
	}

	// The roll: the node stops and comes back on its own directory as the next release.
	c.Kill(persona)
	c.SetStateRange(persona, nextReleaseRange())
	c.Restart(persona)
	c.AwaitConverged(60 * time.Second)
	c.AwaitLeases(30 * time.Second)
	identity, err := c.Node("n1").AskIdentity(proofCtx(t), persona, c.Addr(persona))
	if err != nil {
		t.Fatalf("this build asking the next release who it is: %v", err)
	}
	if identity.Range != nextReleaseRange() {
		t.Fatalf("SCENARIO NOT REACHED: %s declares %+v, want the next release's %+v", persona, identity.Range, nextReleaseRange())
	}
	if got := c.Node(persona).State().ClusterVersion; got != cluster.StateLevel {
		t.Fatalf("the next release applied cluster version %d, want this release's %d", got, cluster.StateLevel)
	}
	requireActiveMember(t, c, persona)
	acked = append(acked, rollingWrites(t, c, persona, "rolled", 8)...)
	rollingReadEverywhere(t, c, acked)

	// The next release leads.
	rollingMakeLeader(t, c, persona)
	acked = append(acked, rollingWrites(t, c, persona, "led", 8)...)

	// A node of this build joins through the next release's leadership and pulls its pairs.
	added := c.AddNode()
	c.ActivateWhileSeedingMoves(added, quorumSeedingStall, quorumSeedingBudget)
	c.AwaitConverged(60 * time.Second)
	c.AwaitLeases(30 * time.Second)
	if leads := c.AwaitLeader(30 * time.Second); leads != persona {
		t.Logf("the leadership moved to %s before %s was activated", leads, added)
	}
	held := t3Compare(t, c, added, acked)
	if held == 0 {
		t.Fatalf("SCENARIO NOT REACHED: the joiner %s holds none of the %d documents", added, len(acked))
	}
	t.Logf("%s joined through %s's leadership and holds %d of %d documents", added, persona, held, len(acked))
	acked = append(acked, rollingWrites(t, c, added, "joined", 8)...)
	rollingReadEverywhere(t, c, acked)

	// The rollback: the same node, the same directory, this release again.
	c.Kill(persona)
	c.SetStateRange(persona, cluster.BuildStateRange())
	c.Restart(persona)
	c.AwaitConverged(60 * time.Second)
	c.AwaitLeases(30 * time.Second)
	requireActiveMember(t, c, persona)
	acked = append(acked, rollingWrites(t, c, persona, "back", 8)...)
	rollingReadEverywhere(t, c, acked)

	t.Logf("%d acknowledged writes read back through %v", len(acked), c.Running())
	for _, id := range c.IDs() {
		got := readRollingMarkers(t, c.DataDir(id))
		want, seen := before[id]
		if !seen {
			want = before["n1"] // the joiner: a fresh directory carries what the founders carry
		}
		if got != want {
			t.Errorf("%s's markers moved: FORMAT %q CLUSTER_VERSION %q, want %q and %q", id, got.format, got.clusterVersion, want.format, want.clusterVersion)
		}
	}
	if got := c.Node("n1").State().ClusterVersion; got != cluster.StateLevel {
		t.Errorf("the committed cluster version is %d after the roll and the rollback, want %d", got, cluster.StateLevel)
	}
}

// TestANextReleaseNodeJoinsThisReleasesCluster is the other half of the acceptance test: a node
// added during a roll is on the next release from its first start. A fresh stand-in (the same
// persona as above) joins a cluster of this build through this build's leader, pulls its pairs from
// this build's nodes, is activated and serves; then it rolls back to this build on its directory.
// It pins this release's side of the join: the leader's range check (Overlaps, which in this
// release equals the contains-V rule because this release always writes the cluster version) and
// the REGISTER_MEMBER applier, which accepts a range {L, L+1} at version L. The joiner's FORMAT is
// this release's because the stand-in writes it; the real next release must do the same (H3).
func TestANextReleaseNodeJoinsThisReleasesCluster(t *testing.T) {
	const joiner = "n4"
	c, acked := t3Cluster(t, 2, 24, harness.Options{StateRanges: map[string]cluster.StateRange{joiner: nextReleaseRange()}})
	founders := readRollingMarkers(t, c.DataDir("n1"))
	if leader := c.AwaitLeader(30 * time.Second); leader == joiner {
		t.Fatalf("SCENARIO NOT REACHED: the joiner %s leads before it joined", joiner)
	}
	if added := c.AddNode(); added != joiner {
		t.Fatalf("the harness added %s, want %s", added, joiner)
	}
	c.ActivateWhileSeedingMoves(joiner, quorumSeedingStall, quorumSeedingBudget)
	c.AwaitConverged(60 * time.Second)
	c.AwaitLeases(30 * time.Second)
	held := t3Compare(t, c, joiner, acked)
	if held == 0 {
		t.Fatalf("SCENARIO NOT REACHED: the joiner %s holds none of the %d documents", joiner, len(acked))
	}
	t.Logf("the next release's %s joined through this build's leader and holds %d of %d documents", joiner, held, len(acked))
	acked = append(acked, rollingWrites(t, c, joiner, "joined", 8)...)
	rollingReadEverywhere(t, c, acked)

	c.Kill(joiner)
	c.SetStateRange(joiner, cluster.BuildStateRange())
	c.Restart(joiner)
	c.AwaitConverged(60 * time.Second)
	c.AwaitLeases(30 * time.Second)
	requireActiveMember(t, c, joiner)
	acked = append(acked, rollingWrites(t, c, joiner, "back", 8)...)
	rollingReadEverywhere(t, c, acked)
	t.Logf("%d acknowledged writes read back through %v", len(acked), c.Running())
	for _, id := range c.IDs() {
		if got := readRollingMarkers(t, c.DataDir(id)); got != founders {
			t.Errorf("%s's markers are FORMAT %q CLUSTER_VERSION %q, want the founders' %q and %q", id, got.format, got.clusterVersion, founders.format, founders.clusterVersion)
		}
	}
}

// requireActiveMember fails unless id's committed row is active.
func requireActiveMember(t *testing.T, c *harness.Cluster, id string) {
	t.Helper()
	c.Await(id+" active", 60*time.Second, func() bool {
		for _, member := range c.Node("n1").State().Members {
			if member.ID == id {
				return member.State == cluster.MemberActive
			}
		}
		return false
	})
}

// rollingWrites inserts count documents through node via, retrying through a restart window
// (review H8), and returns the ids acknowledged.
func rollingWrites(t *testing.T, c *harness.Cluster, via, prefix string, count int) []string {
	t.Helper()
	ids := make([]string, count)
	for i := range ids {
		ids[i] = fmt.Sprintf("%s-%03d", prefix, i)
		bug0834Retry(t, "insert "+ids[i]+" through "+via, func(ctx context.Context) error {
			_, err := c.Node(via).Insert(ctx, proofDB, proofBucket, bson.D{{Key: "_id_", Value: ids[i]}, {Key: "name", Value: "Ada " + ids[i]}})
			return err
		})
	}
	return ids
}

// rollingReadEverywhere reads every id through every running node.
func rollingReadEverywhere(t *testing.T, c *harness.Cluster, ids []string) {
	t.Helper()
	for _, via := range c.Running() {
		for _, id := range ids {
			bug0834Retry(t, "reading "+id+" through "+via, func(ctx context.Context) error {
				_, err := c.Node(via).Get(ctx, proofDB, proofBucket, id)
				return err
			})
		}
	}
}

// rollingMakeLeader moves the Raft leadership onto target without a production hook: the third
// node is cut off while the leader commits one entry, so its log is behind; the leader is then
// killed and the cut healed, and target is the only node left whose log can win the election.
func rollingMakeLeader(t *testing.T, c *harness.Cluster, target string) {
	t.Helper()
	leader := c.AwaitLeader(30 * time.Second)
	if leader == target {
		t.Logf("%s already leads", target)
		return
	}
	var behind string
	for _, id := range c.Running() {
		if id != leader && id != target {
			behind = id
		}
	}
	c.Pause(behind)
	bug0834Retry(t, "committing an entry while "+behind+" is cut off", func(ctx context.Context) error {
		return c.Node(leader).SetSetting(ctx, "probe_failures", 999)
	})
	c.Await(target+" applied the entry "+behind+" missed", 30*time.Second, func() bool {
		return c.Node(target).State().StateSeq == c.Node(leader).State().StateSeq
	})
	c.Kill(leader)
	c.Heal()
	if got := c.AwaitLeader(60 * time.Second); got != target {
		t.Fatalf("SCENARIO NOT REACHED: %s leads after the election, want %s", got, target)
	}
	t.Logf("the leadership moved from %s to %s (%s was cut off for one entry)", leader, target, behind)
	c.Restart(leader)
	c.AwaitConverged(60 * time.Second)
	c.AwaitLeases(30 * time.Second)
	if !slices.Contains(c.Running(), leader) {
		t.Fatalf("%s did not come back after the leadership move", leader)
	}
}
