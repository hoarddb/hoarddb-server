package harness_test

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/harness"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
)

func TestAJoinerBelowTheClusterVersionIsRefusedWithTheExactTextAndNothingIsCommitted(t *testing.T) {
	// The levels are stubbed one above the build's, so the test holds at the first release, where
	// StateLevel is 1 and no level lies below it: the cluster runs StateLevel+1 and the joiner
	// declares StateLevel.
	level := cluster.StateLevel + 1
	below := cluster.StateLevel
	c := joinCluster(t, 1, 1, func(o *harness.Options) {
		o.StateRanges = map[string]cluster.StateRange{
			"n1": {Min: level, Max: level, Writes: level},
			"n2": {Min: below, Max: below, Writes: below},
		}
	})
	joiner := c.OpenJoiner()
	before := c.Node("n1").State()
	_, err := joinAt(t, c, "n1", joiner, false)
	var refusal *cluster.Error
	if !errors.As(err, &refusal) {
		t.Fatalf("a joiner below the cluster version: %v", err)
	}
	want := fmt.Sprintf("cannot join %s@%s: node %s runs build devel, which supports cluster versions %d to %d, and this cluster runs version %d. "+
		"This build records no release for version %d: run hoarddb-server -v on a cluster member and start %s on that build or later, then run 'join %s@%s' again.",
		joiner, c.Addr(joiner), joiner, below, below, level, level, joiner, joiner, c.Addr(joiner))
	if refusal.Message != want {
		t.Fatalf("the text is\n%s\nwant\n%s", refusal.Message, want)
	}
	after := c.Node("n1").State()
	if _, ok := memberOf(after, joiner); ok || after.StateSeq != before.StateSeq || len(after.Members) != len(before.Members) {
		t.Fatalf("a refused join changed the cluster: seq %d to %d, members %d to %d", before.StateSeq, after.StateSeq, len(before.Members), len(after.Members))
	}
}

func TestAJoinerAboveTheClusterVersionIsRefusedInPhaseTwo(t *testing.T) {
	// The cluster runs this build's level (n1 declares the build range); the joiner declares the one above.
	level := cluster.StateLevel
	above := level + 1
	c := joinCluster(t, 1, 1, func(o *harness.Options) {
		o.StateRanges = map[string]cluster.StateRange{"n2": {Min: above, Max: above, Writes: above}}
	})
	joiner := c.OpenJoiner()
	_, err := joinAt(t, c, "n1", joiner, false)
	// The RU-2 text (note D7): a joiner whose oldest version is above the cluster's is more than one
	// release newer, and is told both ways out, one release at a time. The full text is pinned in
	// wire's TestAJoinerMoreThanOneReleaseNewerIsToldBothWaysOut.
	if err == nil {
		t.Fatal("a newer joiner was joined")
	}
	for _, want := range []string{
		fmt.Sprintf("cannot join %s@%s: node %s runs build devel, which supports cluster versions %d to %d and is more than one release newer than this cluster, and this cluster runs version %d", joiner, c.Addr(joiner), joiner, above, above, level),
		fmt.Sprintf("A cluster moves one release at a time: upgrade every member to the next release and finalize the cluster ('status upgrade', 'finalize to <n>'), one release at a time, until it runs version %d", above),
		fmt.Sprintf("or start %s on a build whose state_range includes %d (hoarddb-server -v prints state_range on each), then run 'join %s@%s' again.", joiner, level, joiner, c.Addr(joiner)),
	} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("a newer joiner before the cluster version gate exists:\n%v\nlacks\n%s", err, want)
		}
	}
}

func TestALevelZeroJoinerIsRefusedByName(t *testing.T) {
	c := joinCluster(t, 1, 1, func(o *harness.Options) {
		o.StateRanges = map[string]cluster.StateRange{"n2": {}}
	})
	joiner := c.OpenJoiner()
	_, err := joinAt(t, c, "n1", joiner, false)
	want := fmt.Sprintf("which sends no state version, and this cluster runs version %d", cluster.StateLevel)
	if err == nil || !strings.Contains(err.Error(), want) {
		t.Fatalf("a joiner that declares no range: %v", err)
	}
	if _, ok := memberOf(c.Node("n1").State(), joiner); ok {
		t.Fatal("the refused join registered the node")
	}
}

func TestAJoinOnAKnownJoiningRowAlsoRunsTheRangeCheck(t *testing.T) {
	c := joinCluster(t, 1, 1, nil)
	joiner := c.OpenJoiner()
	if err := c.Node("n1").JoinRegisterOnly(askCtx(t), joiner, c.Addr(joiner)); err != nil {
		t.Fatal(err)
	}
	row, ok := memberOf(c.Node("n1").State(), joiner)
	if !ok || row.State != cluster.MemberJoining {
		t.Fatalf("the registration left %+v", row)
	}
	c.Kill(joiner)
	c.SetStateRange(joiner, cluster.StateRange{Min: 0, Max: 0, Writes: 0})
	// A range of zero reads the build's own format only, and a fresh directory is marked with the
	// format of the build's lowest level; the joiner is made to hold the build's own, as a joiner
	// that had run at the cluster's version would.
	own, _ := wire.RingFormatOfLevel(cluster.StateLevel)
	if err := os.WriteFile(filepath.Join(c.DataDir(joiner), "FORMAT"), fmt.Appendf(nil, "hoarddb ring format %d\n", own), 0o600); err != nil {
		t.Fatal(err)
	}
	c.RestartUnsynced(joiner)
	_, err := joinAt(t, c, "n1", joiner, false)
	if err == nil || !strings.Contains(err.Error(), "which sends no state version") {
		t.Fatalf("a joining row whose node is now below the cluster version: %v", err)
	}
	if got, _ := memberOf(c.Node("n1").State(), joiner); got.State != cluster.MemberJoining {
		t.Fatalf("the refused retry finished the join: %+v", got)
	}
}

// TestARetriedJoinOnAKnownJoiningRowAfterASameBuildRestartFinishes: a registered joiner that
// restarted holds Raft state and has not yet applied the bootstrap entry, so it names no cluster;
// the retry must finish the join, not tell the operator it bootstrapped a cluster of its own.
// Scratch proof: put the HoldsRaftState case back on the joining-row path and this fails with
// "it has bootstrapped a cluster of its own".
func TestARetriedJoinOnAKnownJoiningRowAfterASameBuildRestartFinishes(t *testing.T) {
	c := joinCluster(t, 1, 1, nil)
	joiner := c.OpenJoiner()
	if err := c.Node("n1").JoinRegisterOnly(askCtx(t), joiner, c.Addr(joiner)); err != nil {
		t.Fatal(err)
	}
	c.Kill(joiner)
	c.RestartUnsynced(joiner)
	if _, err := joinAt(t, c, "n1", joiner, false); err != nil {
		t.Fatalf("the retried join: %v", err)
	}
	row, _ := memberOf(c.Node("n1").State(), joiner)
	if row.State != cluster.MemberActive {
		t.Fatalf("after the retry the row is %+v, want active", row)
	}
}

// TestAJoinerThatRunsOnlyAVersionBelowTheClusterIsRefusedAtTheIdentityAsk (was
// TestAJoinCarriesTheJoinersRangeIntoTheRegistration; cluster-version spec 4.2, finding M3): a leader
// that runs versions 1 to 2 bootstraps its cluster at 2, and a joiner that runs version 1 only no
// longer passes the identity ask, because the join rule is "the joiner's range contains the cluster
// version" (cluster.JoinAdmits, RU-2 note D5): 1 to 1 does not contain 2. It is refused there with the
// join text, before REGISTER_MEMBER, so no member row exists. The registration carrying the joiner's
// own range (text F8) is pinned by cluster's A8 test, TestAJoinCheckedBeforeAFinalizeAndCommittedAfterIsRefused. Against: a join rule that admits it.
func TestAJoinerThatRunsOnlyAVersionBelowTheClusterIsRefusedAtTheIdentityAsk(t *testing.T) {
	c := joinCluster(t, 1, 1, func(o *harness.Options) {
		o.StateRanges = map[string]cluster.StateRange{"n1": {Min: 1, Max: 2, Writes: 1}, "n2": {Min: 1, Max: 1, Writes: 1}}
	})
	if got := c.Node("n1").State().ClusterVersion; got != 2 {
		t.Fatalf("the leader bootstrapped at version %d, want 2 (its Max)", got)
	}
	joiner := c.OpenJoiner()
	_, err := joinAt(t, c, "n1", joiner, false)
	want := "which supports cluster versions 1 to 1, and this cluster runs version 2"
	if err == nil || !strings.Contains(err.Error(), want) {
		t.Fatalf("a joiner that runs version 1 only, at a cluster at 2: %v (want it to say %q)", err, want)
	}
	if _, ok := memberOf(c.Node("n1").State(), joiner); ok {
		t.Fatal("the refused join registered the node")
	}
}
