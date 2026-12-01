package harness_test

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster/harness"
)

// TestAJoinerThatHoldsThisClustersStateIsRefusedBeforeItIsAdded: [fourth security pass, S3: a new
// node that a removed member reached first holds Raft state of this cluster (a log only the removed
// member replicated, at whatever term and state_seq it chose) and names this cluster. Once the
// genuine leader's ledger push is taken, the join's identity ask let it through and AddJoiner put it
// into the library's configuration, where its term unseated the genuine leader again and again, or
// it ran on the removed member's unsigned state while the join reported success. The join must
// refuse any node with no row that holds Raft state, whatever cluster it names, before anything is
// added, and say to move its data directory aside]. The node's state here is a member's Raft
// directory copied in before it starts, which stands in for the log a removed member replicates
// to it: the refusal is decided on the identity reply, before the log is ever compared, so the
// refusal text (the identity ask's) proves AddJoiner never ran. Red while
// verifyIdentityAs passes an unregistered node that holds state and names this cluster.
func TestAJoinerThatHoldsThisClustersStateIsRefusedBeforeItIsAdded(t *testing.T) {
	c := harness.NewCluster(t, 3, harness.Options{Late: 1, Voters: 3, NoDetection: true})
	c.AwaitConverged(30 * time.Second)
	donor := followerOf(t, c)
	// A node outside the configuration never learns a commit index, so it applies only what a
	// snapshot holds: the donor's snapshot is the state the joiner opens on.
	if err := c.Node(donor).TakeRaftSnapshot(); err != nil {
		t.Fatal(err)
	}
	joiner := c.OpenJoiner()
	c.Kill(joiner)
	c.Kill(donor)
	joinerRaft := filepath.Join(c.DataDir(joiner), "raft")
	if err := os.RemoveAll(joinerRaft); err != nil {
		t.Fatalf("clearing %s's Raft directory: %v", joiner, err)
	}
	if err := os.CopyFS(joinerRaft, os.DirFS(filepath.Join(c.DataDir(donor), "raft"))); err != nil {
		t.Fatalf("copying %s's Raft state to %s: %v", donor, joiner, err)
	}
	c.Restart(donor)
	c.RestartUnsynced(joiner)
	leader := c.AwaitLeader(10 * time.Second)
	if got := c.Node(joiner).State().ClusterID; got != c.Node(leader).State().ClusterID {
		t.Fatalf("SCENARIO NOT REACHED: %s names cluster %x, want this cluster's %x", joiner, got, c.Node(leader).State().ClusterID)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	_, err := c.Membership(leader).Join(ctx, joiner, c.Addr(joiner), c.KeyID(joiner), false)
	if err == nil {
		t.Fatalf("a join of %s, which holds this cluster's Raft state and has no row, was not refused", joiner)
	}
	for _, want := range []string{"holds Raft state of this cluster", "left from a join that did not finish", "Nothing was changed", "move its data directory", "'join " + joiner + "@" + c.Addr(joiner) + " --key-id <key id>'"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("the refusal does not say %q: %v", want, err)
		}
	}
	if _, member := memberOf(c.Node(leader).State(), joiner); member {
		t.Fatalf("the refused join committed a row for %s", joiner)
	}
}
