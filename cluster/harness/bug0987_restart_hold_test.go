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

// bug0987Buckets is how many buckets each test creates per database. Each create draws a fresh
// bucket id, so its reverse-index write lands on a pair no earlier touch opened; before the fix
// that pair's restart hold had just opened and the create was refused, every attempt.
const bug0987Buckets = 8

// bug0987CreateBuckets creates bug0987Buckets buckets in db through node, retrying the transient
// refusals of a loaded host (proofRetryTransient), and returns every restart-hold refusal seen
// and the first error that is neither.
func bug0987CreateBuckets(t *testing.T, c *harness.Cluster, node, db, prefix string) (held []error, err error) {
	t.Helper()
	for i := range bug0987Buckets {
		name := fmt.Sprintf("%s%02d", prefix, i)
		if err := proofRetryTransient(c, func() error {
			_, err := c.Node(node).CreateBucket(proofCtx(t), db, name, wire.Field{Name: "N", Type: "int"})
			if bug0987IsRestartHold(err) {
				held = append(held, err)
				return nil // counted; the next bucket is the next touch
			}
			return err
		}); err != nil {
			return held, fmt.Errorf("creating bucket %s in %s: %w", name, db, err)
		}
	}
	return held, nil
}

// bug0987IsRestartHold reports whether err is the UNAVAILABLE refusal of a held pair. A write that
// meets a restart hold the moment it opens reads "held while a handoff or a replay finishes"
// (the pair's flags are set before the Handoff names a cause), later ones "this node restarted";
// on a ring with no handoff under way both are the restart hold.
func bug0987IsRestartHold(err error) bool {
	var refusal *cluster.Error
	return errors.As(err, &refusal) && refusal.Code == cluster.CodeUnavailable && strings.Contains(err.Error(), "its pair is held")
}

// bug0987HoldDetail is the restarted node's hold counts for the database, for a failure message.
func bug0987HoldDetail(c *harness.Cluster, node, db string) string {
	for _, row := range c.Node(node).State().Databases {
		if row.Name == db {
			return fmt.Sprintf("held on %s: %+v", node, c.Node(node).HandoffHoldCounts(uint64(row.ID)))
		}
	}
	return "database not in the node's state"
}

// TestLoneMemberCreatesBucketAfterRestart is BUG-0987's acceptance test: a ring of one member,
// restarted in place, creates buckets at the first try, in a database created after the restart
// and in one that existed before it. A lone member has no other copy to prove stopped. Before the
// fix each create was refused with "this node restarted and is proving that its copies have
// stopped ... Retry in a few seconds", and a retry drew a new id and met a new hold.
func TestLoneMemberCreatesBucketAfterRestart(t *testing.T) {
	c := harness.NewCluster(t, 1, harness.Options{})
	node := c.IDs()[0]
	c.AwaitLeader(10 * time.Second)
	if _, err := c.Node(node).CreateDatabaseRF(proofCtx(t), "a", 1); err != nil {
		t.Fatalf("creating database a: %v", err)
	}
	if _, err := c.Node(node).CreateBucket(proofCtx(t), "a", "T", wire.Field{Name: "N", Type: "int"}); err != nil {
		t.Fatalf("creating bucket T in a before the restart: %v", err)
	}
	c.Kill(node)
	c.Restart(node)
	if _, err := c.Node(node).CreateDatabaseRF(proofCtx(t), "b", 1); err != nil {
		t.Fatalf("creating database b after the restart: %v", err)
	}
	for _, db := range []string{"b", "a"} {
		held, err := bug0987CreateBuckets(t, c, node, db, "U")
		if err != nil || len(held) > 0 {
			t.Fatalf("database %s on a restarted lone member: error %v, %d of %d creates refused by the restart hold (first: %v; %s)",
				db, err, len(held), bug0987Buckets, firstErr(held), bug0987HoldDetail(c, node, db))
		}
	}
}

// TestCreateBucketAfterAFollowerRestartNeedsNoRetry: on three nodes, a database created through a
// restarted follower after its restart has no pair a former process could have ordered, so no
// create bucket in it is held by the restart hold. Before the fix each create whose fresh pair the
// follower owned (about a third) was refused (BUG-0987, BUG-0763 part 2).
func TestCreateBucketAfterAFollowerRestartNeedsNoRetry(t *testing.T) {
	c := harness.NewCluster(t, 3, harness.Options{NoDetection: true})
	leaderID := c.AwaitLeader(10 * time.Second)
	leader := c.Node(leaderID)
	if err := proofRetryTransient(c, func() error { _, err := leader.CreateDatabaseRF(proofCtx(t), "a0", 3); return err }); err != nil {
		t.Fatalf("creating database a0: %v", err)
	}
	c.AwaitConverged(10 * time.Second)
	if err := proofRetryTransient(c, func() error {
		_, err := leader.CreateBucket(proofCtx(t), "a0", "Item", wire.Field{Name: "N", Type: "int"})
		return err
	}); err != nil {
		t.Fatalf("creating bucket Item in a0: %v", err)
	}
	var follower string
	for _, id := range c.IDs() {
		if id != leaderID {
			follower = id
			break
		}
	}
	c.Kill(follower)
	c.Restart(follower)
	if err := proofRetryTransient(c, func() error {
		_, err := c.Node(follower).CreateDatabaseRF(proofCtx(t), "a1", 3)
		return err
	}); err != nil {
		t.Fatalf("creating database a1 through the restarted %s: %v", follower, err)
	}
	held, err := bug0987CreateBuckets(t, c, follower, "a1", "Item")
	if err != nil || len(held) > 0 {
		t.Fatalf("database a1, created after %s restarted, through it: error %v, %d of %d creates refused by the restart hold (first: %v; %s)",
			follower, err, len(held), bug0987Buckets, firstErr(held), bug0987HoldDetail(c, follower, "a1"))
	}
}

func firstErr(errs []error) error {
	if len(errs) == 0 {
		return nil
	}
	return errs[0]
}
