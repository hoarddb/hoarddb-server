package harness_test

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/cluster/harness"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
)

// cutKillAtFirstRemoval arms the cut on node, waits until its attempt has removed one segment, and kills
// the node while the attempt is held there; then restarts it. The attempt is let go once the kill has
// begun: the node is stopping, so the attempt ends at its next check, after at most the removal it is in.
// A harness kill closes the node abruptly and keeps what the store synced. It returns false, killing
// nothing, when the cut's status says unreachable: a layout the scenario cannot be built in.
func cutKillAtFirstRemoval(t *testing.T, c *harness.Cluster, node string, unreachable func(status string) bool) bool {
	t.Helper()
	reached, release := make(chan struct{}), make(chan struct{})
	var once, freed sync.Once
	free := func() { freed.Do(func() { close(release) }) }
	restore := wire.SetLogCutHookForTest(func(id, stage string) {
		if id != node || stage != "removed" {
			return
		}
		parked := false
		once.Do(func() { parked = true; close(reached) })
		if parked {
			<-release
		}
	})
	defer restore()
	defer free()
	sentinel := filepath.Join(c.DataDir(node), "CUT_LOG_ONCE")
	if err := os.WriteFile(sentinel, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	deadline := time.After(3 * time.Minute)
	poll := time.NewTicker(200 * time.Millisecond)
	defer poll.Stop()
	for waiting := true; waiting; {
		select {
		case <-reached:
			waiting = false
		case <-poll.C:
			if status := cutStatusLine(t, c, node); unreachable(status) {
				t.Logf("the armed cut on %s cannot reach a removal in this layout: %s", node, strings.TrimSpace(status))
				return false
			}
		case <-deadline:
			t.Fatalf("SCENARIO NOT REACHED: the armed cut on %s removed no segment within 3 minutes; its status: %q", node, cutStatusLine(t, c, node))
		}
	}
	stopping := c.Node(node).StoppingForTest()
	killed := make(chan struct{})
	go func() {
		defer close(killed)
		c.Kill(node)
	}()
	<-stopping
	free()
	<-killed
	restore()
	if _, err := os.Stat(sentinel); err != nil {
		t.Fatalf("the sentinel of %s is gone after a kill inside its first cut: %v", node, err)
	}
	// The open is what the test is about, so its refusal is the failure, word for word: a log the cut left with
	// a hole, or a boot scan asked to start below the log's first sequence, refuses here.
	if err := c.TryRestart(node); err != nil {
		t.Fatalf("%s refused to open on the log its cut left after a kill inside the cut: %v", node, err)
	}
	c.AwaitConverged(time.Minute)
	c.AwaitLeader(time.Minute)
	c.AwaitLeases(time.Minute)
	return true
}

// cutAwaitCutDone waits until the armed cut on node has finished at a later retention tick: its status
// says done and the sentinel is gone. What holds the cut after a restart is a refusal, and each tick writes
// it to the status file: the wait logs every new one, so a cut that never runs names why. A member the fast
// failure detector committed down while the node restarted is activated through the leader, since its
// row refuses every cut and the harness does not ask for its activation by itself.
func cutAwaitCutDone(t *testing.T, c *harness.Cluster, node string) {
	t.Helper()
	sentinel := filepath.Join(c.DataDir(node), "CUT_LOG_ONCE")
	last := ""
	c.Await("the armed cut on "+node+" to finish after its restart", 5*time.Minute, func() bool {
		for _, id := range c.Running() {
			activateIfDown(t, c, id)
		}
		if status := cutStatusLine(t, c, node); status != last {
			last = status
			t.Logf("the armed cut on %s: %s", node, strings.TrimSpace(status))
		}
		_, err := os.Stat(sentinel)
		return errors.Is(err, fs.ErrNotExist)
	})
	if status := cutStatusLine(t, c, node); !strings.Contains(status, " done: log cut: removed ") {
		t.Fatalf("the sentinel of %s is gone and its status is %q, want a done line", node, status)
	}
}

// cutKillSeed is replaceSeed for a cluster with fast failure detection: before every try it activates a running
// member the detector committed down, as the harness does not, since a declaration whose owner is down refuses
// the bucket and every write to its slots for as long as the row says so.
func cutKillSeed(t *testing.T, c *harness.Cluster, database string, rf, count int) []string {
	t.Helper()
	keepActive := func() {
		for _, id := range c.Running() {
			activateIfDown(t, c, id)
		}
	}
	bug0834Retry(t, "creating the database", func(ctx context.Context) error {
		keepActive()
		_, err := c.Node(c.AwaitLeader(30*time.Second)).CreateDatabaseRF(ctx, database, rf)
		return err
	})
	c.AwaitConverged(30 * time.Second)
	bug0834Retry(t, "creating the bucket", func(ctx context.Context) error {
		keepActive()
		_, err := c.Node(c.AwaitLeader(30*time.Second)).CreateBucket(ctx, database, replaceBucket, wire.Field{Name: "name", Type: "string"})
		return err
	})
	c.AwaitLeases(30 * time.Second)
	ids := make([]string, 0, count)
	for i := range count {
		id := fmt.Sprintf("doc-%d", i)
		bug0834Retry(t, "inserting "+id, func(ctx context.Context) error {
			keepActive()
			owner, _, err := c.Node(c.Running()[0]).Owner(ctx, database, replaceBucket, id)
			if err != nil {
				return err
			}
			_, err = c.Node(owner).Insert(ctx, database, replaceBucket, bson.D{{Key: "_id_", Value: id}, {Key: "name", Value: "Ada " + id}})
			return err
		})
		ids = append(ids, id)
	}
	return ids
}

// cutRequireNamed fails unless every id of database reads back with the name want gives it.
//
// Like the test's other waits after a restart, it activates a running member the fast detector committed
// down: the detector can do that at any moment after the restart, and this harness holds the ask a
// returned server makes for itself. A copy left down is one the other copy's slots wait for ("waits for
// n1, which is down"), so every read of them is held for the whole wait while both nodes run and nothing
// is lost: the release run of 2026-12-23 gave up there after a minute.
func cutRequireNamed(t *testing.T, c *harness.Cluster, via, database string, want map[string]string) {
	t.Helper()
	for id, name := range want {
		c.Await(id+" of "+database+" to read back through "+via, time.Minute, func() bool {
			for _, running := range c.Running() {
				activateIfDown(t, c, running)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			owner, _, err := c.Node(via).Owner(ctx, database, replaceBucket, id)
			if err != nil {
				return false
			}
			doc, err := c.Node(owner).Get(ctx, database, replaceBucket, id)
			if err != nil {
				t.Logf("not yet: reading %s of %s through %s: %v", id, database, owner, err)
				return false
			}
			got, _ := bson.Raw(doc.Body).Lookup("name").StringValueOK()
			if got != name {
				t.Fatalf("%s of %s reads back with the name %q, its last acknowledged write was %q", id, database, got, name)
			}
			return true
		})
	}
}

// TestAKillInsideTheCutLosesNoAcknowledgedWrite (BUG-0829): an armed cut killed after its first removal
// leaves a log that is a prefix cut, oldest first, and the node opens on it: the boot scan starts at the
// log's first sequence. On the member whose handoff catch-up left a record appended and not applied, and
// on a member that keeps copies of a database at two copies, every acknowledged write reads back after
// the restart, the sentinel is still there, and the cut finishes at a later tick. [BREAK: the boot scan
// starts at the lowest pair cursor instead of the log's first sequence]
func TestAKillInsideTheCutLosesNoAcknowledgedWrite(t *testing.T) {
	const attempts, twoCopies = 8, "pair"
	for attempt := 1; attempt <= attempts; attempt++ {
		ran := false
		t.Run(fmt.Sprintf("layout%d", attempt), func(t *testing.T) {
			fault := cutInstallAdvanceFault(t)
			c := harness.NewCluster(t, 3, harness.Options{FastDetection: true, WCTimeout: 5 * time.Second, RetentionCheck: 200 * time.Millisecond})
			// A cluster that is still electing its first leader refuses the declarations below.
			c.AwaitLeader(time.Minute)
			c.AwaitLeases(time.Minute)
			cutKillSeed(t, c, "solo", 1, 40)
			c.AwaitLeader(time.Minute)
			victim, ok := bug0934Victim(t, c, "solo")
			if !ok {
				t.Skip("no follower is free of the bucket's declaration documents in this layout")
			}
			ran = true
			copyNode := otherRunning(t, c, victim)
			paired := cutKillSeed(t, c, twoCopies, 2, 60)

			h := cutHandoffWindow(t, c, fault, victim, 64)
			applied, written := h.positionOn(victim), h.positionOn(h.standIn)
			if !applied.Less(written) {
				t.Fatalf("SCENARIO NOT REACHED: %s holds the handed-over slot at %s and the stand-in %s at %s, want the second record unapplied", victim, applied, h.standIn, written)
			}
			fault.disarm()

			// The catch-ups of the activation append in no fixed order: when the fenced pair's applied record is
			// the first in the member's log, nothing lies below it and the cut rightly removes nothing. The
			// scenario is then not buildable in this layout and the next one is tried.
			fenced := fmt.Sprintf(", which is held by slot %d of database solo,", h.slot)
			if !cutKillAtFirstRemoval(t, c, victim, func(status string) bool {
				return strings.Contains(status, "log cut: nothing lies below log sequence ") && strings.Contains(status, fenced)
			}) {
				ran = false
				t.Skipf("the fenced pair's applied record is the first record of %s's log in this layout", victim)
			}
			c.Await("the restarted "+victim+" to have applied the record its log kept", time.Minute, func() bool { return h.positionOn(victim) == written })
			cutAwaitCutDone(t, c, victim)

			// Small segments from here only: a log that rotates every kilobyte while the handoff window's
			// seed bits are committed slows the seeding until the leader loses its lease.
			c.SmallLogSegments(copyNode, 1024)
			for _, id := range paired[:30] {
				bug0834Retry(t, "writing "+id, func(ctx context.Context) error {
					owner, _, err := c.Node(copyNode).Owner(ctx, twoCopies, replaceBucket, id)
					if err != nil {
						return err
					}
					_, err = c.Node(owner).Upsert(ctx, twoCopies, replaceBucket, docOf(id, "Grace"))
					return err
				})
			}
			cutKillAtFirstRemoval(t, c, copyNode, func(string) bool { return false })
			cutAwaitCutDone(t, c, copyNode)

			solo := map[string]string{h.handed: "Grace"}
			for _, id := range append(append([]string{}, h.fillers...), h.later...) {
				solo[id] = "Ada"
			}
			cutRequireNamed(t, c, victim, "solo", solo)
			pair := map[string]string{}
			for i, id := range paired {
				pair[id] = "Ada " + id
				if i < 30 {
					pair[id] = "Grace"
				}
			}
			cutRequireNamed(t, c, copyNode, twoCopies, pair)
		})
		if ran {
			return
		}
	}
	t.Fatalf("none of %d cluster layouts could stage the scenario: each had no follower free of the bucket's declaration documents, "+
		"or put the fenced pair's applied record first in the member's log; each layout's reason is in its skip line (go test -v)", attempts)
}
