package harness_test

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"
	"github.com/hoarddb/hoarddb-bson/bson/primitive"

	"github.com/hoarddb/hoarddb-server/cluster/harness"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
)

// TestAStalledCopyStopsTheWalkAndTheTickGoesOn (BUG-0829): a copy whose connections stay open and that
// answers nothing costs an attempt the walk's bounds, removes nothing and is named; while the attempt
// waits on it, the retention tick goes on with its other rounds, here the expiry round that removes a
// document past its expiry. The tick runs on the goroutine that also reclaims, so a tick that waited for
// the attempt would hold all of that up behind a member that does not answer. [BREAK: logCutter.tick
// waits for the running attempt instead of returning]
func TestAStalledCopyStopsTheWalkAndTheTickGoesOn(t *testing.T) {
	const timedBucket = "timed"
	c := proofSetup(t, harness.Options{RetentionCheck: 100 * time.Millisecond})
	cutCreateSolo(t, c)
	node := c.AwaitLeader(10 * time.Second) // the leader, so the stalled member holds up no lease of the node
	stalled := otherRunning(t, c, node)
	leader := c.Node(node)
	if err := proofRetryTransient(c, func() error {
		_, err := leader.CreateBucketExpiring(proofCtx(t), cutSoloDB, timedBucket, wire.ExpireSpec{BucketField: "until"},
			wire.Field{Name: "name", Type: "string"}, wire.Field{Name: "until", Type: "datetime"})
		return err
	}); err != nil {
		t.Fatalf("creating the expiring bucket: %v", err)
	}
	c.AwaitLeases(30 * time.Second)

	c.SmallLogSegments(node, 1024)
	for _, id := range proofIDsOwnedBy(t, c, node, stalled, "copied", 20) {
		proofInsert(t, c, node, id, "Ada")
	}
	cutOwnedSolo(t, c, node, "fill", 80)
	timed := ""
	for i := 0; timed == "" && i < 20_000; i++ {
		id := fmt.Sprintf("timed-%d", i)
		if owner, _, err := leader.Owner(proofCtx(t), cutSoloDB, timedBucket, id); err == nil && owner == node {
			timed = id
		}
	}
	if timed == "" {
		t.Fatal("SCENARIO NOT REACHED: no id of the expiring bucket is owned by " + node)
	}
	before := cutLogFiles(t, c, node)

	const message, attempt = 3 * time.Second, 5 * time.Second
	leader.SetLogCutWalkBoundsForTest(message, attempt)
	c.Stall(stalled, true)
	defer c.Stall(stalled, false)
	expiresIn := time.Second
	if _, err := leader.Insert(proofCtx(t), cutSoloDB, timedBucket, bson.D{{Key: "_id_", Value: timed}, {Key: "name", Value: "Ada"},
		{Key: "until", Value: primitive.NewDateTimeFromTime(time.Now().Add(expiresIn))}}); err != nil {
		t.Fatalf("inserting the expiring document %s: %v", timed, err)
	}
	removed := leader.ExpiryCounts().RemovedDocuments

	started := time.Now()
	running := cutStart(c, node)
	reapedWhileWaiting := false
	c.Await("the expiry round to remove "+timed+" while the attempt waits", 2*attempt, func() bool {
		if leader.ExpiryCounts().RemovedDocuments <= removed {
			return false
		}
		select {
		case <-running.done:
		default:
			reapedWhileWaiting = true
		}
		return true
	})
	outcome := running.result(t)
	took := time.Since(started)
	if !reapedWhileWaiting {
		t.Fatalf("the expiry round removed %s only after the attempt returned (it took %s): the retention tick waited for the attempt", timed, took.Round(time.Millisecond))
	}
	cutRequireNoneGone(t, c, node, before, outcome, "with "+stalled+" stalled", "log cut: not run. Node "+stalled+" did not answer")
	if took > attempt+message {
		t.Fatalf("the attempt took %s, want at most the walk's bound %s plus one question's %s", took.Round(time.Millisecond), attempt, message)
	}
}

// cutRequireNoneGone is cutRequireRefused for a node that keeps writing while its attempt waits: the expiry
// round's own writes rotate a 1 KiB log, so a segment can be added, and only one taken away is a removal.
func cutRequireNoneGone(t *testing.T, c *harness.Cluster, node string, before []string, outcome wire.LogCutOutcome, what string, parts ...string) {
	t.Helper()
	if outcome.Removed != 0 {
		t.Fatalf("removed %d segments %s (refusal %q)", outcome.Removed, what, outcome.Refusal)
	}
	after := cutLogFiles(t, c, node)
	for _, file := range before {
		if !slices.Contains(after, file) {
			t.Fatalf("the log's file %s is gone %s:\nbefore %v\nafter  %v", file, what, before, after)
		}
	}
	for _, part := range parts {
		if !strings.Contains(outcome.Refusal, part) {
			t.Fatalf("the refusal %s is %q (nothing below: %v), want it to contain %q", what, outcome.Refusal, outcome.NothingBelow, part)
		}
	}
}
