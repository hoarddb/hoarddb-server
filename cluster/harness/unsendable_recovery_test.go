package harness_test

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/cluster/harness"
)

// TestACopyStalledOnAnUnsendableRecordIsRecoveredByReplaceNode (S6, BUG-0946): the recovery the limits page
// gives for a copy stalled on a record that can never be sent. An oversize
// record sits in the owner's log, so its copy stays behind; the copy's ring directory is removed
// and replace-node brings it back, and it holds every acknowledged write. No per-bucket cost added.
func TestACopyStalledOnAnUnsendableRecordIsRecoveredByReplaceNode(t *testing.T) {
	const (
		database = "unsend"
		stuckID  = "stuck"
	)
	c := harness.NewCluster(t, 3, harness.Options{FastDetection: true, JoinerActivation: true, WCTimeout: 5 * time.Second, CaptureLog: true})
	ids := replaceSeed(t, c, database, 2, 12)

	owner, copies, err := c.Node(c.Running()[0]).Owner(proofCtx(t), database, replaceBucket, stuckID)
	if err != nil {
		t.Fatal(err)
	}
	victim := copies[len(copies)-1]
	if victim == owner {
		t.Fatalf("owner %s and copies %v: the test needs a copy that is not the owner", owner, copies)
	}

	c.OversizeNextRecord(owner)
	got, err := c.Node(owner).Insert(proofCtx(t), database, replaceBucket, bson.D{{Key: "_id_", Value: stuckID}, {Key: "name", Value: "Ada stuck"}})
	if err != nil {
		t.Fatalf("the insert of %s was not acknowledged: %+v, %v", stuckID, got, err)
	}
	acknowledged := append(slices.Clone(ids), stuckID)

	c.Await("the report that a record can never be sent to "+victim, 30*time.Second, func() bool {
		return slices.ContainsFunc(c.BackgroundErrors(), func(message string) bool {
			return strings.Contains(message, "can never be sent to "+victim)
		})
	})
	if _, found, err := c.Node(victim).LocalDocument(proofCtx(t), database, replaceBucket, stuckID); err != nil || found {
		t.Fatalf("%s holds %s although its record can never be sent: found %v err %v; the test did not stall the copy", victim, stuckID, found, err)
	}

	// The note's recovery: remove the stalled copy's ring directory, start it empty, replace-node.
	wipeAndAwaitDown(t, c, victim)
	entry := otherRunning(t, c, victim, c.AwaitLeader(10*time.Second))
	outcome, err := replaceOnceReported(t, c, entry, victim)
	if err != nil {
		t.Fatalf("replace-node %s at %s: %v", victim, c.Addr(victim), err)
	}
	if !strings.HasPrefix(outcome.Result, "Replacing "+victim+"@"+c.Addr(victim)) {
		t.Fatalf("the outcome line is %q", outcome.Result)
	}
	c.AwaitActiveWhileSeedingMoves(victim, replaceSeedStall, replaceSeedCeiling)
	c.Await(victim+" to vote again", 30*time.Second, func() bool {
		return slices.Contains(c.Node(c.AwaitLeader(10*time.Second)).State().Voters, victim)
	})

	held := requireCopiesHeld(t, c, database, victim, acknowledged)
	if held == 0 {
		t.Fatalf("no acknowledged document has a copy on %s; the test proves nothing", victim)
	}
	if _, found, err := c.Node(victim).LocalDocument(proofCtx(t), database, replaceBucket, stuckID); err != nil || !found {
		t.Fatalf("the replaced %s does not hold %s, the record that could not be sent: found %v err %v", victim, stuckID, found, err)
	}
}
