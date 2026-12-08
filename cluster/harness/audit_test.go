package harness_test

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/harness"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
)

func auditSetup(t *testing.T) (*harness.Cluster, *harness.Audit) {
	t.Helper()
	c := ledgerSetup(t, 2, harness.Options{})
	l := harness.NewLedger(t, harness.LedgerOptions{DB: proofDB, Bucket: ledgerBucket, ProbeID: "c1-0"})
	return c, harness.NewAudit(l, harness.AuditOptions{DB: proofDB, Bucket: ledgerBucket, Seed: 41})
}

// TestTheAuditReadsBackEveryWriteItWasToldSucceeded: writes sent through the ring server entry of
// each member are acknowledged, and after they settle every one reads back through every member.
func TestTheAuditReadsBackEveryWriteItWasToldSucceeded(t *testing.T) {
	c, audit := auditSetup(t)
	ctx := proofCtx(t)
	for i := range 9 {
		via := c.IDs()[i%3]
		if _, err := audit.Write(ctx, c, via, "step 1 of 3"); err != nil {
			t.Fatalf("an audit write through the ring entry of %s: %v", via, err)
		}
	}
	if got := len(audit.Acks()); got != 9 {
		t.Fatalf("%d acknowledgements recorded, want 9", got)
	}
	verdict := audit.Verify(ctx, c, 10*time.Second, nil)
	if !verdict.OK {
		t.Fatalf("every acknowledged write exists, and the audit says: %s", verdict.Detail)
	}
}

// TestTheAuditCatchesAnAcknowledgedWriteThatWasDropped: an acknowledgement for a key that was
// never stored (what BUG-0918's ring insert did to a held pair) fails the audit, and the failure
// names the key, the seed and the step. [BREAK: Audit.Verify judges nothing]
func TestTheAuditCatchesAnAcknowledgedWriteThatWasDropped(t *testing.T) {
	c, audit := auditSetup(t)
	ctx := proofCtx(t)
	if _, err := audit.Write(ctx, c, "n1", "step 1 of 3"); err != nil {
		t.Fatal(err)
	}
	audit.FeedAck(harness.Ack{
		ID: "audit-dropped", Seq: 99, Outcome: machine.OutcomeApplied, Copies: 0, RF: 2,
		Via: "n2", ServedBy: "n2", Pos: cluster.Position{}, At: time.Now(),
	}, "step 2 of 3 (after kill n3)")
	verdict := audit.Verify(ctx, c, 3*time.Second, nil)
	if verdict.OK {
		t.Fatalf("an acknowledged write that was never stored passed the audit")
	}
	for _, want := range []string{"audit-dropped", "seed 41", "step 2 of 3 (after kill n3)"} {
		if !strings.Contains(verdict.Detail, want) {
			t.Errorf("the failure %q does not name %q", verdict.Detail, want)
		}
	}
}

// TestTheAuditCatchesAnAcknowledgedWriteThatReadsBackWrong: a key that exists with another
// value than the one acknowledged is as lost as a missing one. [BREAK: Audit.Verify judges nothing]
func TestTheAuditCatchesAnAcknowledgedWriteThatReadsBackWrong(t *testing.T) {
	c, audit := auditSetup(t)
	ctx := proofCtx(t)
	key, err := audit.Write(ctx, c, "n1", "step 4 of 9")
	if err != nil {
		t.Fatal(err)
	}
	leader := c.Node(c.AwaitLeader(10 * time.Second))
	if _, err := leader.Upsert(ctx, proofDB, ledgerBucket, bson.D{{Key: "_id_", Value: key}, {Key: "name", Value: "audit"}, {Key: "seq", Value: int64(123456)}}); err != nil {
		t.Fatalf("overwriting %s through the node API: %v", key, err)
	}
	verdict := audit.Verify(ctx, c, 3*time.Second, nil)
	if verdict.OK {
		t.Fatalf("%s reads back another value than the one acknowledged and passed the audit", key)
	}
	for _, want := range []string{key, "seed 41", "step 4 of 9"} {
		if !strings.Contains(verdict.Detail, want) {
			t.Errorf("the failure %q does not name %q", verdict.Detail, want)
		}
	}
}

// TestTheAuditExcusesWhatTheLossSetDeclares: an id in the declared loss set is listed as excused
// with its reason and does not fail the audit; nothing is excused silently.
func TestTheAuditExcusesWhatTheLossSetDeclares(t *testing.T) {
	c, audit := auditSetup(t)
	ctx := proofCtx(t)
	audit.FeedAck(harness.Ack{ID: "audit-cut", Seq: 7, Outcome: machine.OutcomeApplied, RF: 2, Via: "n3", ServedBy: "n3", At: time.Now()}, "step 3 of 5")
	verdict := audit.Verify(ctx, c, 2*time.Second, map[string]string{"audit-cut": "acked via n3 while it was cut off"})
	if !verdict.OK {
		t.Fatalf("a declared loss failed the audit: %s", verdict.Detail)
	}
	if len(verdict.Excused) != 1 || !strings.Contains(verdict.Excused[0], "audit-cut") || !strings.Contains(verdict.Excused[0], "cut off") {
		t.Fatalf("the excused list is %q, want one line naming audit-cut and its reason", verdict.Excused)
	}
}

// TestTheAuditReadsEveryRunningMember: the read-back goes through every running member, not
// the first. [BREAK: Verify reads c.Running()[:1]]
func TestTheAuditReadsEveryRunningMember(t *testing.T) {
	c, audit := auditSetup(t)
	ctx := proofCtx(t)
	if _, err := audit.Write(ctx, c, "n1", "step 1 of 1"); err != nil {
		t.Fatal(err)
	}
	if verdict := audit.Verify(ctx, c, 10*time.Second, nil); !verdict.OK {
		t.Fatalf("%s", verdict.Detail)
	}
	if got, want := audit.ReadMembers(), c.Running(); !slices.Equal(got, want) {
		t.Fatalf("the audit read through %v, want every running member %v", got, want)
	}
}

// TestAnAuditWithNoAcknowledgedWriteFails: a schedule whose every write was refused certifies
// nothing, so the verdict is red and says how many were refused.
func TestAnAuditWithNoAcknowledgedWriteFails(t *testing.T) {
	c, audit := auditSetup(t)
	verdict := audit.Verify(proofCtx(t), c, time.Second, nil)
	if verdict.OK || !strings.Contains(verdict.Detail, "no write was acknowledged") {
		t.Fatalf("an audit with no acknowledged write answered OK=%v %q", verdict.OK, verdict.Detail)
	}
}
