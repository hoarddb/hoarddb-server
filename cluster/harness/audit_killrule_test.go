package harness_test

import (
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster/harness"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
)

// TestAShortAckOfAnOwnerKilledAndBackBeforeFailoverIsNotExcused: n1 acknowledges
// applied_degraded with 1 of 2 copies, is killed and is running again inside failover_ms, so it
// is never committed down and its pairs never open without it (a pair opens without a member only once it is committed down):
// the record is in its log and must be served. If it is not, the audit must say so. The
// schedule's loss set used to excuse any short ack whose owner was killed afterwards, which
// hid exactly that loss. [BREAK: lossSet excuses on a kill record]
func TestAShortAckOfAnOwnerKilledAndBackBeforeFailoverIsNotExcused(t *testing.T) {
	c, audit := auditSetup(t)
	ctx := proofCtx(t)
	if _, err := audit.Write(ctx, c, "n1", "step 1 of 3"); err != nil {
		t.Fatal(err)
	}
	ackedAt := time.Now()
	// Stands in for the write a restarted owner dropped: acknowledged, never stored.
	audit.FeedAck(harness.Ack{
		ID: "audit-short", Seq: 77, Outcome: machine.OutcomeAppliedDegraded, Copies: 1, RF: 2,
		Via: "n2", ServedBy: "n1", At: ackedAt,
	}, "step 2 of 3 (after kill n1)")
	killed := map[string]time.Time{"n1": ackedAt.Add(50 * time.Millisecond)}
	lost := harness.ScheduleLossSet(harness.P1, killed, nil, audit.Acks())
	if reason, excused := lost["audit-short"]; excused {
		t.Errorf("a short ack whose owner was killed and never committed down is in the declared loss set: %s", reason)
	}
	verdict := audit.Verify(ctx, c, 2*time.Second, lost)
	if verdict.OK {
		t.Fatalf("an acknowledged write that its owner, killed and back before failover_ms, does not serve passed the audit: %s", verdict.Detail)
	}
	if !strings.Contains(verdict.Detail, "audit-short") {
		t.Errorf("the audit failed without naming audit-short: %s", verdict.Detail)
	}
}
