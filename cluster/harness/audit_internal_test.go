package harness

import (
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster/machine"
)

// TestAnAppliedAckWithTooFewCopiesIsNeverExcusedByALaterDownCommit: BUG-0918's signature is an insert
// answered applied with 0 of 2 copies; the loss set may excuse a short ack only when the owner
// itself called it applied_degraded. [BREAK: lossSet excuses on copies alone]
func TestAnAppliedAckWithTooFewCopiesIsNeverExcusedByALaterDownCommit(t *testing.T) {
	at := time.Now()
	r := &runner{s: Schedule{Profile: P1}, watch: &MemberWatch{downs: []MemberDown{{Node: "n1", Epoch: 4, At: at.Add(time.Second)}}}}
	applied := Ack{ID: "audit-1", Outcome: machine.OutcomeApplied, Copies: 0, RF: 2, Via: "n1", ServedBy: "n1", At: at}
	degraded := Ack{ID: "audit-2", Outcome: machine.OutcomeAppliedDegraded, Copies: 1, RF: 3, Via: "n1", ServedBy: "n1", At: at}
	lost := r.lossSet([]Ack{applied, degraded})
	if reason, excused := lost["audit-1"]; excused {
		t.Errorf("an applied ack with 0 of 2 copies was excused: %s", reason)
	}
	if _, excused := lost["audit-2"]; !excused {
		t.Errorf("an applied_degraded ack with 1 of 3 copies, owner committed down afterwards, was not excused")
	}
}
