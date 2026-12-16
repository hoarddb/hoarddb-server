package harness

import (
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
)

// TestAServedCallInsideARowDoesNotExcuseTheRefusalsAfterIt: BUG-1151 excuses a row when a call
// asked inside it was served, because such a call refutes "refused every request" up to the
// moment it was asked. It says nothing about the time after it. A write asked at t+1 s and
// served at t+2 s (recorded before the row opened from a gave-up call asked at t), then quick
// refusals until t+30 s: the node refused every request from t+1 s to t+30 s, 29 s, and the row
// must be flagged. Likewise one cheap call asked at t+0.1 s and served late, while every other
// call is refused for 3.5 s after it.
// Break: let a served ask anywhere in the row excuse the whole row.
func TestAServedCallInsideARowDoesNotExcuseTheRefusalsAfterIt(t *testing.T) {
	h := hostRow{began: time.Unix(1_800_000_000, 0)}
	quiet := refusalBounds{slowness: slownessOf(1)}
	restart := []Event{{At: h.began.Add(-time.Second), What: "restart n1"}}
	served := func(asked, at time.Duration) ackRec {
		return ackRec{
			Ack:   Ack{Client: "bea", ID: "y", Seq: 1, Outcome: machine.OutcomeApplied, Via: "n1", Asked: h.began.Add(asked), At: h.began.Add(at)},
			order: int(at), events: 1,
		}
	}

	gaveUp := h.refusal(cluster.CodeUnavailable, 3*time.Second, 0, 0, 1)
	gaveUp.Asked, gaveUp.ClientGaveUp = h.began, true
	long := []obsRec{gaveUp}
	for at := 4 * time.Second; at <= 30*time.Second; at += time.Second {
		long = append(long, h.refusal(cluster.CodeNoQuorum, at, 0, 0, 1))
	}
	early := ledgerSnapshot{events: restart, obs: long, acks: []ackRec{served(time.Second, 2*time.Second)}}
	if verdict := early.checkRefusals(quiet); verdict.OK {
		t.Errorf("a write asked at t+1 s and served at t+2 s, then n1 refusing every call until t+30 s, was judged OK: 29 s of refusals excused")
	}

	first := h.refusal(cluster.CodeNoQuorum, 0, 0, 0, 1)
	var window []obsRec
	window = append(window, first)
	for at := 500 * time.Millisecond; at <= 3600*time.Millisecond; at += 500 * time.Millisecond {
		window = append(window, h.refusal(cluster.CodeNoQuorum, at, 0, 0, 1))
	}
	cheap := ledgerSnapshot{events: restart, obs: window, acks: []ackRec{served(100*time.Millisecond, 3700*time.Millisecond)}}
	if verdict := cheap.checkRefusals(quiet); verdict.OK {
		t.Errorf("one call asked at t+0.1 s and served at t+3.7 s while n1 refused every other call from t to t+3.6 s was judged OK: 3.5 s of refusals after the served ask excused")
	}
}
