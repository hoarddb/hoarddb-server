package harness

import (
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// TestARefusalRowIsTimedFromTheLastFaultNotTheFirstRefusal: BUG-1075. A running node refused two
// requests 3.4 s apart, the first while a node it forwards to was killed and the second after a
// restart changed the epoch; faults were applied and lifted between the two, and no other
// request reached the node. That is not "refused every request for 3.4 s": the bound is one
// fault's worth of refusing, so the row counts from the last fault before the refusal. A row with
// no fault in it still runs from its first refusal.
// [BREAK: checkRefusals times a row from its first refusal]
func TestARefusalRowIsTimedFromTheLastFaultNotTheFirstRefusal(t *testing.T) {
	began := time.Unix(1_800_000_000, 0)
	refusal := func(at time.Duration, events int) obsRec {
		return obsRec{Obs: Obs{Client: "ada", ID: "x", Seq: -1, Via: "n1", Code: cluster.CodeUnavailable, ViaRunning: true, At: began.Add(at)}, events: events, order: int(at)}
	}
	fault := func(at time.Duration, what string) Event { return Event{At: began.Add(at), What: what} }
	sparse := ledgerSnapshot{
		obs:    []obsRec{refusal(0, 0), refusal(3400*time.Millisecond, 3)},
		events: []Event{fault(500*time.Millisecond, "restart n3"), fault(1500*time.Millisecond, "kill n2"), fault(2800*time.Millisecond, "settle")},
	}
	if verdict := sparse.checkRefusals(refusalBounds{maxRefusedFor: 3 * time.Second, slowness: slownessOf(1)}); !verdict.OK {
		t.Fatalf("two refusals 3.4 s apart with faults between them were judged %+v, want OK: the row runs from the settle at 2.8 s", verdict)
	}
	quiet := ledgerSnapshot{
		obs:    []obsRec{refusal(0, 0), refusal(3400*time.Millisecond, 0)},
		events: []Event{fault(-time.Second, "restart n3")},
	}
	if verdict := quiet.checkRefusals(refusalBounds{maxRefusedFor: 3 * time.Second, slowness: slownessOf(1)}); verdict.OK {
		t.Fatalf("two refusals 3.4 s apart with no fault between them were judged OK, want the bound to hold")
	}
}

// TestARunOfSTOPPINGIsBoundedByTheDrainNotByTheDefault: a node that drains before a clean stop refuses new
// writes for up to stop_drain_ms, longer than the 3 s any other refusal may last. A run of STOPPING of
// 5 s passes under an 8 s drain and fails under a 1 s one, and the same run of UNAVAILABLE fails under
// both. [BREAK: checkRefusals applies one bound to every code]
func TestARunOfSTOPPINGIsBoundedByTheDrainNotByTheDefault(t *testing.T) {
	began := time.Unix(1_800_000_000, 0)
	run := func(code cluster.Code, stopDrain time.Duration) Verdict {
		refusal := func(at time.Duration) obsRec {
			return obsRec{Obs: Obs{Client: "ada", ID: "x", Seq: -1, Via: "n1", Code: code, ViaRunning: true, At: began.Add(at)}, order: int(at)}
		}
		snap := ledgerSnapshot{
			obs:    []obsRec{refusal(0), refusal(5 * time.Second)},
			events: []Event{{At: began.Add(-time.Second), What: "stop n1"}},
		}
		return snap.withStopDrain(stopDrain).checkRefusals(refusalBounds{maxRefusedFor: 3 * time.Second, slowness: slownessOf(1)})
	}
	if verdict := run(cluster.CodeStopping, 8*time.Second); !verdict.OK {
		t.Errorf("5 s of STOPPING under an 8 s drain was judged %+v, want OK", verdict)
	}
	if verdict := run(cluster.CodeStopping, time.Second); verdict.OK {
		t.Error("5 s of STOPPING under a 1 s drain was judged OK, want the drain plus 0.9 s to bound it")
	}
	if verdict := run(cluster.CodeUnavailable, 8*time.Second); verdict.OK {
		t.Error("5 s of UNAVAILABLE under an 8 s drain was judged OK, want the 3 s bound")
	}
}
