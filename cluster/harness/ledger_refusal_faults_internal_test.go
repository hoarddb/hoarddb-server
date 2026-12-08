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
	if verdict := sparse.checkRefusals(3 * time.Second); !verdict.OK {
		t.Fatalf("two refusals 3.4 s apart with faults between them were judged %+v, want OK: the row runs from the settle at 2.8 s", verdict)
	}
	quiet := ledgerSnapshot{
		obs:    []obsRec{refusal(0, 0), refusal(3400*time.Millisecond, 0)},
		events: []Event{fault(-time.Second, "restart n3")},
	}
	if verdict := quiet.checkRefusals(3 * time.Second); verdict.OK {
		t.Fatalf("two refusals 3.4 s apart with no fault between them were judged OK, want the bound to hold")
	}
}
