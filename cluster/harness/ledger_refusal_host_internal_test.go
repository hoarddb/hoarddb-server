package harness

import (
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
	"github.com/hoarddb/hoarddb-server/internal/hostslowness"
)

// hostRow builds refusal rows whose records carry the host usage the ledger would have read
// with them: at is the time since the row's start, cpu and waited the process's totals then.
type hostRow struct{ began time.Time }

func (h hostRow) usage(cpu, waited time.Duration) hostslowness.Usage {
	// A history before the row, so a reading is never the zero "no record".
	return hostslowness.Usage{CPU: time.Minute + cpu, Waited: time.Minute + waited}
}

func (h hostRow) refusal(code cluster.Code, at, cpu, waited time.Duration, events int) obsRec {
	return obsRec{
		Obs:    Obs{Client: "ada", ID: "x", Seq: -1, Via: "n1", Code: code, ViaRunning: true, At: h.began.Add(at)},
		events: events, order: int(at), usage: h.usage(cpu, waited),
	}
}

// measured is the bounds Check uses when no row pinned a factor: each row by its own record.
var measured = refusalBounds{slowness: hostslowness.Stretch}

// TestOnlyTheSlackOfARowStretchesWithTheHostAndNeverPastTheCap: the bound of a row is the
// 2.1 s hold plus 0.9 s times how long the host kept the process waiting during that row
// (BUG-1132). Waiting as long as running doubles the slack and leaves the hold alone, so the
// bound is 3.9 s, not 6 s; a host ten times as slow is capped at three, 4.8 s, because past
// that a real refusal window would hide behind the load.
// Break: scale refusalHold too, or drop the cap in hostslowness.Stretch.
func TestOnlyTheSlackOfARowStretchesWithTheHostAndNeverPastTheCap(t *testing.T) {
	h := hostRow{began: time.Unix(1_800_000_000, 0)}
	row := func(lasted, cpu, waited time.Duration) Verdict {
		snap := ledgerSnapshot{obs: []obsRec{
			h.refusal(cluster.CodeLeaseLapsed, 0, 0, 0, 0),
			h.refusal(cluster.CodeLeaseLapsed, lasted, cpu, waited, 0),
		}}
		return snap.checkRefusals(measured)
	}
	for _, tc := range []struct {
		name                string
		lasted, cpu, waited time.Duration
		wantOver            string // "" when the row is inside its bound
	}{
		{"a quiet host keeps 3 s", 3030 * time.Millisecond, 2 * time.Second, 0, "longer than 3s"},
		{"a quiet host allows 2.95 s", 2950 * time.Millisecond, 2 * time.Second, 0, ""},
		{"waiting as long as running allows 3.85 s", 3850 * time.Millisecond, 2 * time.Second, 2 * time.Second, ""},
		{"waiting as long as running stops at 3.9 s", 3950 * time.Millisecond, 2 * time.Second, 2 * time.Second, "longer than 3.9s"},
		{"a host ten times as slow allows 4.7 s", 4700 * time.Millisecond, 2 * time.Second, 18 * time.Second, ""},
		{"a host ten times as slow stops at 4.8 s", 4900 * time.Millisecond, 2 * time.Second, 18 * time.Second, "longer than 4.8s"},
	} {
		verdict := row(tc.lasted, tc.cpu, tc.waited)
		switch {
		case tc.wantOver == "" && !verdict.OK:
			t.Errorf("%s: judged %+v, want OK", tc.name, verdict)
		case tc.wantOver != "" && (verdict.OK || !strings.Contains(verdict.Detail, tc.wantOver)):
			t.Errorf("%s: judged %+v, want a violation saying %q", tc.name, verdict, tc.wantOver)
		}
	}
}

// TestARowIsStretchedOnlyByTheWaitingInsideIt: the second fix measured once per process, at
// the first Check, and read the test's own work as host load (BUG-1132). The record is read
// over the row's own stretch: waiting before the row began, and waiting before the fault the
// row is timed from, widen nothing, and waiting after that fault does.
// Break: stretch from the first event, from the zero Usage, or from the row's first refusal
// when a later fault is where the row is timed from.
func TestARowIsStretchedOnlyByTheWaitingInsideIt(t *testing.T) {
	h := hostRow{began: time.Unix(1_800_000_000, 0)}
	fault := func(at, cpu, waited time.Duration, what string) Event {
		return Event{At: h.began.Add(at), What: what, usage: h.usage(cpu, waited)}
	}
	// The host was slow for a minute before the row and quiet during it.
	slowBefore := ledgerSnapshot{
		events: []Event{fault(-time.Second, 30*time.Second, 90*time.Second, "kill n2")},
		obs: []obsRec{
			h.refusal(cluster.CodeLeaseLapsed, 0, 31*time.Second, 93*time.Second, 1),
			h.refusal(cluster.CodeLeaseLapsed, 3200*time.Millisecond, 33*time.Second, 93*time.Second, 1),
		},
	}
	if verdict := slowBefore.checkRefusals(measured); verdict.OK || !strings.Contains(verdict.Detail, "refused every request for 3.2s (2 in a row), longer than 3s") {
		t.Errorf("a 3.2 s row on a host that was slow only before it was judged %+v, want it held to 3 s", verdict)
	}
	// The row is timed from the fault at 1 s. The host was slow between the first refusal and
	// that fault, and quiet from the fault on.
	slowBeforeTheFault := ledgerSnapshot{
		events: []Event{fault(time.Second, 2*time.Second, 6*time.Second, "restart n2")},
		obs: []obsRec{
			h.refusal(cluster.CodeLeaseLapsed, 0, 0, 0, 0),
			h.refusal(cluster.CodeLeaseLapsed, 4200*time.Millisecond, 4*time.Second, 6*time.Second, 1),
		},
	}
	if verdict := slowBeforeTheFault.checkRefusals(measured); verdict.OK || !strings.Contains(verdict.Detail, "refused every request for 3.2s (2 in a row), longer than 3s") {
		t.Errorf("a row of 3.2 s from its fault, on a host slow only before that fault, was judged %+v, want it held to 3 s", verdict)
	}
	// The same row, with the host quiet before the fault and slow after it.
	slowAfterTheFault := ledgerSnapshot{
		events: []Event{fault(time.Second, 2*time.Second, 0, "restart n2")},
		obs: []obsRec{
			h.refusal(cluster.CodeLeaseLapsed, 0, 0, 0, 0),
			h.refusal(cluster.CodeLeaseLapsed, 4200*time.Millisecond, 4*time.Second, 2*time.Second, 1),
		},
	}
	if verdict := slowAfterTheFault.checkRefusals(measured); !verdict.OK {
		t.Errorf("a row of 3.2 s from its fault, on a host that kept the process waiting as long as it ran since then (bound 3.9 s), was judged %+v, want OK", verdict)
	}
	// Records with no reading (a kernel without scheduler statistics) are a quiet host.
	noRecord := ledgerSnapshot{obs: []obsRec{
		{Obs: Obs{Client: "ada", ID: "x", Seq: -1, Via: "n1", Code: cluster.CodeLeaseLapsed, ViaRunning: true, At: h.began}},
		h.refusal(cluster.CodeLeaseLapsed, 3200*time.Millisecond, 2*time.Second, 50*time.Second, 0),
	}}
	if verdict := noRecord.checkRefusals(measured); verdict.OK || !strings.Contains(verdict.Detail, "longer than 3s") {
		t.Errorf("a 3.2 s row whose start has no host record was judged %+v, want it held to 3 s", verdict)
	}
}

// TestTheDrainSlackStretchesAndAPinnedBoundDoesNot: a STOPPING row's drain carries the same
// 0.9 s slack, scaled the same way; a bound a row set for itself (CheckOptions.MaxRefusedFor)
// is that row's own figure and is never scaled.
// Break: add the unscaled refusalSlack to the drain, or scale maxRefusedFor.
func TestTheDrainSlackStretchesAndAPinnedBoundDoesNot(t *testing.T) {
	h := hostRow{began: time.Unix(1_800_000_000, 0)}
	stopping := func(waited time.Duration) Verdict {
		snap := ledgerSnapshot{obs: []obsRec{
			h.refusal(cluster.CodeStopping, 0, 0, 0, 0),
			h.refusal(cluster.CodeStopping, 5500*time.Millisecond, 2*time.Second, waited, 0),
		}}
		return snap.withStopDrain(4 * time.Second).checkRefusals(measured)
	}
	if verdict := stopping(2 * time.Second); !verdict.OK {
		t.Errorf("5.5 s of STOPPING under a 4 s drain on a host twice as slow (bound 5.8 s) was judged %+v, want OK", verdict)
	}
	if verdict := stopping(0); verdict.OK || !strings.Contains(verdict.Detail, "longer than 4.9s") {
		t.Errorf("5.5 s of STOPPING under a 4 s drain on a quiet host was judged %+v, want it held to 4.9 s", verdict)
	}
	pinned := ledgerSnapshot{obs: []obsRec{
		h.refusal(cluster.CodeLeaseLapsed, 0, 0, 0, 0),
		h.refusal(cluster.CodeLeaseLapsed, 400*time.Millisecond, 2*time.Second, 18*time.Second, 0),
	}}
	if verdict := pinned.checkRefusals(refusalBounds{maxRefusedFor: 250 * time.Millisecond, slowness: hostslowness.Stretch}); verdict.OK || !strings.Contains(verdict.Detail, "longer than 250ms") {
		t.Errorf("a 400 ms row under a 250 ms bound the row set, on a slow host, was judged %+v, want the 250 ms held", verdict)
	}
}

// TestARequestTheClientGaveUpOnCountsFromWhenItWasAsked: the restart-storm row's clients give
// each call 3 s, the same as the bound. A write sent while the third node was being killed
// was held by a node still proving its pairs and came back, refused, when its 3 s ran out,
// though the cluster served the next request at once: rows of 2.8 to 3.05 s on quiet VMs,
// over the bound whenever the write was sent after the restart was recorded (BUG-1132). The
// node did not choose that moment; the client's clock did. What the refusal shows is that the
// node was not serving when the request was asked, so that is where it counts. A node that
// really keeps every request to its deadline is still caught, by the requests asked later.
// Break: time every refusal by when its answer came.
func TestARequestTheClientGaveUpOnCountsFromWhenItWasAsked(t *testing.T) {
	h := hostRow{began: time.Unix(1_800_000_000, 0)}
	quiet := refusalBounds{slowness: slownessOf(1)}
	answered := func(at time.Duration) obsRec { return h.refusal(cluster.CodeUnavailable, at, 0, 0, 1) }
	gaveUp := func(asked, patience time.Duration) obsRec {
		rec := h.refusal(cluster.CodeUnavailable, asked+patience, 0, 0, 1)
		rec.Asked, rec.ClientGaveUp = h.began.Add(asked), true
		return rec
	}
	restart := []Event{{At: h.began, What: "restart n1"}}
	held := ledgerSnapshot{events: restart, obs: []obsRec{
		answered(0),
		answered(400 * time.Millisecond),
		gaveUp(50*time.Millisecond, 3*time.Second), // answered 3.05 s after the restart
	}}
	if verdict := held.checkRefusals(quiet); !verdict.OK {
		t.Errorf("refusals at 0 and 0.4 s and a request asked at 0.05 s that the client gave up on at 3.05 s were judged %+v, want OK: nothing asked after 0.4 s was refused", verdict)
	}
	// The same answer times with no client deadline behind them are the node's own refusals.
	own := ledgerSnapshot{events: restart, obs: []obsRec{answered(0), answered(400 * time.Millisecond), answered(3050 * time.Millisecond)}}
	if verdict := own.checkRefusals(quiet); verdict.OK || !strings.Contains(verdict.Detail, "refused every request for 3.05s (3 in a row), longer than 3s") {
		t.Errorf("refusals the node answered at 0, 0.4 and 3.05 s were judged %+v, want the row held to 3 s", verdict)
	}
	// A node that keeps every request until the client gives up: the second request was asked
	// 3.04 s after the first and was not served either.
	forever := ledgerSnapshot{events: restart, obs: []obsRec{
		gaveUp(50*time.Millisecond, 3*time.Second),
		gaveUp(3090*time.Millisecond, 3*time.Second),
	}}
	if verdict := forever.checkRefusals(quiet); verdict.OK || !strings.Contains(verdict.Detail, "refused every request for 3.04s (2 in a row), longer than 3s") {
		t.Errorf("two requests in a row that the client gave up on, asked 3.04 s apart, were judged %+v, want a violation at 3.04 s", verdict)
	}
}

// TestARowFromAGaveUpCallEndsWithACallAskedInsideItAndServed: the leader-down row's seven
// clients each give a call 3 s. After the leader's restart, a write through n2 asked at t
// parked on a handoff to the restarted node and came back at t+3 s when the client gave up;
// BUG-1132 counts it at t, so it opened a row there. The next call the node answered at once
// (a short NO_QUORUM or LEASE_LAPSED) came 3.02 to 3.08 s after t, and the row was called
// longer than its 3 s bound (BUG-1151). Calls asked between the two were still out when the
// second refusal was recorded, so the ledger had not seen them served yet; one of them was.
// The row says "refused every request", and a request asked inside it and served refutes that.
//
// Why this keeps BUG-1132's purpose: a gave-up call still counts where it was asked, so a
// node that keeps every request to the client's deadline is still caught (the forever case
// of TestARequestTheClientGaveUpOnCountsFromWhenItWasAsked has no served call between its
// refusals and still fails). A call that is shown served, and was asked after the row began
// and before the refusal judged, moves the row's start to its ask; it never excuses the row,
// so refusals that go on long after it are still timed from it. A rule that a gave-up refusal may not
// open a row earlier than the node's latest refusal of its own does not fix this row: no
// refusal came before the gave-up one, so the row would still start at t.
// Break: judge a row by recorded order alone, ignoring when served calls were asked.
func TestARowFromAGaveUpCallEndsWithACallAskedInsideItAndServed(t *testing.T) {
	h := hostRow{began: time.Unix(1_800_000_000, 0)}
	quiet := refusalBounds{slowness: slownessOf(1)}
	gaveUp := h.refusal(cluster.CodeUnavailable, 3*time.Second, 0, 0, 1)
	gaveUp.Asked, gaveUp.ClientGaveUp = h.began, true
	quick := h.refusal(cluster.CodeNoQuorum, 3040*time.Millisecond, 0, 0, 1)
	restart := []Event{{At: h.began.Add(-time.Second), What: "restart n1"}}
	servedLater := ackRec{
		Ack:   Ack{Client: "bea", ID: "y", Seq: 1, Outcome: machine.OutcomeApplied, Via: "n1", Asked: h.began.Add(time.Second), At: h.began.Add(3500 * time.Millisecond)},
		order: int(3500 * time.Millisecond), events: 1,
	}
	inFlight := ledgerSnapshot{events: restart, obs: []obsRec{gaveUp, quick}, acks: []ackRec{servedLater}}
	if verdict := inFlight.checkRefusals(quiet); !verdict.OK {
		t.Errorf("a call asked at t and given up on at t+3 s, a write asked at t+1 s and served at t+3.5 s, and a refusal at t+3.04 s were judged %+v, want OK: the node served a request asked inside the row", verdict)
	}
	readLater := obsRec{
		Obs:   Obs{Client: "bea", ID: "y", Seq: 1, Via: "n1", ViaRunning: true, Asked: h.began.Add(time.Second), At: h.began.Add(3500 * time.Millisecond)},
		order: int(3500 * time.Millisecond), events: 1,
	}
	readServed := ledgerSnapshot{events: restart, obs: []obsRec{gaveUp, quick, readLater}}
	if verdict := readServed.checkRefusals(quiet); !verdict.OK {
		t.Errorf("the same row with a read asked at t+1 s and served at t+3.5 s was judged %+v, want OK", verdict)
	}
	// Nothing asked inside the row was served: the node refused every request for 3.04 s.
	alone := ledgerSnapshot{events: restart, obs: []obsRec{gaveUp, quick}}
	if verdict := alone.checkRefusals(quiet); verdict.OK || !strings.Contains(verdict.Detail, "refused every request for 3.04s (2 in a row), longer than 3s") {
		t.Errorf("a call asked at t and given up on, then a refusal at t+3.04 s with nothing served between, was judged %+v, want the row held to 3 s", verdict)
	}
	// A write served that was asked before the row began says nothing about the row.
	early := servedLater
	early.Asked = h.began.Add(-100 * time.Millisecond)
	before := ledgerSnapshot{events: restart, obs: []obsRec{gaveUp, quick}, acks: []ackRec{early}}
	if verdict := before.checkRefusals(quiet); verdict.OK {
		t.Errorf("a write asked before the row and served after it excused the row: %+v", verdict)
	}
	// A write asked after the refusal judged says nothing about the row before it (the upper
	// bound of the window): it must not move the row's start.
	late := servedLater
	late.Asked = h.began.Add(3100 * time.Millisecond)
	after := ledgerSnapshot{events: restart, obs: []obsRec{gaveUp, quick}, acks: []ackRec{late}}
	if verdict := after.checkRefusals(quiet); verdict.OK || !strings.Contains(verdict.Detail, "refused every request for 3.04s (2 in a row), longer than 3s") {
		t.Errorf("a write asked at t+3.1 s, after the refusal at t+3.04 s, moved the row's start: %+v", verdict)
	}
}
