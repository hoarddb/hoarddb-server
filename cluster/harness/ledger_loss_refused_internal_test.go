package harness

import (
	"context"
	"strings"
	"testing"
	"time"
)

// refusedThenReadable is a reader whose first refusedFor reads are refusals from every node and
// whose later reads find the write; with never set, it refuses for ever.
func refusedThenReadable(refusedFor int, never bool) readFunc {
	reads := 0
	return func(context.Context, string, []ackRec) readAnswer {
		reads++
		if never || reads <= refusedFor {
			return readAnswer{why: "a read through n1 answered: LEASE_LAPSED; and a read through n2 answered: this node cannot see a majority", refusedOnly: true}
		}
		return readAnswer{ok: true}
	}
}

// TestNoAckedWriteLostPassesARefusedWriteThatTurnsUpLate: BUG-1080 item 2. Every node only refused
// at the settle bound and the write was readable inside the grace: the invariant holds and the
// refusals are reported as an availability finding naming each node's answer.
func TestNoAckedWriteLostPassesARefusedWriteThatTurnsUpLate(t *testing.T) {
	snap := ledgerSnapshot{acks: []ackRec{{Ack: Ack{ID: "doc", Client: "s0", Seq: 1}}}}
	verdict, _ := judgeLossWith(context.Background(), refusedThenReadable(2, false), snap, CheckOptions{Settle: 10 * time.Millisecond})
	if !verdict.OK {
		t.Fatalf("a write refused at the bound and readable late was judged %+v, want a pass", verdict)
	}
	if len(verdict.Findings) != 1 || !strings.Contains(verdict.Findings[0], "LEASE_LAPSED") || !strings.Contains(verdict.Findings[0], "cannot see a majority") {
		t.Fatalf("findings %q, want one availability finding naming each node's answer", verdict.Findings)
	}
}

// TestNoAckedWriteLostStillFailsAWriteThatNeverTurnsUp: the same refusals, but the write is never
// readable inside the grace: that is still a violation.
func TestNoAckedWriteLostStillFailsAWriteThatNeverTurnsUp(t *testing.T) {
	snap := ledgerSnapshot{acks: []ackRec{{Ack: Ack{ID: "doc", Client: "s0", Seq: 1}}}}
	verdict, _ := judgeLossWith(context.Background(), refusedThenReadable(0, true), snap, CheckOptions{Settle: 10 * time.Millisecond})
	if verdict.OK || !strings.Contains(verdict.Detail, "still unreadable") {
		t.Fatalf("a write that never turned up was judged %+v, want a violation", verdict)
	}
}

// TestNoAckedWriteLostFailsAnOlderDocumentEvenIfItTurnsUpLate: an older document at the bound is an
// answer, not a refusal, so the late grace does not excuse it.
func TestNoAckedWriteLostFailsAnOlderDocumentEvenIfItTurnsUpLate(t *testing.T) {
	reads := 0
	read := func(context.Context, string, []ackRec) readAnswer {
		reads++
		if reads > 2 {
			return readAnswer{ok: true}
		}
		return readAnswer{why: "a read through n1 holds seq 0, older than the latest acknowledged write"}
	}
	snap := ledgerSnapshot{acks: []ackRec{{Ack: Ack{ID: "doc", Client: "s0", Seq: 1}}}}
	verdict, _ := judgeLossWith(context.Background(), read, snap, CheckOptions{Settle: 10 * time.Millisecond})
	if verdict.OK {
		t.Fatalf("an older document at the bound was judged %+v, want a violation", verdict)
	}
}

// TestAVerdictNamesTheWritesSomeNodeAnsweredAbsent (BUG-0829): Verdict.Lost lists the ids a node answered as
// absent or older, which is a loss, and leaves out the ids every node only refused, which is not (BUG-1080).
// The log cut schedule prints its loss marker from this list.
func TestAVerdictNamesTheWritesSomeNodeAnsweredAbsent(t *testing.T) {
	read := func(_ context.Context, id string, _ []ackRec) readAnswer {
		if id == "gone" {
			return readAnswer{why: "a read through n1 answered: not found"}
		}
		return readAnswer{why: "a read through n1 answered: LEASE_LAPSED", refusedOnly: true}
	}
	snap := ledgerSnapshot{acks: []ackRec{{Ack: Ack{ID: "gone", Client: "s0", Seq: 1}}, {Ack: Ack{ID: "refused", Client: "s0", Seq: 2}}}}
	verdict, _ := judgeLossWith(context.Background(), read, snap, CheckOptions{Settle: 10 * time.Millisecond})
	if verdict.OK || len(verdict.Problems) != 2 {
		t.Fatalf("two unreadable writes were judged %+v, want a violation with two problems", verdict)
	}
	if len(verdict.Lost) != 1 || verdict.Lost[0] != "gone" {
		t.Fatalf("Lost is %q, want only the write a node answered as absent", verdict.Lost)
	}
}
