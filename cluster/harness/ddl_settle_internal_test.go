package harness

import (
	"context"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// heldRefusal is the refusal a restarted owner gives while it proves its copies stopped: named,
// retryable and bounded by the stop bound plus the copies' answers.
var heldRefusal = &cluster.Error{Code: cluster.CodeUnavailable, Message: "slot 1638 of database 1 cannot be read on this node yet: this node restarted and is proving that its copies have stopped"}

// TestSettleCheckWaitsOutARestartHoldPastTheSharedDeadline: BUG-1139. The DDL check shares one
// deadline across every record and member, so a member first read after it gets one read. A pair
// of a restarted member is held at its first use, so that one read meets the restart hold, which
// clears within the stop bound: the check retries a held-pair refusal for a bounded grace instead
// of calling it a violation. [BREAK: settleCheck returns the first problem once the deadline has passed]
func TestSettleCheckWaitsOutARestartHoldPastTheSharedDeadline(t *testing.T) {
	calls := 0
	problem := settleCheck(context.Background(), time.Now().Add(-time.Second), func() (string, error) {
		calls++
		if calls < 3 {
			return "listing _buckets through n3: " + heldRefusal.Error(), heldRefusal
		}
		return "", nil
	})
	if problem != "" || calls != 3 {
		t.Fatalf("settleCheck returned %q after %d calls, want \"\" after 3: a restart hold past the deadline is waited out", problem, calls)
	}
}

// TestSettleCheckJudgesAWrongAnswerPastTheDeadlineOnItsFirstRead: the grace is for a named,
// retryable refusal only; a listing that answered and still shows the dropped bucket is judged at once.
func TestSettleCheckJudgesAWrongAnswerPastTheDeadlineOnItsFirstRead(t *testing.T) {
	calls := 0
	problem := settleCheck(context.Background(), time.Now().Add(-time.Second), func() (string, error) {
		calls++
		return "n3 still lists the declaration of the dropped bucket", nil
	})
	if problem == "" || calls != 1 {
		t.Fatalf("settleCheck returned %q after %d calls, want the problem after 1", problem, calls)
	}
}
