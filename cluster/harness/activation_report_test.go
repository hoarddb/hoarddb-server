package harness_test

// The reporter's wake-up (the activation-stall family): a joiner whose pairs' records appear after the
// reporter's last look at the committed state must still report them, with nothing else committing.

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster/harness"
)

// TestAJoinersRecordsThatAppearAfterTheReportersLastLookAreStillReported holds the joiner's seeding
// driver until every other member has reported and the committed state has stood still, so the
// joiner's reporter has looked at the records (there were none) at the last state_seq and never has
// a reason to look again. The joiner then pulls and holds every pair, and must be activated.
// Before the fix the reporter derived its bits only when state_seq moved or while a record it had
// seen was still seeding, so this joiner stayed joining with no committed bit at all: the join
// tests failed about one run in two on a loaded host for this order.
func TestAJoinersRecordsThatAppearAfterTheReportersLastLookAreStillReported(t *testing.T) {
	var held atomic.Pointer[string]
	release := make(chan struct{})
	c, ids := joinDataCluster(t, 2, func(o *harness.Options) {
		o.BeforeSeedPass = func(ctx context.Context, id string, _ uint64) {
			if want := held.Load(); want != nil && *want == id {
				select {
				case <-release:
				case <-ctx.Done():
				}
			}
		}
	})
	joiner := c.OpenJoiner()
	held.Store(&joiner)
	t.Cleanup(func() {
		select {
		case <-release:
		default:
			close(release)
		}
	})
	awaitStableLeader(t, c)
	joinStatementOn(t, c, joinFollower(t, c), joiner)
	// Every other member reports nothing new after a join, and the reporter ticks four times a second:
	// three seconds of an unchanged state_seq is twelve looks at a joiner with no records.
	stableSince, lastSeq := time.Now(), c.Node("n1").State().StateSeq
	for time.Since(stableSince) < 3*time.Second {
		time.Sleep(100 * time.Millisecond)
		if seq := c.Node("n1").State().StateSeq; seq != lastSeq {
			stableSince, lastSeq = time.Now(), seq
		}
	}
	close(release)
	awaitActiveAndRetired(t, c, joiner)
	if held := t3Compare(t, c, joiner, ids); held == 0 {
		t.Errorf("%s holds none of the %d documents", joiner, len(ids))
	}
	requireReadableThroughEveryMember(t, c, ids)
}
