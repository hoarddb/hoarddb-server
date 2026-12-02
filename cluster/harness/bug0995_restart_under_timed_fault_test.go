package harness_test

import (
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster/harness"
	"github.com/hoarddb/hoarddb-server/transport"
)

// TestAScheduledRestartOutlastsATimedFaultOnTheControlChannel is BUG-0995: a schedule restarts a
// killed follower while the other follower's control replies from the leader are dropped. That
// follower cannot renew its lease until the fault is lifted, which the schedule does one hold
// (twice the detection time, 500 ms at P1) after it began. The restart step waits for every
// running node to hold a lease; the runner must lift the fault when its hold runs out while it
// waits. Red before the fix: the step waited with the fault still on and gave up after 30 s.
//
// The schedule is built by hand against the cluster's leader, where a drawn one names fixed
// nodes and fails only when the node that is cut from the leader's replies happens to be a
// follower.
func TestAScheduledRestartOutlastsATimedFaultOnTheControlChannel(t *testing.T) {
	c := ledgerSetup(t, 2, harness.Options{Timings: harness.P1})
	leader := c.AwaitLeader(10 * time.Second)
	var followers []string
	for _, id := range c.IDs() {
		if id != leader {
			followers = append(followers, id)
		}
	}
	killed, cutOff := followers[0], followers[1]
	schedule := harness.Schedule{
		Seed: 995, N: 3, Clients: 2, Profile: harness.P1, Duration: time.Second,
		Steps: []harness.Step{
			{At: 100 * time.Millisecond, Kind: harness.StepKill, Nodes: []string{killed}},
			{At: 200 * time.Millisecond, Kind: harness.StepDropReplies, Nodes: []string{cutOff, leader}, Ch: transport.ChannelControl},
			{At: 400 * time.Millisecond, Kind: harness.StepRestart, Nodes: []string{killed}},
		},
	}
	if hold := schedule.Hold(); hold != 500*time.Millisecond {
		t.Fatalf("a timed fault holds for %s at P1, want 500ms: the steps above place the restart inside the hold", hold)
	}
	l := harness.NewLedger(t, harness.LedgerOptions{DB: proofDB, Bucket: ledgerBucket, ProbeID: "c1-0"})
	began := time.Now()
	verdicts := schedule.Run(t, c, l)
	for _, v := range verdicts {
		if !v.OK {
			t.Errorf("%s was violated: %s (after %+v)", v.Name, v.Detail, v.After)
		}
	}
	t.Logf("the schedule and its checks took %s", time.Since(began).Round(time.Millisecond))
}
