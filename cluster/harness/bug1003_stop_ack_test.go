package harness_test

import (
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/cluster/harness"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
)

// stopAckTimings is a profile whose leases outlive the write-concern wait of the test below, so
// the owner's lease is still valid when the wait ends.
var stopAckTimings = harness.Profile{
	"heartbeat_ms":      50,
	"step_down_ms":      4000,
	"failover_ms":       9000,
	"dead_ms":           600000,
	"probe_interval_ms": 2000,
	"probe_timeout_ms":  500,
	"probe_failures":    3,
}

// TestAWriteWaitingForItsCopyWhenTheOwnerStopsIsNotAckedDegraded: a write forwarded to its owner
// waits there for the copy's acknowledgement. A node that is stopping refuses what arrives on
// its data channel and has ended its replicator, so from then on the acknowledgement cannot
// reach the wait however healthy the copy is. When the wait then runs out while the stop is
// still under way, the owner's lease is still valid and the write path called the write
// applied_degraded with one copy confirmed: a weaker ack than the cluster could give, from a
// node that is gone a moment later (BUG-1003). The owner cannot vouch for what its own stop
// kept it from hearing: the answer must be the unknown outcome or a refusal, both of which a
// client retries with the same request id.
//
// The copy's disk takes 400 ms for an append, so its acknowledgement arrives well inside the wait
// of three seconds and the same write with no stop is applied at both copies; the stop begins
// 200 ms after the write, is held open for five seconds, past the wait, and the lease runs four
// seconds past its last renewal.
func TestAWriteWaitingForItsCopyWhenTheOwnerStopsIsNotAckedDegraded(t *testing.T) {
	const ackDelay, wcTimeout, stopHeld = 400 * time.Millisecond, 3 * time.Second, 5 * time.Second
	c := proofSetup(t, harness.Options{Timings: stopAckTimings, WCTimeout: wcTimeout})
	leader := c.AwaitLeader(10 * time.Second)
	var followers []string
	for _, id := range c.IDs() {
		if id != leader {
			followers = append(followers, id)
		}
	}
	// The owner is a follower, so its stop hands no leadership over and nothing but the write
	// path is in play. The write enters through the leader, which holds no copy of the pair.
	owner, copyNode, via := followers[0], followers[1], leader
	ids := proofIDsOwnedBy(t, c, owner, copyNode, "stop-ack", 2)
	c.SlowDisk(copyNode, ackDelay)
	t.Cleanup(func() { c.SlowDisk(copyNode, 0) })

	insert := func(id string) (wire.Inserted, error) {
		return c.Node(via).Insert(proofCtx(t), proofDB, proofBucket, bson.D{{Key: "_id_", Value: id}, {Key: "name", Value: "ada"}})
	}
	// The control: with no stop the slow acknowledgement arrives inside the wait.
	if control, err := insert(ids[0]); err != nil || control.Outcome != machine.OutcomeApplied {
		t.Fatalf("with no stop, the write through %s was answered %q with %d copies confirmed (err %v), want applied: the test's delays do not fit this host",
			via, control.Outcome, control.CopiesConfirmed, err)
	}

	c.HoldStop(owner, stopHeld)
	// Long enough for the owner's supervisor to be inside a held step.
	// sleep-lint:allow no observable says the owner's supervisor is inside the held step; the gap is the lead-in the held stop needs (the stop is held for 5 s)
	time.Sleep(time.Second)
	type answered struct {
		inserted wire.Inserted
		err      error
	}
	done := make(chan answered, 1)
	go func() {
		inserted, err := insert(ids[1])
		done <- answered{inserted, err}
	}()
	// The write is ordered and shipped; its acknowledgement is still on its way.
	// sleep-lint:allow the stop must begin half an ack delay after the write is shipped, before its acknowledgement arrives; this gap is what the test measures
	time.Sleep(ackDelay / 2)
	stopped := make(chan struct{})
	stopBegan := time.Now()
	go func() {
		defer close(stopped)
		c.Stop(owner)
	}()
	select {
	case got := <-done:
		waited := time.Since(stopBegan)
		t.Logf("answer %s after the stop began: outcome %q, copies confirmed %d, err %v", waited.Round(time.Millisecond), got.inserted.Outcome, got.inserted.CopiesConfirmed, got.err)
		if waited > wcTimeout/2 {
			t.Errorf("the write was answered %s after its owner %s began to stop, want it at once: the wait of %s must end with the stop", waited.Round(time.Millisecond), owner, wcTimeout)
		}
		if got.err != nil {
			// A refusal is right too, and is what a write gets that had not been ordered when
			// the stop began; on a host that slow this run did not reach the wait.
			t.Logf("the write was refused, not answered from its wait: %v", got.err)
		}
		if got.err == nil && got.inserted.Outcome != machine.OutcomeUnknown {
			t.Errorf("the write that waited for the copy %s when its owner %s stopped was answered %s with %d copies confirmed, want the unknown outcome or a refusal: the owner stopped listening, the copy did not fail",
				copyNode, owner, got.inserted.Outcome, got.inserted.CopiesConfirmed)
		}
	case <-time.After(15 * time.Second):
		t.Fatalf("the write through %s was not answered 15s after its owner %s stopped", via, owner)
	}
	<-stopped
}
