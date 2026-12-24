package harness_test

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster/harness"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
)

// heldFSMs holds the Raft FSM of the nodes it names: each command they apply waits until release.
type heldFSMs struct {
	mu      sync.Mutex
	held    map[string]bool
	release chan struct{}
	once    sync.Once
}

func (h *heldFSMs) gate(id string, _ byte) {
	h.mu.Lock()
	held := h.held[id]
	h.mu.Unlock()
	if held {
		<-h.release
	}
}

func (h *heldFSMs) hold(ids ...string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, id := range ids {
		h.held[id] = true
	}
}

func (h *heldFSMs) letGo() { h.once.Do(func() { close(h.release) }) }

// barrierStallText is the part of the warn line a leader writes, once per stall, when it has led
// for step_down_ms with a state machine that does not cover what the cluster committed, its
// term's barrier included.
const barrierStallText = "has not applied everything the cluster committed"

// renewalResumeRounds is how many heartbeats the test allows between the release of a stalled FSM
// and every survivor holding a lease again: the barrier's apply, one round to ask, one to be granted,
// and slack for a loaded host.
const renewalResumeRounds = 8

// TestANewLeaderWithAStalledFSMGrantsNoLeaseUntilItsBarrierApplies is G1 seen from the ring
// (a stale grant is worse than a renewal held for the FSM). A leader just elected whose FSM is behind (a slow
// disk, a write stall) has not applied its term's barrier, so it grants no lease and renews none of its own:
// every lease in the ring lapses once the old ones run out, and nothing is served under a lease, until the
// barrier applies. Here both followers' FSMs are held behind a committed command and the leader stops and hands
// over, so the new leader's barrier cannot complete:
//   - once step_down_ms has passed, neither survivor holds a lease, and a read index for a login
//     waits and gives up;
//   - the new leader writes one warn line naming the stall;
//   - once the FSMs are released, both survivors hold a lease again within renewalResumeRounds
//     heartbeats, and the read index answers.
//
// The cluster holds no database, so no seed report is relayed. This test was
// TestANewLeaderWithAStalledFSMStillRenewsLeases, which asserted the opposite (the follower kept its
// lease throughout).
func TestANewLeaderWithAStalledFSMGrantsNoLeaseUntilItsBarrierApplies(t *testing.T) {
	fsms := &heldFSMs{held: map[string]bool{}, release: make(chan struct{})}
	wire.HoldAppliesForTest(fsms.gate)
	t.Cleanup(func() { wire.HoldAppliesForTest(nil) })
	// The stalled leader keeps leading (BUG-1200 would hand it over after 500 ms): this test is
	// about what a stalled leader grants, not about who leads.
	c := harness.NewCluster(t, 3, harness.Options{NoDetection: true, NoProbes: true, CaptureLog: true, NoStallHandOver: true})
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := c.Node(c.AwaitLeader(10*time.Second)).SetSetting(ctx, "heartbeat_ms", renewalHeartbeatMs); err != nil {
		t.Fatalf("committing heartbeat_ms %d: %v", renewalHeartbeatMs, err)
	}
	c.AwaitConverged(10 * time.Second)
	c.AwaitLeases(30 * time.Second)
	// Registered after the cluster's own cleanup, so it runs first: a held node cannot close.
	t.Cleanup(fsms.letGo)

	oldLeader := c.AwaitLeader(10 * time.Second)
	var followers []string
	for _, id := range c.IDs() {
		if id != oldLeader {
			followers = append(followers, id)
		}
	}
	fsms.hold(followers...)
	if err := c.Node(oldLeader).SetSetting(ctx, "dead_ms", 3000); err != nil {
		t.Fatalf("committing a command the followers' FSMs hold: %v", err)
	}
	c.Stop(oldLeader)
	var newLeader string
	c.Await("a new leader among the followers", 10*time.Second, func() bool {
		for _, id := range followers {
			if c.Node(id).IsLeader() {
				newLeader = id
				return true
			}
		}
		return false
	})
	other := followers[0]
	if other == newLeader {
		other = followers[1]
	}

	readIndexDone := make(chan error, 1)
	go func() {
		loginCtx, loginCancel := context.WithTimeout(context.Background(), time.Second)
		defer loginCancel()
		_, err := c.Node(other).UsersReadIndex(loginCtx)
		readIndexDone <- err
	}()
	// Every lease granted before the stop has run out step_down_ms after it, plus a round in flight.
	time.Sleep(renewalStepDown + 2*renewalHeartbeatMs*time.Millisecond) // sleep-lint:allow the old leases must run out first; the test then observes
	deadline := time.Now().Add(renewalStepDown)
	for sample := 0; time.Now().Before(deadline); sample++ {
		for _, id := range followers {
			if c.Node(id).LeaseValid() {
				t.Fatalf("sample %d: %s holds a lease while the new leader %s has not applied its term's barrier (background: %v)",
					sample, id, newLeader, c.BackgroundErrors())
			}
		}
		time.Sleep(20 * time.Millisecond) // sleep-lint:allow sampling cadence of a lease that must stay lapsed; nothing waits on it for state
	}
	if err := <-readIndexDone; err == nil {
		t.Fatalf("%s got a read index from %s before the leader's FSM held what its predecessor committed", other, newLeader)
	}
	var stallLines []string
	for _, line := range c.LogLines() {
		if strings.Contains(line, barrierStallText) {
			stallLines = append(stallLines, line)
		}
	}
	if len(stallLines) != 1 || !strings.Contains(stallLines[0], newLeader) {
		t.Fatalf("want one warn line from %s containing %q while its barrier was stalled, got %d: %q", newLeader, barrierStallText, len(stallLines), stallLines)
	}

	released := time.Now()
	fsms.letGo()
	bound := renewalResumeRounds * renewalHeartbeatMs * time.Millisecond
	c.Await(fmt.Sprintf("both survivors to hold a lease within %d heartbeats of the release", renewalResumeRounds), bound, func() bool {
		return c.Node(other).LeaseValid() && c.Node(newLeader).LeaseValid()
	})
	t.Logf("both survivors held a lease %v after the release (%.1f heartbeats); the stall line: %s",
		time.Since(released), float64(time.Since(released))/float64(renewalHeartbeatMs*time.Millisecond), stallLines[0])
	if _, err := c.Node(other).UsersReadIndex(ctx); err != nil {
		t.Fatalf("%s's read index after the new leader's FSM caught up: %v", other, err)
	}
}
