package harness_test

import (
	"context"
	"sync"
	"sync/atomic"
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

// TestANewLeaderWithAStalledFSMStillRenewsLeases (final review F4): a leader just elected
// whose FSM is behind (a slow disk, a write stall) has not committed its term's barrier, and a
// read index must wait for it; a lease renewal must not, because the lease's safety needs only the
// quorum round. Here both followers' FSMs are held behind a committed command and the leader stops
// and hands over, so the new leader's barrier cannot complete. For well over step_down the
// remaining follower keeps a valid lease, while its read index for a login waits and gives up.
// Once the FSMs are released the read index answers. The cluster holds no database, so no seed
// report is relayed: a relay waits on the leader's apply and would hold the control connection on
// its own account. Break: grant LEASE_REQ only after the barrier (one request kind for both), or
// let a read index wait for the barrier on the control connection; red (the follower's lease
// lapses).
func TestANewLeaderWithAStalledFSMStillRenewsLeases(t *testing.T) {
	fsms := &heldFSMs{held: map[string]bool{}, release: make(chan struct{})}
	wire.HoldAppliesForTest(fsms.gate)
	t.Cleanup(func() { wire.HoldAppliesForTest(nil) })
	c := harness.NewCluster(t, 3, harness.Options{NoDetection: true, NoProbes: true})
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

	var lapsed atomic.Int64
	readIndexDone := make(chan error, 1)
	go func() {
		loginCtx, loginCancel := context.WithTimeout(context.Background(), time.Second)
		defer loginCancel()
		_, err := c.Node(other).UsersReadIndex(loginCtx)
		readIndexDone <- err
	}()
	// Two step_down bounds: a renewer whose grants wait for the barrier lapses inside the first.
	deadline := time.Now().Add(2 * renewalStepDown)
	time.Sleep(renewalStepDown / 2) // sleep-lint:allow the window the lease must survive is the test; it observes, nothing waits on it for state
	for time.Now().Before(deadline) {
		if !c.Node(other).LeaseValid() {
			lapsed.Add(1)
		}
		time.Sleep(20 * time.Millisecond) // sleep-lint:allow sampling cadence of a lease that must stay valid; nothing waits on it for state
	}
	if n := lapsed.Load(); n > 0 {
		t.Fatalf("%s's lease lapsed in %d samples while the new leader %s's FSM was behind: its renewals waited for the term's barrier (background: %v)",
			other, n, newLeader, c.BackgroundErrors())
	}
	if err := <-readIndexDone; err == nil {
		t.Fatalf("%s got a read index from %s before the leader's FSM held what its predecessor committed", other, newLeader)
	}

	fsms.letGo()
	if _, err := c.Node(other).UsersReadIndex(ctx); err != nil {
		t.Fatalf("%s's read index after the new leader's FSM caught up: %v", other, err)
	}
}
