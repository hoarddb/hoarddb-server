package server

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster/wire"
)

// leaderApplyHold holds one member's state machine from the moment it is armed until it is let go.
// The gate is set before the members open, since a node keeps the gate it opened with.
type leaderApplyHold struct {
	mu      sync.Mutex
	node    string
	release chan struct{}
}

func newLeaderApplyHold(t *testing.T) *leaderApplyHold {
	t.Helper()
	hold := &leaderApplyHold{}
	wire.HoldAppliesForTest(func(id string, _ byte) { hold.park(id) })
	t.Cleanup(func() {
		hold.let()
		wire.HoldAppliesForTest(nil)
	})
	return hold
}

func (h *leaderApplyHold) park(id string) {
	h.mu.Lock()
	parked := h.release
	if id != h.node || parked == nil {
		h.mu.Unlock()
		return
	}
	h.mu.Unlock()
	<-parked
}

func (h *leaderApplyHold) arm(node string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.node, h.release = node, make(chan struct{})
}

func (h *leaderApplyHold) let() {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.release != nil {
		close(h.release)
		h.release = nil
	}
}

// TestBug1200AMemberAnswersFromTheCommittedUserTable: the leader's state machine is held after its
// term's barrier, and a user is created through a follower, which applies the change first. A
// session opened for that user on the leader, and on the follower, while the hold lasts is never
// answered from a user table that lacks the change: it waits and opens once the hold ends, or is
// refused with a refusal that asks for a retry (a leader that does not cover what the cluster
// committed grants no lease, so a member can find itself without a majority for a moment). Once the
// hold is over, a session opens on both.
func TestBug1200AMemberAnswersFromTheCommittedUserTable(t *testing.T) {
	hold := newLeaderApplyHold(t)
	tr, _ := threeMembers(t, 0)
	// Registered after the members' own cleanup, so it runs first: a held member cannot stop.
	t.Cleanup(hold.let)
	leader := tr.leader(30 * time.Second)
	follower := "node-b"
	if follower == leader {
		follower = "node-c"
	}
	// A session on each member takes the leader's read index, so the leader's term barrier has applied.
	tr.login(leader, "root", rootTestPassword, 30*time.Second)
	atFollower := tr.login(follower, "root", rootTestPassword, 30*time.Second)

	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	list, err := atFollower.ShowUsers(ctx)
	if err != nil {
		t.Fatalf("show users: %v", err)
	}
	hold.arm(leader)
	created := make(chan error, 1)
	go func() {
		_, err := atFollower.CreateUser(ctx, "ada", "ada-password-1", nil, list.DropSeq)
		created <- err
	}()
	for deadline := time.Now().Add(20 * time.Second); ; time.Sleep(5 * time.Millisecond) {
		if _, ok := tr.qs(follower).ringNode.Users().User("ada"); ok {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("PRECONDITION NOT REACHED: %s did not apply the user change within 20 s", follower)
		}
	}
	if _, ok := tr.qs(leader).ringNode.Users().User("ada"); ok {
		t.Fatalf("PRECONDITION NOT REACHED: the held leader %s applied the user change", leader)
	}

	sessions := map[string]chan error{leader: make(chan error, 1), follower: make(chan error, 1)}
	for id, answered := range sessions {
		go func() {
			client, err := tr.dial(id, "ada", "ada-password-1")
			if err == nil {
				_ = client.Close() // the session itself is not under test, only that it opened
			}
			answered <- err
		}()
	}
	// sleep-lint:allow the hold lasts a fixed part of the session's 3 s bound, the schedule under test
	time.Sleep(500 * time.Millisecond)
	hold.let()
	for id, answered := range sessions {
		if err := <-answered; err != nil && !strings.Contains(err.Error(), "cannot see a majority") {
			t.Errorf("a session on %s for a user the cluster created before it, with the leader's apply held for 500 ms, was refused without a retry: %v", id, err)
		}
	}
	if err := <-created; err != nil {
		t.Fatalf("the user change: %v", err)
	}
	for id := range sessions {
		tr.login(id, "ada", "ada-password-1", 30*time.Second)
	}
}
