package cluster

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	hraft "github.com/hashicorp/raft"
)

// TestANewLeadersReadIndexCoversWhatItsPredecessorCommitted (login spec §17 item 1): a leader
// whose FSM has not applied what the leader before it committed does not answer a read index from
// that older state; it waits until its FSM holds every entry committed before its term. Here n2's
// FSM is held while n1 commits a create, and leadership then moves to n2. Break: let ReadIndex skip
// the term's barrier (VerifyLeader alone); red (n2 answers the state_seq from before the create).
func TestANewLeadersReadIndexCoversWhatItsPredecessorCommitted(t *testing.T) {
	// The seat is the dialable address, so n2 can ask n1 for a vote.
	first := quickRaft(t, t.TempDir(), "n1")
	first.DataAddr = first.Listener.Addr().String()
	leader := openOrFail(t, first)
	var held atomic.Bool
	release := make(chan struct{})
	var releaseOnce sync.Once
	letGo := func() { releaseOnce.Do(func() { held.Store(false); close(release) }) }
	cfg := quickRaft(t, t.TempDir(), "n2")
	cfg.Bootstrap = false
	cfg.ApplyGate = func(byte) {
		if held.Load() {
			<-release
		}
	}
	second := openOrFail(t, cfg)
	// Registered after the open, so it runs before n2's Close, which a held FSM would hold.
	t.Cleanup(letGo)
	if _, err := leader.Join(JoinRequest{
		Member:     Member{ID: "n2", PublicKey: trustPublic("n2"), Incarnation: 1, DataAddr: cfg.Listener.Addr().String()},
		RaftAddr:   cfg.Listener.Addr().String(),
		PlacingSet: make([]byte, 1024),
	}); err != nil {
		t.Fatalf("join: %v", err)
	}
	if _, err := leader.Promote("n2"); err != nil {
		t.Fatalf("promote: %v", err)
	}

	held.Store(true)
	created := createDatabase(t, leader, "app", 1)
	if got := second.StateSeq(); got >= created.StateSeq {
		t.Fatalf("n2 applied state_seq %d with its FSM held; the test needs it behind %d", got, created.StateSeq)
	}
	// The library's transfer can answer a timeout or "not the leader" after it worked (BUG-0820):
	// ask while n1 leads, and judge only by n2 leading.
	deadline := time.Now().Add(20 * time.Second)
	for !second.IsLeader() {
		if time.Now().After(deadline) {
			t.Fatal("n2 did not become the leader")
		}
		if leader.IsLeader() {
			// Any refusal is "look again": the loop's deadline is the judge.
			_ = leader.raft.LeadershipTransferToServer("n2", hraft.ServerAddress(cfg.Listener.Addr().String())).Error()
		}
		time.Sleep(20 * time.Millisecond)
	}
	go func() {
		time.Sleep(300 * time.Millisecond)
		letGo()
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	seq, err := second.ReadIndex(ctx)
	if err != nil {
		t.Fatalf("the new leader's read index: %v", err)
	}
	if seq < created.StateSeq {
		t.Fatalf("the new leader answered read index %d, below the create its predecessor committed at %d", seq, created.StateSeq)
	}
}

// TestCloseDoesNotWaitOnATermBarrierTheLibraryNeverAnswers (BUG-1172): a captured hang showed the
// library shut down while a term barrier's future stayed unanswered, and Close waited on that
// barrier's goroutine forever. Here the Barrier call is substituted by one nobody ever answers.
// Break: make runTermBarrier wait on the call alone again; red (Close does not return).
func TestCloseDoesNotWaitOnATermBarrierTheLibraryNeverAnswers(t *testing.T) {
	node := openOrFail(t, quickRaft(t, t.TempDir(), "n1"))
	unanswered := make(chan struct{})
	t.Cleanup(func() { close(unanswered) })
	started := make(chan struct{})
	node.barrierCall = func(time.Duration) error {
		close(started)
		<-unanswered
		return nil
	}
	if _, done := node.termBarrier(); done == nil {
		t.Fatal("the term's barrier was already applied; the test needs one in flight")
	}
	<-started

	closed := make(chan error, 1)
	go func() { closed <- node.Close() }()
	select {
	case <-closed:
	case <-time.After(10 * time.Second):
		t.Fatal("Close did not return within 10s while a term barrier's future was never answered")
	}
}
