package cluster

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	hraft "github.com/hashicorp/raft"
)

// TestANewLeadersReadIndexCoversWhatItsPredecessorCommitted: a leader whose FSM has not applied
// what the leader before it committed does not answer a read index from that older state; it waits
// until its FSM holds every entry committed before its term. Here n2's FSM is held while n1 commits
// a create, and leadership then moves to n2. Break: let ReadIndex skip the term's barrier
// (VerifyLeader alone); red (n2 answers the state_seq from before the create).
func TestANewLeadersReadIndexCoversWhatItsPredecessorCommitted(t *testing.T) {
	// The seat is the dialable address, so n2 can ask n1 for a vote. Two voters on quickRaft's 50 ms
	// lose the leader to one late heartbeat on a loaded host (as heldLeaderWithFollower).
	first := slowerRaft(quickRaft(t, t.TempDir(), "n1"))
	first.DataAddr = first.Listener.Addr().String()
	leader := openOrFail(t, first)
	awaitLeader(t, leader)
	var held atomic.Bool
	release := make(chan struct{})
	var releaseOnce sync.Once
	letGo := func() { releaseOnce.Do(func() { held.Store(false); close(release) }) }
	cfg := slowerRaft(quickRaft(t, t.TempDir(), "n2"))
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

// applyHold is a test's hold on one node's FSM: while held, Apply waits at the gate.
type applyHold struct {
	held    atomic.Bool
	mu      sync.Mutex
	release chan struct{}
}

func newApplyHold() *applyHold { return &applyHold{release: make(chan struct{})} }

// gate is the node's RaftConfig.ApplyGate.
func (h *applyHold) gate(byte) {
	if !h.held.Load() {
		return
	}
	h.mu.Lock()
	release := h.release
	h.mu.Unlock()
	<-release
}

func (h *applyHold) hold() { h.held.Store(true) }

// let ends the hold; it is safe to call twice.
func (h *applyHold) let() {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.held.Swap(false) {
		close(h.release)
		h.release = make(chan struct{})
	}
}

// heldLeaderWithFollower opens n1, which leads and whose FSM the returned hold can stop, and n2, a
// promoted voter that applies freely.
//
// Both run on heldPairTimeout, not quickRaft's 50 ms: with two voters one late heartbeat on a
// loaded host loses the leader, in the setup or after the release (BUG-1200).
func heldLeaderWithFollower(t *testing.T) (leader, follower *Raft, hold *applyHold) {
	t.Helper()
	hold = newApplyHold()
	first := slowerRaft(quickRaft(t, t.TempDir(), "n1"))
	first.DataAddr = first.Listener.Addr().String()
	first.ApplyGate = hold.gate
	leader = openOrFail(t, first)
	// Registered after the open, so it runs before n1's Close, which a held FSM would hold.
	t.Cleanup(hold.let)
	awaitLeader(t, leader)
	cfg := slowerRaft(quickRaft(t, t.TempDir(), "n2"))
	cfg.Bootstrap = false
	follower = openOrFail(t, cfg)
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
	return leader, follower, hold
}

// heldPairTimeout is the heartbeat, election and leader lease timeout of heldLeaderWithFollower.
const heldPairTimeout = time.Second

// slowerRaft is cfg on heldPairTimeout.
func slowerRaft(cfg RaftConfig) RaftConfig {
	cfg.HeartbeatTimeout, cfg.ElectionTimeout, cfg.LeaderLease = heldPairTimeout, heldPairTimeout, heldPairTimeout
	return cfg
}

// proposeBehindTheHold proposes a create of name on leader from a goroutine (the proposer is
// answered only once the held FSM applies it) and returns its outcome's channel.
func proposeBehindTheHold(leader *Raft, name string, id int64) <-chan error {
	proposed := make(chan error, 1)
	base := uint64(leader.State().StateSeq)
	go func() {
		_, err := leader.Propose(Command{Version: CommandVersion, Kind: CommandCreateDatabase, BaseSeq: base, Body: fsmCreateDatabaseBody(name, id, 1)})
		proposed <- err
	}()
	return proposed
}

// TestReadIndexCoversWhatAFollowerApplied: the leader commits an entry and hands it to its FSM
// after the commit index moved, so a follower can apply it first. A read index taken then must not
// answer from the leader's older state: ReadIndexIfApplied refuses, ReadIndex waits, and once the
// leader applies, both answer at least what the follower applied. Break: drop the cover check from
// confirmReadIndex; red (n1 answers the state_seq from before the create).
func TestReadIndexCoversWhatAFollowerApplied(t *testing.T) {
	leader, follower, hold := heldLeaderWithFollower(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if _, err := leader.ReadIndex(ctx); err != nil {
		t.Fatalf("the settled leader's read index: %v", err)
	}
	// The leader's applied state_seq, not n2's: n2 may still be applying entries from before the hold.
	before := leader.StateSeq()
	hold.hold()
	proposed := proposeBehindTheHold(leader, "app", 1)
	deadline := time.Now().Add(10 * time.Second)
	for follower.StateSeq() <= before {
		if time.Now().After(deadline) {
			t.Fatalf("PRECONDITION NOT REACHED: n2 did not apply the create within 10 s (state_seq %d)", follower.StateSeq())
		}
		time.Sleep(2 * time.Millisecond)
	}
	followerSeq := follower.StateSeq()
	if got := leader.StateSeq(); got >= followerSeq {
		t.Fatalf("PRECONDITION NOT REACHED: the held leader applied state_seq %d, not behind n2's %d", got, followerSeq)
	}
	if seq, err := leader.ReadIndexIfApplied(); err == nil {
		t.Fatalf("ReadIndexIfApplied answered %d while n2 had applied %d", seq, followerSeq)
	}
	if leader.LeaderStateApplied() {
		t.Fatalf("LeaderStateApplied is true while n2 had applied %d and the leader %d", followerSeq, leader.StateSeq())
	}
	short, cancelShort := context.WithTimeout(ctx, 300*time.Millisecond)
	seq, err := leader.ReadIndex(short)
	cancelShort()
	if err == nil {
		t.Fatalf("ReadIndex answered %d while n2 had applied %d", seq, followerSeq)
	}
	hold.let()
	if err := <-proposed; err != nil {
		t.Fatalf("the create: %v", err)
	}
	if seq, err := leader.ReadIndex(ctx); err != nil || seq < int64(followerSeq) {
		t.Fatalf("ReadIndex after the release: %d, %v; want at least %d", seq, err, followerSeq)
	}
	if seq, err := leader.ReadIndexIfApplied(); err != nil || seq < int64(followerSeq) {
		t.Fatalf("ReadIndexIfApplied after the release: %d, %v; want at least %d", seq, err, followerSeq)
	}
	if !leader.LeaderStateApplied() {
		t.Fatal("LeaderStateApplied is false once the leader applied what n2 had")
	}
}

// TestAReadIndexWaitEndsWhenLeadershipIsLost: a read index waiting for a held FSM to cover the
// commit index ends, with a refusal, once the node stops leading; it does not wait out its context.
// Break: drop the lost-leadership case from awaitCovers; red (the wait runs to the deadline).
func TestAReadIndexWaitEndsWhenLeadershipIsLost(t *testing.T) {
	leader, follower, hold := heldLeaderWithFollower(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	if _, err := leader.ReadIndex(ctx); err != nil {
		t.Fatalf("the settled leader's read index: %v", err)
	}
	// The leader's applied state_seq, not n2's: n2 may still be applying entries from before the hold.
	before := leader.StateSeq()
	hold.hold()
	proposeBehindTheHold(leader, "app", 1)
	deadline := time.Now().Add(10 * time.Second)
	for follower.StateSeq() <= before {
		if time.Now().After(deadline) {
			t.Fatalf("PRECONDITION NOT REACHED: n2 did not apply the create within 10 s (state_seq %d)", follower.StateSeq())
		}
		time.Sleep(2 * time.Millisecond)
	}
	type readAnswer struct {
		seq int64
		err error
	}
	answered := make(chan readAnswer, 1)
	go func() {
		seq, err := leader.ReadIndex(ctx)
		answered <- readAnswer{seq, err}
	}()
	select {
	case early := <-answered:
		t.Fatalf("PRECONDITION NOT REACHED: the read index did not wait for the held FSM: %d, %v", early.seq, early.err)
	case <-time.After(300 * time.Millisecond):
	}
	// With its only other voter gone, n1 loses its leader lease and steps down.
	if err := follower.Close(); err != nil {
		t.Fatalf("closing n2: %v", err)
	}
	select {
	case late := <-answered:
		if late.err == nil || errors.Is(late.err, context.DeadlineExceeded) {
			t.Fatalf("the waiting read index ended with %d, %v; want a refusal for lost leadership", late.seq, late.err)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("the read index kept waiting for 20 s after n1 lost its only other voter")
	}
}

// TestReadIndexOnAnIdleLeaderDoesNotWaitForNoops: the last entries of an idle leader's log are not
// commands (its term's no-op and barrier), so the FSM's position stays below the commit index for
// good. A read index compares against the last command at or below it and answers at once. Guard
// against comparing with the raw commit index, which would hang here.
func TestReadIndexOnAnIdleLeaderDoesNotWaitForNoops(t *testing.T) {
	r := openOrFail(t, quickRaft(t, t.TempDir(), "n1"))
	createDatabase(t, r, "app", 1)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := r.ReadIndex(ctx); err != nil {
		t.Fatalf("read index: %v", err)
	}
	commit := r.raft.CommitIndex()
	command, err := lastCommandAtOrBelow(r.store, commit)
	if err != nil || command >= commit {
		t.Fatalf("PRECONDITION NOT REACHED: the last command %d (%v) is not below the commit index %d", command, err, commit)
	}
	began := time.Now()
	quick, cancelQuick := context.WithTimeout(ctx, time.Second)
	defer cancelQuick()
	if seq, err := r.ReadIndex(quick); err != nil || seq != r.StateSeq() {
		t.Fatalf("an idle leader's read index: %d, %v after %v; want %d at once", seq, err, time.Since(began), r.StateSeq())
	}
	if seq, err := r.ReadIndexIfApplied(); err != nil || seq != r.StateSeq() {
		t.Fatalf("an idle leader's ReadIndexIfApplied: %d, %v; want %d", seq, err, r.StateSeq())
	}
}

// TestReadIndexAfterARestartFromASnapshot: a node restarted from a snapshot with no command after
// it applies nothing, so its FSM's own applied index stays 0 while the retained log still holds the
// commands the snapshot covers. The restored snapshot counts as applied, so the read index answers.
// Guard against reading the FSM's applied index alone, which would hang here.
func TestReadIndexAfterARestartFromASnapshot(t *testing.T) {
	dir := t.TempDir()
	first := openOrFail(t, quickRaft(t, dir, "n1"))
	createDatabase(t, first, "app", 1)
	if err := first.TakeSnapshot(); err != nil {
		t.Fatalf("snapshot: %v", err)
	}
	want := first.StateSeq()
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	again := openOrFail(t, quickRaft(t, dir, "n1"))
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for !again.IsLeader() || again.StateSeq() != want {
		if ctx.Err() != nil {
			t.Fatalf("PRECONDITION NOT REACHED: n1 did not lead with state_seq %d after the restart", want)
		}
		time.Sleep(5 * time.Millisecond)
	}
	seq, err := again.ReadIndex(ctx)
	if err != nil || seq != want {
		t.Fatalf("the restarted leader's read index: %d, %v; want %d", seq, err, want)
	}
	target, err := lastCommandAtOrBelow(again.store, again.raft.CommitIndex())
	if err != nil || target == 0 || again.fsm.applied.Load() >= target {
		t.Fatalf("PRECONDITION NOT REACHED: no command entry above the FSM's own applied index %d survives below the snapshot (last command %d, %v)", again.fsm.applied.Load(), target, err)
	}
	if seq, err := again.ReadIndexIfApplied(); err != nil || seq != want {
		t.Fatalf("the restarted leader's ReadIndexIfApplied: %d, %v; want %d", seq, err, want)
	}
}

// TestADivergedLeaderGivesNoReadIndex: a diverged node applies nothing more and its state is
// frozen, so whatever its applied index says, it covers nothing. Break: drop the divergence check
// from covers; red (the diverged leader answers its frozen state_seq).
func TestADivergedLeaderGivesNoReadIndex(t *testing.T) {
	r := openOrFail(t, quickRaft(t, t.TempDir(), "n1"))
	createDatabase(t, r, "app", 1)
	if err := r.AppendWithoutDryRun(divergedRaw(t, Command{Version: CommandVersion, Kind: CommandCreateDatabase, BaseSeq: uint64(r.State().StateSeq), Body: fsmCreateDatabaseBody("app", 2, 1)})); err != nil {
		t.Fatal(err)
	}
	if !r.IsDiverged() || !r.IsLeader() {
		t.Fatalf("PRECONDITION NOT REACHED: diverged %v, leader %v", r.IsDiverged(), r.IsLeader())
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if seq, err := r.ReadIndex(ctx); err == nil {
		t.Fatalf("a diverged leader answered read index %d", seq)
	}
	if seq, err := r.ReadIndexIfApplied(); err == nil {
		t.Fatalf("a diverged leader answered ReadIndexIfApplied %d", seq)
	}
}

// TestADivergedNodeShowsNoAppliedProgress: a diverged FSM's applied index still moves with every
// entry it is handed, but its state is frozen, so the floor the renewer reads as progress is 0 and
// stays 0. Break: drop the divergence check from AppliedFloor; red.
func TestADivergedNodeShowsNoAppliedProgress(t *testing.T) {
	r := openOrFail(t, quickRaft(t, t.TempDir(), "n1"))
	createDatabase(t, r, "app", 1)
	if r.AppliedFloor() == 0 {
		t.Fatal("PRECONDITION NOT REACHED: a healthy leader that applied a command reports floor 0")
	}
	if err := r.AppendWithoutDryRun(divergedRaw(t, Command{Version: CommandVersion, Kind: CommandCreateDatabase, BaseSeq: uint64(r.State().StateSeq), Body: fsmCreateDatabaseBody("app", 2, 1)})); err != nil {
		t.Fatal(err)
	}
	if !r.IsDiverged() {
		t.Fatal("PRECONDITION NOT REACHED: not diverged")
	}
	if floor := r.AppliedFloor(); floor != 0 {
		t.Fatalf("a diverged node reports applied floor %d, want 0", floor)
	}
}

// TestCoversCommitFollowsTheApply: a leader whose FSM applied everything committed covers the commit
// index; one whose FSM is held below a committed command does not, until the hold ends (the renewer's
// the stall rule reads it). Break: make CoversCommit return true; red.
func TestCoversCommitFollowsTheApply(t *testing.T) {
	hold := newApplyHold()
	cfg := quickRaft(t, t.TempDir(), "n1")
	cfg.ApplyGate = hold.gate
	r := openOrFail(t, cfg)
	t.Cleanup(hold.let)
	createDatabase(t, r, "app", 1)
	if !r.CoversCommit() {
		t.Fatal("a leader that applied everything committed does not cover the commit index")
	}
	hold.hold()
	proposed := proposeBehindTheHold(r, "other", 2)
	deadline := time.Now().Add(30 * time.Second)
	for commit, _ := lastCommandAtOrBelow(r.store, r.raft.CommitIndex()); commit <= r.fsm.applied.Load(); commit, _ = lastCommandAtOrBelow(r.store, r.raft.CommitIndex()) {
		if time.Now().After(deadline) {
			t.Fatal("PRECONDITION NOT REACHED: the create never committed")
		}
		time.Sleep(2 * time.Millisecond)
	}
	if r.CoversCommit() {
		t.Fatal("a leader whose FSM is held below a committed command covers the commit index")
	}
	hold.let()
	for !r.CoversCommit() {
		if time.Now().After(deadline) {
			t.Fatal("the FSM covered nothing once the hold ended")
		}
		time.Sleep(2 * time.Millisecond)
	}
	if err := <-proposed; err != nil {
		t.Fatalf("the held create: %v", err)
	}
}

// TestAWaitingReadIndexEndsOnClose: a read index waiting for a held FSM returns once Close starts,
// although the library's shutdown itself waits for that FSM.
func TestAWaitingReadIndexEndsOnClose(t *testing.T) {
	hold := newApplyHold()
	cfg := quickRaft(t, t.TempDir(), "n1")
	cfg.ApplyGate = hold.gate
	r := openOrFail(t, cfg)
	t.Cleanup(hold.let)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if _, err := r.ReadIndex(ctx); err != nil {
		t.Fatalf("read index: %v", err)
	}
	hold.hold()
	proposeBehindTheHold(r, "app", 1)
	for commit, _ := lastCommandAtOrBelow(r.store, r.raft.CommitIndex()); commit <= r.fsm.applied.Load(); commit, _ = lastCommandAtOrBelow(r.store, r.raft.CommitIndex()) {
		if ctx.Err() != nil {
			t.Fatal("PRECONDITION NOT REACHED: the create never committed")
		}
		time.Sleep(2 * time.Millisecond)
	}
	answered := make(chan error, 1)
	go func() {
		_, err := r.ReadIndex(ctx)
		answered <- err
	}()
	select {
	case err := <-answered:
		t.Fatalf("the read index returned (%v) while the FSM was held below the commit index", err)
	case <-time.After(300 * time.Millisecond):
	}
	closed := make(chan error, 1)
	go func() { closed <- r.Close() }()
	select {
	case err := <-answered:
		if err == nil {
			t.Fatal("the read index answered once Close started")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the waiting read index did not end within 5 s of Close")
	}
	hold.let()
	<-closed
}
