package cluster

import (
	"io"
	"testing"
	"time"

	hraft "github.com/hashicorp/raft"
)

// TestAnEmptyAppendEntriesNeverCommitsTheFollowersUncommittedTail is BUG-1098. A restarted
// follower holds an uncommitted command from an older term at the end of its log. The library
// commits min(LeaderCommit, its own last index), not the last index the leader's request
// vouches for, so one AppendEntries that carries no entries but a leader commit past the
// follower's matching prefix commits the stale command: the FSM applies it, refuses it (it was
// stamped for a state the follower had not rebuilt yet) and the node records a divergence,
// although the next leader entry would have replaced it. A single-voter leader commits its own
// barrier at once, so under load the leader's replicator can send exactly that request first.
// The test sends it by hand, which makes the window deterministic. Break: drop the clamp in
// clampedTransport.
func TestAnEmptyAppendEntriesNeverCommitsTheFollowersUncommittedTail(t *testing.T) {
	leader := openOrFail(t, quickRaft(t, t.TempDir(), "n1"))
	follower, fcfg := joinSecond(t, leader)
	addr := fcfg.Listener.Addr().String()
	createDatabase(t, leader, "d0", 1)
	deadline := time.Now().Add(5 * time.Second)
	for lastLogIndex(t, follower) < lastLogIndex(t, leader) && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	time.Sleep(200 * time.Millisecond)
	dir := follower.cfg.Dir
	if err := follower.Close(); err != nil {
		t.Fatal(err)
	}
	matched := lastLogIndex(t, leader)
	var matchedEntry hraft.Log
	if err := leader.store.GetLog(matched, &matchedEntry); err != nil {
		t.Fatal(err)
	}
	injectTail(t, dir, 1, uint64(leader.State().StateSeq))
	re := restartOnAddr(t, dir, "n2", addr)

	trans := hraft.NewNetworkTransport(&dialOnly{layer: leader.stream, done: make(chan struct{})}, 2, 2*time.Second, io.Discard)
	defer func() { _ = trans.Close() }()
	var response hraft.AppendEntriesResponse
	err := trans.AppendEntries("n2", hraft.ServerAddress(addr), &hraft.AppendEntriesRequest{
		RPCHeader:         hraft.RPCHeader{ProtocolVersion: hraft.ProtocolVersionMax, ID: []byte("n1"), Addr: []byte(leader.stream.Addr().String())},
		Term:              termOf(leader),
		PrevLogEntry:      matched,
		PrevLogTerm:       matchedEntry.Term,
		LeaderCommitIndex: matched + 1,
	}, &response)
	if err != nil {
		t.Fatalf("append entries: %v", err)
	}
	if !response.Success {
		t.Fatalf("the follower refused the request: %+v", response)
	}
	// The library queues the commit to the FSM before it answers, and AppliedIndex moves at the
	// queueing, so this needs no wait.
	if handed := re.raft.AppliedIndex(); handed > matched {
		t.Fatalf("the follower handed index %d to its FSM; the request vouches for %d only", handed, matched)
	}
	if record, diverged := re.Divergence(); diverged {
		t.Fatalf("the follower diverged: %+v", record)
	}
}
