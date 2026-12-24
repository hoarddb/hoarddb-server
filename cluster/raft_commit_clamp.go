package cluster

import (
	"fmt"
	"sync"
	"time"

	hraft "github.com/hashicorp/raft"
)

// clampedTransport is the library's network transport with one change on the receiving side: an
// AppendEntries request never commits past the last entry it vouches for.
//
// Raft's rule is commit = min(leaderCommit, index of the last NEW entry). The library
// (raft.go, appendEntries) uses min(leaderCommit, its own last log index) instead, so a request
// whose entries are empty or already held, sent by a leader whose commit index moved after the
// replicator chose what to send (a leader that is the only voter commits alone), commits whatever
// uncommitted tail the follower holds from an older term. The FSM then applies a command no
// leader committed, and BUG-1098 saw the node record a divergence for it. Clamping to
// PrevLogEntry + len(Entries) restores the rule: the entries the request vouches for are the
// only ones it may commit, and the next request, which carries the leader's real entry at the
// tail's index, replaces the stale one.
//
// On the sending side it refuses to hand the library an AppendEntries answer older than
// answerBound (BUG-1137): see AppendEntries.
type clampedTransport struct {
	*hraft.NetworkTransport
	// answerBound is the greatest age at which an AppendEntries answer is counted: this node's
	// effective HeartbeatTimeout.
	answerBound time.Duration
	// answers records when each peer last gave a counted answer: Raft.VerifyLeader reads it to
	// count voters only (BUG-1202).
	answers answerLedger
	rpcs    chan hraft.RPC
	stop    chan struct{}
	once    sync.Once
	done    sync.WaitGroup
}

// newClampedTransport wraps inner and starts the goroutine that forwards its requests; Close
// stops it. An AppendEntries answer older than answerBound is returned as an error.
func newClampedTransport(inner *hraft.NetworkTransport, answerBound time.Duration) *clampedTransport {
	t := &clampedTransport{NetworkTransport: inner, answerBound: answerBound, rpcs: make(chan hraft.RPC), stop: make(chan struct{})}
	t.done.Add(1)
	go t.forward()
	return t
}

// AppendEntries sends the request and returns its answer only when it arrived within answerBound
// of the call. The library's VerifyLeader counts any answer that arrives after it was called, and
// the transport's own deadline is 10 s, so without this an answer to a request a follower handled
// long ago could confirm a leader that follower has since stopped following: the lease fence holds
// only for answers younger than the smallest follower heartbeat timeout plus heartbeat_ms, and a
// read index only for those younger than the heartbeat timeout. The library counts an answer only
// when the call returns no error, and its heartbeat goes through this method too.
//
// The clock starts before the connection is taken, so the age measured is at least the answer's
// true age. A discarded answer was read whole, so its connection goes back to the pool. A
// discarded answer may carry a newer term; the next request brings it again, which is enough.
// The inner error is returned as it is: the library logs it and backs off, and reads nothing else.
func (t *clampedTransport) AppendEntries(id hraft.ServerID, target hraft.ServerAddress, args *hraft.AppendEntriesRequest, resp *hraft.AppendEntriesResponse) error {
	sent := time.Now()
	if err := t.NetworkTransport.AppendEntries(id, target, args, resp); err != nil {
		return err
	}
	if age := time.Since(sent); age > t.answerBound {
		return fmt.Errorf("the AppendEntries answer from raft peer %s (%s) arrived %v after the call, older than the bound %v (this node's raft heartbeat timeout); it is not counted and the request is sent again",
			id, target, age.Round(time.Millisecond), t.answerBound)
	}
	// A peer at a newer term follows another leader, or will: its answer confirms nobody. One that
	// refuses only the log position, at this term, still follows this leader and is counted.
	if resp.Term <= args.Term {
		t.answers.record(id, sent)
	}
	return nil
}

// Consumer is the channel the library reads its requests from.
func (t *clampedTransport) Consumer() <-chan hraft.RPC { return t.rpcs }

// Close stops the forwarder, then closes the wrapped transport.
func (t *clampedTransport) Close() error {
	t.once.Do(func() { close(t.stop) })
	err := t.NetworkTransport.Close()
	t.done.Wait()
	return err
}

func (t *clampedTransport) forward() {
	defer t.done.Done()
	inner := t.NetworkTransport.Consumer()
	for {
		select {
		case rpc := <-inner:
			if request, ok := rpc.Command.(*hraft.AppendEntriesRequest); ok {
				clampLeaderCommit(request)
			}
			select {
			case t.rpcs <- rpc:
			case <-t.stop:
				return
			}
		case <-t.stop:
			return
		}
	}
}

// clampLeaderCommit lowers the request's leader commit index to the last index the request
// vouches for.
func clampLeaderCommit(request *hraft.AppendEntriesRequest) {
	vouched := request.PrevLogEntry + uint64(len(request.Entries))
	if request.LeaderCommitIndex > vouched {
		request.LeaderCommitIndex = vouched
	}
}
