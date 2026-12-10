package cluster

import (
	"sync"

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
type clampedTransport struct {
	*hraft.NetworkTransport
	rpcs chan hraft.RPC
	stop chan struct{}
	once sync.Once
	done sync.WaitGroup
}

// newClampedTransport wraps inner and starts the goroutine that forwards its requests; Close
// stops it.
func newClampedTransport(inner *hraft.NetworkTransport) *clampedTransport {
	t := &clampedTransport{NetworkTransport: inner, rpcs: make(chan hraft.RPC), stop: make(chan struct{})}
	t.done.Add(1)
	go t.forward()
	return t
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
