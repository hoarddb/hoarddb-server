package wire

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// bug1295State is committed state seq: its epoch, like its state_seq, is seq, so a view names the
// state it was built from.
func bug1295State(seq int64) *cluster.ClusterState {
	return &cluster.ClusterState{Epoch: seq, StateSeq: seq, Members: u30iMembers("n1")}
}

// bug1295HeldSource hands out the state it held when State was called, but holds the first
// caller back until release is closed, as a goroutine descheduled after its read is.
type bug1295HeldSource struct {
	lazyTopologySource
	armed         atomic.Bool
	read, release chan struct{}
}

func (s *bug1295HeldSource) State() cluster.ClusterState {
	state := s.lazyTopologySource.State()
	if s.armed.CompareAndSwap(true, false) {
		close(s.read)
		<-s.release
	}
	return state
}

// TestBug1295ASlowRefreshDoesNotReplaceANewerView: a Refresh that read state 2 and was held up must
// not store it over the view of state 3. When it does so between the other's store of the view and of
// the sequence, view 2 stays under sequence 3 and no reader rebuilds it until the next commit; that
// gap is too narrow to hit in a test, and the overwrite is what it needs.
func TestBug1295ASlowRefreshDoesNotReplaceANewerView(t *testing.T) {
	source := &bug1295HeldSource{read: make(chan struct{}), release: make(chan struct{})}
	source.state.Store(bug1295State(1))
	topology := NewClusterTopology("n1", source)

	source.state.Store(bug1295State(2))
	source.armed.Store(true)
	var running sync.WaitGroup
	running.Go(func() { topology.Refresh() })
	<-source.read
	source.state.Store(bug1295State(3))
	newer := make(chan struct{})
	running.Go(func() {
		topology.Refresh()
		close(newer)
	})
	select {
	case <-newer: // the two ran at once
	case <-time.After(100 * time.Millisecond): // the newer one waits for the older
	}
	close(source.release)
	running.Wait()
	// The stored view, not current(): a reader would rebuild it and hide the overwrite.
	if got := topology.view.Load().seq; got != 3 {
		t.Fatalf("the topology holds the view of state %d after a refresh of state 3 returned", got)
	}
}
