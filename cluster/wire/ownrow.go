package wire

import (
	"sync/atomic"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// ownRowWatch keeps ownChangeSeq for the activation rule: the state_seq of the latest applied state
// in which this node's own row went from serving (active or leaving) to not serving, or back. A
// renewal round whose lease settings predate it renews nothing, because those settings were read
// for a node in the other condition.
//
// observe runs only on the FSM goroutine (clusterParts.onApply), so prevSeq, prevServing and seen
// need no lock; changeSeq is read by the renewer.
type ownRowWatch struct {
	self        string
	changeSeq   atomic.Int64
	prevSeq     int64
	prevServing bool
	seen        bool
}

// observe notes one applied state. A refused command leaves state_seq where it was and is skipped.
// The first state seen, a restored snapshot and any jump in state_seq count as a change: the states
// in between were not seen, so this node cannot tell whether its row moved in them. A change of
// another member's row or of the databases never counts.
func (w *ownRowWatch) observe(state cluster.ClusterState) {
	if w.seen && state.StateSeq == w.prevSeq {
		return
	}
	serving := rowServing(state, w.self)
	if !w.seen || state.StateSeq != w.prevSeq+1 || serving != w.prevServing {
		w.changeSeq.Store(state.StateSeq)
	}
	w.seen, w.prevSeq, w.prevServing = true, state.StateSeq, serving
}
