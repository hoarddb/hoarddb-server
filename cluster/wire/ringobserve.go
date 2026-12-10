package wire

import "github.com/hoarddb/hoarddb-server/cluster"

// This file holds the hooks the ring handler reports operations through, one nil check each so
// a node with no metrics pays a branch and no caller has to care whether anything listens.

// observeRingClass tells the class hook about one ring operation this node's handler is about
// to admit. Every ring path — a lone keyed request, each operation of a RING_BATCH, each key
// of a RING_GET_MANY — reaches admitIn, so one call there counts each of them once. It is
// called before authorization, so a refused operation is counted as the operation it was; it
// names no bucket or database, and it must not block.
func (n *Node) observeRingClass(class RingClass) {
	if n.cfg.ClassObserved != nil {
		n.cfg.ClassObserved(class)
	}
}

// observeRingRefusal tells the refusal hook about one refusal the handler answers, with the
// code it answers: the refusal a lone frame becomes, one refused operation inside a batch or a
// get-many reply, or UNAVAILABLE for a reply that could not be encoded. Count what the client
// is told, so a code the counter cannot name never appears. It names no bucket or database,
// and it must not block.
func (n *Node) observeRingRefusal(code cluster.Code) {
	if n.cfg.RefusalObserved != nil {
		n.cfg.RefusalObserved(code)
	}
}
