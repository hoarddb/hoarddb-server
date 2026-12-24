package wire

import "time"

// ReplicationStats is what a node reports of its replication to /metrics: three numbers and
// no per-pair detail, so no slot, database, entity or peer can become a label.
type ReplicationStats struct {
	// Shipping counts the pairs this node has queued a write for and is still shipping to
	// their copies. A pair it holds but has written nothing to is not one of them.
	Shipping int
	// CatchingUp counts the catch-ups this node is running, one per pair.
	CatchingUp int
	// Behind counts the shipping pairs one of whose copies has not acknowledged the pair's
	// newest queued position: the copy answered not-applied or refused, or its ack is older.
	Behind int
	// WaitingForDownMember counts the pairs this node owns waiting for an owed down
	// member.
	WaitingForDownMember int
	// WorstCatchUpSeconds is the age of the oldest running catch-up in seconds, 0 when none runs.
	WorstCatchUpSeconds float64
}

// Stats counts the replicator's pairs and their copies in one pass under its lock: O(pairs x
// copies), the shape of the reconciler's state counts, and nothing per bucket.
func (r *Replicator) Stats() ReplicationStats {
	r.mu.Lock()
	defer r.mu.Unlock()
	stats := ReplicationStats{Shipping: len(r.pairs), CatchingUp: len(r.catching)}
	now := time.Now()
	for _, flight := range r.catching {
		// A flight with no start time (never stored by claimCatchUp) has no age to report.
		if age := now.Sub(flight.startedAt).Seconds(); !flight.startedAt.IsZero() && age > stats.WorstCatchUpSeconds {
			stats.WorstCatchUpSeconds = age
		}
	}
	for _, ps := range r.pairs {
		if ps.behindLocked() {
			stats.Behind++
		}
	}
	return stats
}

// behindLocked reports whether some copy of the pair has not acknowledged the pair's newest
// queued position. r.mu is held.
func (ps *pairSend) behindLocked() bool {
	for _, st := range ps.peers {
		if !st.holds || st.acked.Less(ps.lastPos) {
			return true
		}
	}
	return false
}

// ReplicationStats is the node's replication for /metrics: the zero value when the node has no
// cluster or its replicator is not built yet.
func (n *Node) ReplicationStats() ReplicationStats {
	if n.cl == nil || n.cl.repl == nil {
		return ReplicationStats{}
	}
	stats := n.cl.repl.Stats()
	if n.handoff != nil {
		waiting, _, _ := n.handoff.WaitingForDownMember()
		stats.WaitingForDownMember = int(waiting)
	}
	return stats
}
