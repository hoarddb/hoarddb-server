package wire

import "time"

// drainChunk is how many pairs one section of r.mu evaluates, so a scan over a large pair map never
// holds off the shipping path (dispatch, OnWriteAck, Enqueue) for the whole pass.
const drainChunk = 256

// Owed is what one pass over the pairs this node owns found lacking on their copies. It names no pair
// to a caller: it carries counts, and the list of lacking pairs only for the next, cheaper pass.
type Owed struct {
	// Pairs counts owned pairs with at least one current copy that lacks the pair's newest queued record.
	Pairs int
	// Waitable counts those pairs whose lacking copies can all still answer.
	Waitable int
	// PerCopy counts lacking pairs by copy id; its size is the copy count, never the pair count.
	PerCopy map[string]int
	// Unanswering counts, by copy id, the lacking pairs on a copy the breaker marked suspect.
	Unanswering map[string]int

	lacking []pairKey
}

// Candidates is the list of pairs the pass found lacking, for OwedPairsAmong.
func (o Owed) Candidates() []pairKey { return o.lacking }

// OwedPairs is one pass over every pair this node owns and has queued a record for: how many have a
// current copy that lacks the newest queued record. The pairs are the replicator's, never the
// buckets': the cost is O(slots x databases) and the pass allocates nothing per pair. The keys are
// copied under r.mu and evaluated in chunks. It is the stop's scan, never part of a write.
func (r *Replicator) OwedPairs(now time.Time) Owed {
	r.mu.Lock()
	keys := make([]pairKey, 0, len(r.pairs))
	for key := range r.pairs {
		keys = append(keys, key)
	}
	r.mu.Unlock()
	return r.scanOwed(now, keys, true)
}

// OwedPairsAmong is the same count over a candidate list from an earlier pass. It does not ask who
// owns a pair, so a pair the table moved away mid-drain still counts: the new owner may need this
// node's tail through a catch-up.
func (r *Replicator) OwedPairsAmong(now time.Time, candidates []pairKey) Owed {
	return r.scanOwed(now, candidates, false)
}

// owedScan carries one pass's state so the per-copy visitor is a single method value, not a closure
// built per pair.
type owedScan struct {
	r        *Replicator
	now      time.Time
	key      pairKey
	pair     *pairSend
	lacking  bool
	waitable bool
	out      *Owed
}

func (s *owedScan) visitCopy(peer string) {
	st := s.pair.peers[peer]
	if st != nil && st.holds && !st.acked.Less(s.pair.lastPos) {
		return
	}
	s.lacking = true
	s.out.PerCopy[peer]++
	// Only the breaker's mark says a copy cannot answer. A copy whose last send failed may have just
	// returned: the next send, a few hundred milliseconds later, is the one that tells, and a copy
	// that really is gone is marked after three failed sends.
	if s.r.suspectLocked(peer, s.now) {
		s.out.Unanswering[peer]++
		s.waitable = false
	}
}

func (r *Replicator) scanOwed(now time.Time, keys []pairKey, checkOwner bool) Owed {
	out := Owed{PerCopy: map[string]int{}, Unanswering: map[string]int{}}
	scan := &owedScan{r: r, now: now, out: &out}
	visit := scan.visitCopy
	for start := 0; start < len(keys); start += drainChunk {
		chunk := keys[start:min(start+drainChunk, len(keys))]
		r.mu.Lock()
		for _, key := range chunk {
			scan.key, scan.pair = key, r.pairs[key]
			if scan.pair == nil || scan.pair.lastPos.Zero() {
				continue
			}
			if checkOwner {
				if owner, known := r.cfg.Owner(key.slot, key.db); !known || owner != r.cfg.Self {
					continue
				}
			}
			scan.lacking, scan.waitable = false, true
			r.cfg.VisitCopies(key.slot, key.db, visit)
			if !scan.lacking {
				continue
			}
			out.Pairs++
			if scan.waitable {
				out.Waitable++
			}
			out.lacking = append(out.lacking, key)
		}
		r.mu.Unlock()
	}
	return out
}

// ReshipAwaiting sends again, without waiting for the ack deadline, every frame in flight to a copy
// for the listed pairs. A stopping node uses it once, a moment after it began: a frame sent in the
// first instants after a start can be lost to a connection that was not ready, and the deadline that
// resends it is 5 s, a large part of the drain's bound. A copy refuses a duplicate harmlessly, so
// the worst case is one frame twice per lacking pair.
func (r *Replicator) ReshipAwaiting(pairs []pairKey) {
	woke := false
	for start := 0; start < len(pairs); start += drainChunk {
		end := min(start+drainChunk, len(pairs))
		r.mu.Lock()
		for _, key := range pairs[start:end] {
			for rk, ps := range r.awaitingPeersLocked(key) {
				st := ps
				st.ackBy, st.behind, st.refused = time.Time{}, false, false
				rewindLocked(st, func() uint64 { return r.cfg.FloorCursor(rk.pair.slot, rk.pair.db) })
				delete(r.awaiting, rk)
				r.dirty[key] = struct{}{}
				woke = true
			}
		}
		r.mu.Unlock()
	}
	if woke {
		r.signal()
	}
}

// awaitingPeersLocked is the copies of key with frames in flight and nothing refused: the ones whose
// answer a lost frame would be holding up.
func (r *Replicator) awaitingPeersLocked(key pairKey) map[retryKey]*peerState {
	pair := r.pairs[key]
	if pair == nil {
		return nil
	}
	var found map[retryKey]*peerState
	for peer, st := range pair.peers {
		rk := retryKey{key, peer}
		if _, waiting := r.awaiting[rk]; !waiting || len(st.inflight) == 0 || !st.rearmAt.IsZero() {
			continue
		}
		if found == nil {
			found = make(map[retryKey]*peerState)
		}
		found[rk] = st
	}
	return found
}
