package wire

import (
	"math/rand"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// drainRig is a Replicator whose pairs a test sets directly: ownership by slot parity, and a
// copy set that leaves "c" out of every fifth slot (a copy committed down).
type drainRig struct {
	rep *Replicator
	now time.Time
}

func newDrainRig(t *testing.T) *drainRig {
	t.Helper()
	node := newU32Node(t, "owner", func(cfg *ReplicatorConfig) {
		cfg.Owner = func(slot uint16, _ uint64) (string, bool) {
			if slot%2 == 0 {
				return "owner", true
			}
			return "other", true
		}
		cfg.Copies = func(slot uint16, _ uint64) []string {
			if slot%5 == 0 {
				return []string{"a", "b"}
			}
			return []string{"a", "b", "c"}
		}
	})
	return &drainRig{rep: node.rep, now: time.Unix(1_700_000_000, 0)}
}

// pair sets the owner's newest queued position and returns the pair's send record.
func (rig *drainRig) pair(slot uint16, newest cluster.Position) *pairSend {
	rig.rep.mu.Lock()
	defer rig.rep.mu.Unlock()
	ps := rig.rep.pairLocked(pairKey{slot, 1})
	ps.lastPos = newest
	return ps
}

func (rig *drainRig) holds(slot uint16, peer string, acked cluster.Position) {
	rig.rep.mu.Lock()
	defer rig.rep.mu.Unlock()
	rig.rep.pairs[pairKey{slot, 1}].peers[peer] = &peerState{acked: acked, holds: true}
}

// TestOwedPairsEqualsABruteForceScan compares the scan with an independent count over random
// pair states.
func TestOwedPairsEqualsABruteForceScan(t *testing.T) {
	rig := newDrainRig(t)
	random := rand.New(rand.NewSource(42))
	peers := []string{"a", "b", "c"}
	suspect := map[string]bool{"b": true}
	rig.rep.mu.Lock()
	rig.rep.health["b"] = &peerHealth{until: rig.now.Add(time.Hour)}
	rig.rep.mu.Unlock()

	want := Owed{PerCopy: map[string]int{}, Unanswering: map[string]int{}}
	for slot := uint16(0); slot < 300; slot++ {
		newest := cluster.Position{Epoch: 1, Seq: uint64(random.Intn(4))} // zero Seq 0 is a pair never written
		ps := rig.pair(slot, newest)
		lacking := map[string]bool{}
		copiesNow := []string{"a", "b", "c"}
		if slot%5 == 0 {
			copiesNow = []string{"a", "b"}
		}
		for _, peer := range peers {
			switch random.Intn(3) {
			case 0: // acked the newest
				rig.holds(slot, peer, newest)
			case 1: // acked an older record
				rig.holds(slot, peer, cluster.Position{Epoch: 1, Seq: uint64(random.Intn(3))})
			case 2: // no send state
			}
			st := ps.peers[peer]
			if st != nil && random.Intn(4) == 0 {
				st.holds = false
			}
		}
		if slot%2 != 0 || newest.Zero() {
			continue
		}
		pairLacks, pairWaits := false, true
		for _, peer := range copiesNow {
			st := ps.peers[peer]
			if st != nil && st.holds && !st.acked.Less(newest) {
				continue
			}
			lacking[peer] = true
			pairLacks = true
			want.PerCopy[peer]++
			if suspect[peer] {
				want.Unanswering[peer]++
				pairWaits = false
			}
		}
		if pairLacks {
			want.Pairs++
			if pairWaits {
				want.Waitable++
			}
		}
	}
	got := rig.rep.OwedPairs(rig.now)
	if got.Pairs != want.Pairs || got.Waitable != want.Waitable {
		t.Fatalf("OwedPairs pairs %d waitable %d, brute force pairs %d waitable %d", got.Pairs, got.Waitable, want.Pairs, want.Waitable)
	}
	for _, peer := range peers {
		if got.PerCopy[peer] != want.PerCopy[peer] || got.Unanswering[peer] != want.Unanswering[peer] {
			t.Errorf("copy %s: lacking %d unanswering %d, brute force %d and %d", peer, got.PerCopy[peer], got.Unanswering[peer], want.PerCopy[peer], want.Unanswering[peer])
		}
	}
	if want.Pairs == 0 {
		t.Fatal("setup: the random states produced no owed pair, so the comparison proves nothing")
	}
}

// TestOwedPairsIgnoresPairsItShouldNotCount pins the three exclusions one at a time.
func TestOwedPairsIgnoresPairsItShouldNotCount(t *testing.T) {
	rig := newDrainRig(t)
	rig.pair(2, cluster.Position{})                  // never written
	rig.pair(3, cluster.Position{Epoch: 1, Seq: 5})  // owned by another node
	rig.pair(10, cluster.Position{Epoch: 1, Seq: 5}) // slot 10: "c" is committed down
	rig.holds(10, "a", cluster.Position{Epoch: 1, Seq: 5})
	rig.holds(10, "b", cluster.Position{Epoch: 1, Seq: 5})
	if got := rig.rep.OwedPairs(rig.now); got.Pairs != 0 {
		t.Fatalf("OwedPairs counted %d pairs, want 0 (zero position, another owner, a copy committed down)", got.Pairs)
	}
}

// TestOwedPairsCountsADirtyUndispatchedPair: a pair enqueued and dirty, in neither failed nor awaiting.
func TestOwedPairsCountsADirtyUndispatchedPair(t *testing.T) {
	rig := newDrainRig(t)
	rig.rep.Enqueue(4, 1, cluster.Position{Epoch: 1, Seq: 1}, cluster.Position{}, 1)
	rig.rep.mu.Lock()
	_, dirty := rig.rep.dirty[pairKey{4, 1}]
	rig.rep.mu.Unlock()
	if !dirty {
		t.Fatal("setup: the pair is not dirty")
	}
	if got := rig.rep.OwedPairs(rig.now); got.Pairs != 1 {
		t.Fatalf("OwedPairs counted %d pairs, want the one dirty pair", got.Pairs)
	}
}

// TestOwedPairsCountsACopyThatHasNoSendStateYet: a restarted owner has called Enqueue and has no
// peerState, so failed and awaiting are empty and the pair is still owed.
func TestOwedPairsCountsACopyThatHasNoSendStateYet(t *testing.T) {
	rig := newDrainRig(t)
	rig.rep.Enqueue(6, 1, cluster.Position{Epoch: 1, Seq: 9}, cluster.Position{}, 1)
	rig.rep.mu.Lock()
	setEmpty := len(rig.rep.failed) == 0 && len(rig.rep.awaiting) == 0 && len(rig.rep.pairs[pairKey{6, 1}].peers) == 0
	rig.rep.mu.Unlock()
	if !setEmpty {
		t.Fatal("setup: failed, awaiting or the pair's peers is not empty")
	}
	got := rig.rep.OwedPairs(rig.now)
	if got.Pairs != 1 || got.Waitable != 1 {
		t.Fatalf("OwedPairs pairs %d waitable %d, want 1 and 1", got.Pairs, got.Waitable)
	}
}

// TestOwedPairsAmongReevaluatesOnlyItsCandidates: the later polls look at the pairs the first pass
// found lacking, and a pair that left the owner's table mid-drain still counts.
func TestOwedPairsAmongReevaluatesOnlyItsCandidates(t *testing.T) {
	rig := newDrainRig(t)
	for slot := uint16(0); slot < 10; slot += 2 {
		rig.pair(slot, cluster.Position{Epoch: 1, Seq: 1})
	}
	first := rig.rep.OwedPairs(rig.now)
	if first.Pairs != 5 {
		t.Fatalf("first pass found %d pairs, want 5", first.Pairs)
	}
	candidates := first.Candidates()
	for _, peer := range []string{"a", "b", "c"} {
		rig.holds(0, peer, cluster.Position{Epoch: 1, Seq: 1})
	}
	again := rig.rep.OwedPairsAmong(rig.now, candidates)
	if again.Pairs != 4 {
		t.Fatalf("second poll found %d pairs, want 4 after slot 0 was acked", again.Pairs)
	}
}

// TestReshipAwaitingSendsAFrameInFlightAgainAtOnce: a copy owes an answer for a frame that may be lost,
// and the ack deadline is far away; the stop's reship rewinds it and queues the pair, and leaves a
// copy that refused (its own re-arm owns the wait) alone.
func TestReshipAwaitingSendsAFrameInFlightAgainAtOnce(t *testing.T) {
	rig := newDrainRig(t)
	rig.pair(2, cluster.Position{Epoch: 1, Seq: 3})
	rig.rep.mu.Lock()
	ps := rig.rep.pairs[pairKey{2, 1}]
	waiting := &peerState{inflight: []sentFrame{{}}, ackBy: rig.now.Add(time.Hour)}
	refused := &peerState{inflight: []sentFrame{{}}, ackBy: rig.now.Add(time.Hour), rearmAt: rig.now.Add(time.Hour)}
	ps.peers["a"], ps.peers["b"] = waiting, refused
	rig.rep.awaiting[retryKey{pairKey{2, 1}, "a"}] = struct{}{}
	rig.rep.awaiting[retryKey{pairKey{2, 1}, "b"}] = struct{}{}
	rig.rep.mu.Unlock()

	rig.rep.ReshipAwaiting([]pairKey{{2, 1}})

	rig.rep.mu.Lock()
	defer rig.rep.mu.Unlock()
	if _, still := rig.rep.awaiting[retryKey{pairKey{2, 1}, "a"}]; still || len(waiting.inflight) != 0 {
		t.Errorf("the copy with a frame in flight is still awaiting (%v) with %d frames in flight, want rewound", still, len(waiting.inflight))
	}
	if _, queued := rig.rep.dirty[pairKey{2, 1}]; !queued {
		t.Error("the pair was not queued to send again")
	}
	if _, still := rig.rep.awaiting[retryKey{pairKey{2, 1}, "b"}]; !still || len(refused.inflight) != 1 {
		t.Error("the copy that refused was rewound, want it left to its re-arm")
	}
}
