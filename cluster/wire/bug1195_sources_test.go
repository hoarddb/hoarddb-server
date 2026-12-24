package wire

import (
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// horizonCall is one call of ReplicatorConfig.OnHorizon, with how many times the Seeder had been asked
// to reset the pair when it was made.
type horizonCall struct {
	slot        uint16
	db          uint64
	source      string
	resetsSoFar int
}

// horizonRecorder collects the OnHorizon calls of one replicator.
type horizonRecorder struct {
	mu    sync.Mutex
	calls []horizonCall
}

func (r *horizonRecorder) add(call horizonCall) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls = append(r.calls, call)
}

func (r *horizonRecorder) all() []horizonCall {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]horizonCall(nil), r.calls...)
}

// TestTheHorizonSourceMapLivesOnlyWhileThePairSeeds: the catch-up reports the member that answered
// LOG_BELOW_HORIZON, before it resets the pair; a divergent answer reports "" and so clears an earlier
// entry; the entry leaves when the pair is ready or when its seed is dropped; and a horizon answer
// before the node's seeding parts exist is a no-op, not a nil dereference (BUG-1195).
// [BREAK: call OnHorizon with the source on the divergent branch] [BREAK: skip the clear in dropLeft]
// [BREAK: drop the nil check in Node.noteHorizon]
func TestTheHorizonSourceMapLivesOnlyWhileThePairSeeds(t *testing.T) {
	t.Run("a horizon answer reports its source before the reset, a divergent one clears", func(t *testing.T) {
		var recorder horizonRecorder
		var copyNode *u32Node
		copyNode = newU32Node(t, "copy", func(cfg *ReplicatorConfig) {
			cfg.OnHorizon = func(slot uint16, db uint64, source string) {
				recorder.add(horizonCall{slot: slot, db: db, source: source, resetsSoFar: copyNode.seeds.count()})
			}
		})
		source := newU32Node(t, "source", nil)
		source.ownRun(u32Epoch, 5, 9) // 7:1 to 7:4 are gone
		copyNode.catchUpFrom(source, source)
		if err := copyNode.rep.CatchUp(context.Background(), u32Slot, u32DB, u32Pos(u32Epoch, 1), 1); !errors.Is(err, ErrResetAndSeed) {
			t.Fatalf("CatchUp answered %v, want ErrResetAndSeed", err)
		}
		want := horizonCall{slot: u32Slot, db: u32DB, source: "source", resetsSoFar: 0}
		if got := recorder.all(); len(got) != 1 || got[0] != want {
			t.Fatalf("after a horizon answer OnHorizon was called %+v, want %+v (the member that answered, before the reset)", got, want)
		}

		// A divergent answer: the copy holds a tail the source does not.
		var divergent horizonRecorder
		var tailNode *u32Node
		tailNode = newU32Node(t, "tail", func(cfg *ReplicatorConfig) {
			cfg.OnHorizon = func(slot uint16, db uint64, source string) {
				divergent.add(horizonCall{slot: slot, db: db, source: source, resetsSoFar: tailNode.seeds.count()})
			}
		})
		tailNode.committed.Store(8)
		for seq := uint64(1); seq <= 4; seq++ {
			tailNode.write(u32Frame(t, 8, u32Pos(8, seq), cluster.Position{}))
		}
		owner := newU32Node(t, "owner", nil)
		owner.committed.Store(8)
		owner.ownRun(8, 1, 3)
		tailNode.catchUpFrom(owner, owner)
		if err := tailNode.rep.CatchUp(context.Background(), u32Slot, u32DB, u32Pos(8, 5), 1); !errors.Is(err, ErrResetAndSeed) {
			t.Fatalf("CatchUp of a divergent tail answered %v, want ErrResetAndSeed", err)
		}
		if got := divergent.all(); len(got) != 1 || got[0].source != "" || got[0].resetsSoFar != 0 {
			t.Fatalf("after a divergent answer OnHorizon was called %+v, want one call with the empty source before the reset", got)
		}
	})

	t.Run("the node's map records, clears on a divergent answer, and ends when the pair is ready", func(t *testing.T) {
		node := s0OpenClusterNode(t, t.TempDir(), nil)
		parts := node.cl.seeding.Load()
		node.noteHorizon(7, 3, "stand-in")
		if got := parts.horizonSource(7, 3); got != "stand-in" {
			t.Fatalf("horizonSource = %q after a horizon answer, want the stand-in", got)
		}
		node.noteHorizon(7, 3, "")
		if got := parts.horizonSource(7, 3); got != "" {
			t.Fatalf("horizonSource = %q after a divergent answer, want none", got)
		}
		node.noteHorizon(7, 3, "stand-in")
		node.pairReady(7, 3)
		if got := parts.horizonSource(7, 3); got != "" {
			t.Fatalf("horizonSource = %q after the pair became ready, want none", got)
		}
	})

	t.Run("a dropped left seed ends the entry", func(t *testing.T) {
		l := newLeftSeed(t, t.TempDir())
		t.Cleanup(func() { _ = l.kv.Close() })
		var dropped atomic.Int64
		var droppedKey atomic.Value
		puller := NewPuller(PullerConfig{
			Self: testSelf, Recon: l.g.rec, KV: l.kv, Options: SeedOptions{RetryBackoff: 5 * time.Millisecond},
			Committed: func() uint64 { return l.epoch }, StateSeq: func() uint64 { return uint64(l.shrunk.StateSeq) },
			Sources: func(uint16, uint64) []string { return nil },
			OnDropLeft: func(slot uint16, db uint64) {
				droppedKey.Store(reconcileKey{slot, db})
				dropped.Add(1)
			},
		})
		parts := newSeedPartsFor(l.g.rec, l.shrunk, testSelf)
		parts.puller = puller
		if err := parts.queueLeftSeed(l.key); err != nil {
			t.Fatalf("queueLeftSeed: %v", err)
		}
		runPuller(t, puller, "the worker to drop the left seed", func() bool {
			_, held := l.g.rec.Record(l.slot, reconDB)
			return !held && puller.Pending() == 0
		})
		if dropped.Load() != 1 || droppedKey.Load() != l.key {
			t.Fatalf("OnDropLeft was called %d times for %v, want once for %v", dropped.Load(), droppedKey.Load(), l.key)
		}
	})

	t.Run("the node wires the puller's drop to the map", func(t *testing.T) {
		node := s0OpenClusterNode(t, t.TempDir(), nil)
		parts := node.cl.seeding.Load()
		node.noteHorizon(7, 3, "stand-in")
		if parts.puller.cfg.OnDropLeft == nil {
			t.Fatal("the node's puller has no OnDropLeft: a dropped left seed leaves its horizon entry")
		}
		parts.puller.cfg.OnDropLeft(7, 3)
		if got := parts.horizonSource(7, 3); got != "" {
			t.Fatalf("horizonSource = %q after the puller dropped the pair's left seed, want none", got)
		}
	})

	t.Run("a horizon answer before the seeding parts exist is a no-op", func(t *testing.T) {
		node := &Node{cl: &clusterParts{}}
		node.noteHorizon(7, 3, "stand-in")
	})
}

// TestSeedSourcesNameTheHorizonSourceOnlyWithNoCopy: a pair reset on the horizon is seeded from the
// member its catch-up chose, but only when the owner-and-copies list is empty, and only if that member
// is still a holder. With a copy or another owner listed the list is what it was (BUG-1195).
// [BREAK: return every holder] [BREAK: ignore Holders membership] [BREAK: use the entry with a copy present]
// [BREAK: require one copy] [BREAK: drop the owner when it is down]
func TestSeedSourcesNameTheHorizonSourceOnlyWithNoCopy(t *testing.T) {
	for _, tc := range []struct {
		name string
		view seedSourceView
		want []string
	}{
		{"a live copy and an entry: the copy only", seedSourceView{Self: "n2", Owner: "n2", OwnerKnown: true, Copies: []string{"n3"}, Holders: []string{"n1"}, HorizonSource: "n1"}, []string{"n3"}},
		{"one copy, owner self, entry a holder: that member", seedSourceView{Self: "n2", Owner: "n2", OwnerKnown: true, Holders: []string{"n1"}, HorizonSource: "n1"}, []string{"n1"}},
		{"entry no longer a holder: nothing", seedSourceView{Self: "n2", Owner: "n2", OwnerKnown: true, Holders: []string{"n3"}, HorizonSource: "n1"}, nil},
		{"two holders, entry the second: the second only", seedSourceView{Self: "n2", Owner: "n2", OwnerKnown: true, Holders: []string{"n1", "n3"}, HorizonSource: "n3"}, []string{"n3"}},
		{"owner self, the other copy down, entry a holder: that member", seedSourceView{Self: "n2", Owner: "n2", OwnerKnown: true, Copies: nil, Holders: []string{"n1"}, HorizonSource: "n1"}, []string{"n1"}},
		{"owner another member that is down: the owner only", seedSourceView{Self: "n2", Owner: "n3", OwnerKnown: true, Holders: []string{"n1"}, HorizonSource: "n1"}, []string{"n3"}},
		{"owner unknown, entry a holder: that member", seedSourceView{Self: "n2", Holders: []string{"n1"}, HorizonSource: "n1"}, []string{"n1"}},
		{"no entry: nothing", seedSourceView{Self: "n2", Owner: "n2", OwnerKnown: true, Holders: []string{"n1"}}, nil},
		{"entry is this node: nothing", seedSourceView{Self: "n2", Owner: "n2", OwnerKnown: true, Holders: []string{"n2"}, HorizonSource: "n2"}, nil},
		{"owner first, then the copies not already listed", seedSourceView{Self: "n2", Owner: "n1", OwnerKnown: true, Copies: []string{"n3", "n1"}}, []string{"n1", "n3"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := seedSourceList(tc.view)
			if !slices.Equal(got, tc.want) {
				t.Fatalf("seedSourceList(%+v) = %v, want %v", tc.view, got, tc.want)
			}
		})
	}
}
