package wire

import (
	"context"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// BUG-1170: a write answered Held whose barrier ends before HoldWrite runs is ordered on a retry
// in the same call, not refused with the stale answer.

// TestWriteRetriesWhenTheBarrierEndedBeforeHoldWrite ends the barrier between the write's Held
// answer (which carried the barrier's own, now stale, non-empty cause) and its HoldWrite.
func TestWriteRetriesWhenTheBarrierEndedBeforeHoldWrite(t *testing.T) {
	rig := newBug0988Rig(t)
	hookRuns := 0
	rig.sender.node.beforeHoldWrite = func() {
		hookRuns++
		if hookRuns == 1 {
			if cause := rig.node.h.HoldCause(rig.slot, testDB); cause == "" {
				t.Error("the barrier was open at the Held answer, so its cause should name it")
			}
			rig.endBarrier()
		}
	}
	got := rig.result(rig.start(context.Background(), "w1", 1, 0))
	if got.err != nil || got.answer.Held {
		t.Fatalf("a write whose barrier ended before HoldWrite: answer %+v, err %v; want it ordered on the retry", got.answer, got.err)
	}
	if !rig.hasDocument("w1") {
		t.Fatal("the write was answered but its document is missing")
	}
}

// TestAReplayHeldWriteIsRefusedAtOnceWithoutLooping: a pair held by a boot replay has no Handoff
// hold, and nothing in the call ends it, so the Held answer returns at once and the write is not
// sent again.
func TestAReplayHeldWriteIsRefusedAtOnceWithoutLooping(t *testing.T) {
	rig := newBug0988Rig(t)
	rig.endBarrier()
	rig.node.pairs.With(rig.slot, testDB, func(p *cluster.Pair) { p.Flags |= flagReplayNeeded | flagBootReplay })
	hookRuns := 0
	rig.sender.node.beforeHoldWrite = func() { hookRuns++ }
	got := rig.result(rig.start(context.Background(), "w2", 2, 0))
	if got.err != nil || !got.answer.Held || got.answer.HoldCause != bootReplayHoldCause {
		t.Fatalf("a write to a boot-replay pair: answer %+v, err %v; want Held with the boot-replay cause", got.answer, got.err)
	}
	if hookRuns != 1 || got.took > 2*time.Second {
		t.Fatalf("the write went around %d times in %s; want one pass and an immediate refusal", hookRuns, got.took)
	}
}
