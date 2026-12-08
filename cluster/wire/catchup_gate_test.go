package wire

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/transport"
)

// BUG-0993: after a restart of every member, a slow owner's catch-ups stayed behind its probe for
// hours, because the queue counted every failed run as an owner that does not answer.

// gateRig is a queueRig whose pairs all belong to one owner, with the lane bound of the node's
// queue and a table of applied positions a run can move.
type gateRig struct {
	*queueRig
	applied map[pairKey]cluster.Position
}

func newGateRig(t *testing.T) *gateRig {
	t.Helper()
	rig := &gateRig{queueRig: newQueueRig(t), applied: map[pairKey]cluster.Position{}}
	rig.queue.cfg.PerOwner = catchUpPerOwner
	rig.owner = func(pairKey) string { return "slow" }
	rig.queue.cfg.Applied = func(key pairKey) cluster.Position {
		rig.mu.Lock()
		defer rig.mu.Unlock()
		return rig.applied[key]
	}
	return rig
}

// move advances the pair's applied position by one record, as a chunk applied by a run.
func (rig *gateRig) move(key pairKey) {
	rig.mu.Lock()
	defer rig.mu.Unlock()
	pos := rig.applied[key]
	rig.applied[key] = cluster.Position{Epoch: 7, Seq: pos.Seq + 1}
}

// handFresh offers n new pairs of the owner and returns how many one step hands at once, with
// the clock where it is: none when the owner is behind its probe.
func (rig *gateRig) handFresh(base uint16, n int) int {
	for slot := range uint16(n) {
		rig.queue.Offer(pairKey{base + slot, 3})
	}
	return rig.queue.Step()
}

// TestARunThatMadeProgressDoesNotGateItsOwner is BUG-0993: a run that applied records from its
// owner and then ran out of time (its run bound, on an owner slow to read its log after a restart)
// proves the owner answers. It must not put the owner's other pairs behind a probe, and it lifts
// a probe wait a silent spell opened.
// [BREAK: pass done instead of done-or-moved as the run's answer to finishedLocked]
func TestARunThatMadeProgressDoesNotGateItsOwner(t *testing.T) {
	rig := newGateRig(t)
	silent, slow := pairKey{1, 3}, pairKey{2, 3}
	var held atomic.Bool
	held.Store(true)
	rig.run = func(ctx context.Context, key pairKey) error {
		switch {
		case key == silent:
			return errors.New("asking slow for a catch-up of slot 1: calling slow on the data channel: i/o timeout")
		case key == slow:
			rig.move(key)
			return fmt.Errorf("catching up slot 2 of database 3 from slow: %w", context.DeadlineExceeded)
		case held.Load():
			<-ctx.Done()
			return ctx.Err()
		}
		return nil
	}
	rig.start()
	// A run that got nothing opens the owner's probe wait.
	rig.queue.Offer(silent)
	rig.queue.Step()
	rig.awaitStats("the silent run to fail", func(s CatchUpQueueStats) bool { return s.Failed == 1 && s.Running == 0 })
	rig.clock.advance(catchUpBackoffMin)
	// The probe applies a record, then its run ends with a deadline. A gap's pair is handed first,
	// so it is the probe, not the silent pair that is due again too.
	rig.queue.OfferGap(slow)
	if handed := rig.queue.Step(); handed != 1 {
		t.Fatalf("the probe step handed %d pairs, want the one probe", handed)
	}
	rig.awaitStats("the slow run to end", func(s CatchUpQueueStats) bool { return s.Failed == 2 && s.Running == 0 })
	if got := rig.queue.Stats().Failing; got != 0 {
		t.Errorf("after a run that applied records the owner is failing (%d owners behind a probe), want none", got)
	}
	if handed := rig.handFresh(10, 4); handed != catchUpPerOwner {
		t.Fatalf("after a run that applied records from its owner the next step handed %d of 4 due pairs of that owner, want %d (its lane bound), not a probe wait", handed, catchUpPerOwner)
	}
	held.Store(false)
}

// TestAnOwnersRefusalDoesNotGateIt is BUG-0993: a run the owner answered with a refusal (a pair
// still replaying, an epoch fence, a read that ran out of its own time) proves the owner answers.
// The pair waits its own backoff; the owner's other pairs keep their lane.
// [BREAK: drop the peer-answer case from the run's answer]
func TestAnOwnersRefusalDoesNotGateIt(t *testing.T) {
	for _, tc := range []struct {
		name    string
		refusal error
	}{
		{"an error frame", fmt.Errorf("asking slow for a catch-up of slot 1: calling slow on the data channel: %w", &transport.WireError{Code: transport.ErrInternal, Message: "serving a catch-up of slot 1 from 7:3: context deadline exceeded"})},
		{"a coded refusal", fmt.Errorf("catching up slot 1 of database 3 from slow: %w", &cluster.Error{Code: cluster.CodeEpochFenced, Message: "refused CATCHUP_REQ"})},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rig := newGateRig(t)
			refused := pairKey{1, 3}
			rig.run = func(_ context.Context, key pairKey) error {
				if key == refused {
					return tc.refusal
				}
				return nil
			}
			rig.start()
			rig.queue.Offer(refused)
			rig.queue.Step()
			rig.awaitStats("the refused run to fail", func(s CatchUpQueueStats) bool { return s.Failed == 1 && s.Running == 0 })
			if handed := rig.handFresh(10, 4); handed != catchUpPerOwner {
				t.Fatalf("after the owner refused one pair the next step handed %d of 4 due pairs of that owner, want %d", handed, catchUpPerOwner)
			}
		})
	}
}

// TestAGapOfferedDuringADropVerdictRunsThePair is a further case of BUG-0993: a gap offered
// between the run-time judgement and the drop (a reset's pull just made the pair ready again) is
// not lost to the next push.
// [BREAK: forget the pair on catchUpDrop without reading entry.again]
func TestAGapOfferedDuringADropVerdictRunsThePair(t *testing.T) {
	rig := newQueueRig(t)
	key := pairKey{4, 5}
	var checks atomic.Int64
	rig.queue.cfg.CheckGap = func(k pairKey) catchUpVerdict {
		if checks.Add(1) == 1 {
			rig.queue.OfferGap(k)
			return catchUpDrop
		}
		return catchUpRun
	}
	rig.start()
	rig.queue.OfferGap(key)
	rig.stepUntil("the pair to run after the gap offered during its drop", func(s CatchUpQueueStats) bool { return s.Started == 1 && s.Queued == 0 })
}

// TestAProgressLineDoesNotRepeatTheLoggersName is a further case of BUG-0993: the node's logger is
// named catch-up, so a line that starts with the name printed it twice.
// [BREAK: start the progress lines with "catch-up: "]
func TestAProgressLineDoesNotRepeatTheLoggersName(t *testing.T) {
	rig := newQueueRig(t)
	var lines []string
	rig.queue.cfg.Note = func(line string) { lines = append(lines, line) }
	rig.run = func(context.Context, pairKey) error { return errors.New("the owner did not answer") }
	rig.start()
	rig.queue.OfferGap(pairKey{1, 1})
	rig.stepUntil("the run to fail", func(s CatchUpQueueStats) bool { return s.Failed >= 1 })
	rig.clock.advance(catchUpNoteAfter)
	rig.queue.Step()
	if len(lines) != 1 {
		t.Fatalf("lines %q, want one", lines)
	}
	if strings.HasPrefix(lines[0], "catch-up:") {
		t.Fatalf("the progress line %q starts with the logger's own name", lines[0])
	}
}

// TestAnOwnerThatAnswersAskAgainIsNotGated is a follow-up of BUG-0993: an owner whose next record
// waits for its fsync answers each catch-up request with an empty chunk that is not caught up
// (BUG-0982), and the copy's run ends after maxCatchUpStalls such answers. The owner answered
// every request, so its other pairs must not wait behind a probe.
// [BREAK: return the stall as a plain fmt.Errorf in Replicator.runCatchUp]
func TestAnOwnerThatAnswersAskAgainIsNotGated(t *testing.T) {
	rig := newGapRig(t, nil)
	rig.source.ownRun(u32Epoch, 1, 3)
	rig.source.appendUnsynced(u32Pos(u32Epoch, 4))
	for seq := uint64(1); seq <= 3; seq++ {
		rig.copy.write(u32Frame(t, u32Epoch, u32Pos(u32Epoch, seq), cluster.Position{}))
	}
	rig.node.startCatchUp(u32Slot, u32DB)
	rig.stepUntil("the stalled run to end", 10*time.Second, func() bool {
		s := rig.queue.Stats()
		return s.Failed == 1 && s.Running == 0
	})
	if stats := rig.queue.Stats(); stats.Failing != 0 {
		t.Fatalf("after a run the owner answered %d times with ask-again chunks, %d owners wait behind a probe, want none (last error: %s)", maxCatchUpStalls, stats.Failing, stats.LastError)
	}
	if n := rig.copy.seeds.count(); n != 0 {
		t.Fatalf("the copy was reset %d times, want none", n)
	}
}
