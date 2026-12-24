package wire

import (
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/hoarddb/hoarddb-server/transport"
)

// TestAPullThatCannotMoveCountsNoRetry: hoarddb_node_seed_retries_total counts a move to another source
// or a restart on a fresh cut. A pull that succeeds on its first source, one with no source to ask, and one
// whose only source refuses every time for a reason that is only a wait (a full disk, a busy source) have
// moved nowhere, so they count nothing while the status row says stalled and why; two sources that both
// refuse are moves, each counted. A source that answers not a holder or not current restarts the attempt,
// and each restart counts: the restarted stand-in of BUG-1198 still counts one per ask (BUG-1195).
// [BREAK: keep the count in bump] [BREAK: count the first choice]
func TestAPullThatCannotMoveCountsNoRetry(t *testing.T) {
	retriesOf := func(rig *t3Rig) uint64 {
		_, retries := rig.puller.Counters()
		return retries
	}
	// refuseEverySeed answers every SEED_REGISTER with a refusal that is only a wait: the machine does not
	// restart the attempt for it (a reason 3 or 4 does, and the restart is counted on its own), and
	// the source it came from is recorded in order.
	var askedMu sync.Mutex
	var askedOrder []string
	refuseEverySeed := func(t *testing.T, rig *t3Rig, registers *atomic.Int64, reason uint8) {
		t.Helper()
		payload, err := transport.EncodeSeedRefused(transport.SeedRefused{
			Header: transport.Envelope{Epoch: uint64(rig.state.Epoch), Slot: rig.slot, DBID: reconDB},
			Reason: reason, Detail: "refused for the test",
		})
		if err != nil {
			t.Fatal(err)
		}
		refusal, err := messageOf(payload)
		if err != nil {
			t.Fatal(err)
		}
		rig.wrap = func(source string, msg transport.Message, reply *transport.Message, err error) (*transport.Message, error) {
			if msg.Env.Kind == transport.KindSeedRegister {
				askedMu.Lock()
				askedOrder = append(askedOrder, source)
				askedMu.Unlock()
				registers.Add(1)
				return refusal, nil
			}
			return reply, err
		}
	}

	t.Run("a pull that succeeds on its first source", func(t *testing.T) {
		rig := newT3Rig(t, t3Options{})
		owner := t3NewSource(t, "x", "x", uint64(rig.state.Epoch), SeedOptions{ChunkEntries: 3})
		rig.owner, rig.sources = "x", map[string]*t3Source{"x": owner}
		owner.fill(t, rig.slot, reconDB, 10, t3Cut(t, rig), 0)
		rig.pullUntil("the pair to be ready", rig.isReady)
		if got := retriesOf(rig); got != 0 {
			t.Fatalf("a pull that succeeded on its first source counted %d retries, want 0", got)
		}
	})

	t.Run("a pull with no source to ask", func(t *testing.T) {
		clock := &stallClock{}
		rig := newT3Rig(t, t3Options{seed: SeedOptions{Idle: stallIdle, Now: clock.Now}})
		var asked atomic.Int64
		rig.puller.cfg.Sources = func(uint16, uint64) []string { asked.Add(1); return nil }
		stop := rig.startPull()
		t.Cleanup(stop)
		stallWait(t, "the first look for a source", func() bool { return asked.Load() >= 1 })
		clock.advance(stallIdle + 1)
		seen := asked.Load()
		const attemptsAfterTheStall = 5
		stallWait(t, "attempts after the idle bound", func() bool { return asked.Load() >= seen+attemptsAfterTheStall })
		stop()
		if got := retriesOf(rig); got != 0 {
			t.Fatalf("%d attempts with no source to ask counted %d retries, want 0", asked.Load()-seen, got)
		}
		status, _ := rig.puller.Status(rig.slot, reconDB)
		if status.State != PullStalled || !strings.Contains(status.Detail, "no node to pull from") {
			t.Fatalf("the status row is %q with detail %q, want stalled saying there is no node to pull from", status.State, status.Detail)
		}
	})

	t.Run("one source that refuses every time", func(t *testing.T) {
		clock := &stallClock{}
		rig := newT3Rig(t, t3Options{seed: SeedOptions{Idle: stallIdle, Now: clock.Now}})
		owner := t3NewSource(t, "x", "x", uint64(rig.state.Epoch), SeedOptions{})
		rig.owner, rig.sources = "x", map[string]*t3Source{"x": owner}
		var registers atomic.Int64
		refuseEverySeed(t, rig, &registers, seedRefusedDisk)
		stop := rig.startPull()
		t.Cleanup(stop)
		stallWait(t, "the first refusal", func() bool { return registers.Load() >= 1 })
		clock.advance(stallIdle + 1)
		seen := registers.Load()
		const refusalsAfterTheStall = 5
		stallWait(t, "refusals after the idle bound", func() bool { return registers.Load() >= seen+refusalsAfterTheStall })
		stop()
		if got := retriesOf(rig); got != 0 {
			t.Fatalf("%d refusals from the only source counted %d retries, want 0: the pull moved nowhere", registers.Load(), got)
		}
		status, _ := rig.puller.Status(rig.slot, reconDB)
		if status.State != PullStalled || !strings.Contains(status.Detail, "refused the seed (reason 1)") {
			t.Fatalf("the status row is %q with detail %q, want stalled naming the source's refusal", status.State, status.Detail)
		}
	})

	t.Run("one source that answers not a holder or not current counts one retry per ask", func(t *testing.T) {
		// The restarted stand-in of BUG-1198: the machine restarts the attempt on a reason 3 or 4, and each
		// restart is a counted retry. The fix does not change that; this pins it so the CHANGELOG cannot
		// claim otherwise.
		for _, reason := range []uint8{seedRefusedNotHolder, seedRefusedNotCurrent} {
			clock := &stallClock{}
			rig := newT3Rig(t, t3Options{seed: SeedOptions{Idle: stallIdle, Now: clock.Now}})
			owner := t3NewSource(t, "x", "x", uint64(rig.state.Epoch), SeedOptions{})
			rig.owner, rig.sources = "x", map[string]*t3Source{"x": owner}
			var registers atomic.Int64
			refuseEverySeed(t, rig, &registers, reason)
			stop := rig.startPull()
			stallWait(t, "five refusals", func() bool { return registers.Load() >= 5 })
			stop()
			asks := registers.Load()
			if got := retriesOf(rig); got+1 < uint64(asks) || got == 0 {
				t.Fatalf("reason %d: %d asks of the only source counted %d retries, want about one per ask", reason, asks, got)
			}
		}
	})

	t.Run("two sources that both refuse", func(t *testing.T) {
		clock := &stallClock{}
		rig := newT3Rig(t, t3Options{seed: SeedOptions{Idle: stallIdle, Now: clock.Now}})
		epoch := uint64(rig.state.Epoch)
		rig.owner = "x"
		rig.sources = map[string]*t3Source{"x": t3NewSource(t, "x", "x", epoch, SeedOptions{}), "y": t3NewSource(t, "y", "x", epoch, SeedOptions{})}
		var registers atomic.Int64
		refuseEverySeed(t, rig, &registers, seedRefusedDisk)
		stop := rig.startPull()
		t.Cleanup(stop)
		stallWait(t, "the first refusal", func() bool { return registers.Load() >= 1 })
		clock.advance(stallIdle + 1)
		seen := registers.Load()
		const asksAfterTheStall = 6
		stallWait(t, "asks of both sources after the idle bound", func() bool { return registers.Load() >= seen+asksAfterTheStall })
		stop()
		askedMu.Lock()
		defer askedMu.Unlock()
		changes := 0
		for i := 1; i < len(askedOrder); i++ {
			if askedOrder[i] != askedOrder[i-1] {
				changes++
			}
		}
		if changes < 2 {
			t.Fatalf("SCENARIO NOT REACHED: the pull asked %v, want it to move between the two sources", askedOrder)
		}
		// A change is counted when the source is chosen, before its ask is recorded, so a stop between the
		// two leaves one more counted than asked.
		if got := retriesOf(rig); got < uint64(changes) || got > uint64(changes+1) {
			t.Fatalf("the pull asked %v and counted %d retries, want %d (or one more, a change chosen but not yet asked): one per change of source", askedOrder, got, changes)
		}
	})
}
