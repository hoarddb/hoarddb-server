package wire

import (
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/transport"
)

// TestAStalledPullThatACopyRedirectsReachesTheOwner (BUG-0929): a pull that is stalled moves its
// source rotation on at every wait it notes. When the copy it asks redirects to the owner twice,
// the pull rotated once for the repeated redirect and once more for the wait it noted, so with
// two candidates it landed on the copy again, every round, and never asked the owner. The rig's
// joiner kept such pairs seeding for good after a leader kill, and was never activated.
func TestAStalledPullThatACopyRedirectsReachesTheOwner(t *testing.T) {
	// An idle bound of 1 ns makes every wait the pull notes a stalled one, as it is for a pull
	// that has heard nothing useful for seed_idle_seconds.
	rig := newT3Rig(t, t3Options{seed: SeedOptions{Idle: time.Nanosecond}})
	owner := t3NewSource(t, "x", "x", uint64(rig.state.Epoch), SeedOptions{})
	copyOf := t3NewSource(t, "y", "x", uint64(rig.state.Epoch), SeedOptions{})
	rig.owner, rig.sources = "x", map[string]*t3Source{"x": owner, "y": copyOf}
	owner.fill(t, rig.slot, reconDB, 5, t3Cut(t, rig), 0)
	// The owner's first SEED_REGISTER fails, as a call to a killed owner does: the pull notes the
	// wait and rotates to the copy, which redirects to the owner.
	var ownerCalls, redirects atomic.Int64
	rig.wrap = func(source string, msg transport.Message, reply *transport.Message, err error) (*transport.Message, error) {
		if msg.Env.Kind == transport.KindSeedRegister && source == "x" && ownerCalls.Add(1) == 1 {
			return nil, errors.New("connection refused")
		}
		if reply != nil && reply.Env.Kind == transport.KindSeedRedirect {
			redirects.Add(1)
		}
		return reply, err
	}
	rig.pullUntil("the pull to finish from the owner the copy redirects to", rig.isReady)
	if ownerCalls.Load() < 2 {
		t.Errorf("the owner was asked %d times, want a second ask after the copy's redirect", ownerCalls.Load())
	}
	t.Logf("owner asked %d times, %d redirects from the copy", ownerCalls.Load(), redirects.Load())
}

// TestAStalledPullRefusedAsNotAHolderMovesOnOneSource (BUG-0930): a NOT_HOLDER refusal whose
// event the reconciler takes as stale (the pair holds no seeding record any more, so the machine
// answers no restart) rotated the pull once in refused and once more in the note of its wait
// when the pull was stalled: it skipped a source. The step is read off the rotation itself: the
// retries counter counts a change of the chosen source, which a refusal alone does not make (BUG-1195).
func TestAStalledPullRefusedAsNotAHolderMovesOnOneSource(t *testing.T) {
	rig := newT3Rig(t, t3Options{seed: SeedOptions{Idle: time.Nanosecond}})
	// A pair outside this node's copy set holds no seeding record: FeedSeed answers the refusal
	// as a stale event, with no restart, which is the path under test.
	slot := findSlots(t, rig.state).outside
	key := reconcileKey{slot: slot, db: reconDB}
	if _, held := rig.rec.Record(slot, reconDB); held {
		t.Fatalf("slot %d holds a record; the test needs a pair with none", slot)
	}
	rig.puller.Queue(slot, reconDB)
	payload, err := transport.EncodeSeedRefused(transport.SeedRefused{
		Header: transport.Envelope{Epoch: uint64(rig.state.Epoch), Slot: slot, DBID: reconDB},
		Reason: seedRefusedNotHolder, Detail: "y holds no copy",
	})
	if err != nil {
		t.Fatal(err)
	}
	reply, err := messageOf(payload)
	if err != nil {
		t.Fatal(err)
	}
	rotationOf := func() int {
		rig.puller.mu.Lock()
		defer rig.puller.mu.Unlock()
		return rig.puller.entries[key].rotation
	}
	before := rotationOf()
	step := rig.puller.refused(key, "y", reply)
	after := rotationOf()
	if step.after == 0 {
		t.Fatalf("the refusal restarted the attempt (after 0); the test must reach the wait path")
	}
	if status, _ := rig.puller.Status(slot, reconDB); status.State != PullStalled {
		t.Fatalf("the pull is %s, want stalled: the double step needs a stalled pull", status.State)
	}
	if moved := after - before; moved != 1 {
		t.Errorf("one NOT_HOLDER refusal of a stalled pull moved it %d sources on, want 1", moved)
	}
}
