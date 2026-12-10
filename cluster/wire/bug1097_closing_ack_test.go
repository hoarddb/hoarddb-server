package wire

import (
	"context"
	"errors"
	"testing"
)

// TestBug1097ARetriedFinishStillClosesTheSeedAtItsSource (BUG-1097): a pull that streamed its final
// chunk and then failed to finish (here the expiry derivation, which reads bucket declarations
// the restarted leader could not yet answer) retries from a drained record, which has no accept
// to close. The pair became ready without the closing SEED_ACK, so the source kept the pin, past
// its final chunk and exempt from the eviction grace, for the whole seed_resume_hold_seconds.
// A joiner's pairs filled every source's four places that way and its other pulls read SEED_BUSY.
func TestBug1097ARetriedFinishStillClosesTheSeedAtItsSource(t *testing.T) {
	rig := newT3Rig(t, t3Options{})
	owner := t3NewSource(t, "x", "x", uint64(rig.state.Epoch), SeedOptions{ChunkEntries: 3})
	rig.owner, rig.sources = "x", map[string]*t3Source{"x": owner}
	owner.fill(t, rig.slot, reconDB, 10, t3Cut(t, rig), 42)
	failures := 1
	rig.puller.cfg.DeriveExpiry = func(context.Context, uint16, uint64) error {
		if failures > 0 {
			failures--
			return errors.New("the declaration could not be read")
		}
		return nil
	}
	rig.pullUntil("the pair to be ready", rig.isReady)
	if pins := owner.src.Pins(); pins != 0 {
		t.Fatalf("the source still holds %d pin(s) for a pair that is ready: the retried finish never closed its seed", pins)
	}
}
