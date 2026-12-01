package wire

import (
	"fmt"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/transport"
)

// evictRig is a source with three seed places held by r1, r2 and r3, registered one second
// apart, over a pair of 6 keys read 2 to a chunk.
func evictRig(t *testing.T, hold time.Duration) *t2Rig {
	t.Helper()
	rig := newT2Rig(t, SeedOptions{IncomingMax: 3, ResumeHold: hold, BusyRetryAfter: time.Second, ChunkEntries: 2})
	rig.writes(6)
	for n := byte(1); n <= 3; n++ {
		rig.mustAccept(rig.register(fmt.Sprintf("r%d", n), t2ID(n), 0, nil))
		rig.advance(time.Second)
	}
	return rig
}

// evictCounts fails unless the source holds pins places and as many open snapshots, and no
// snapshot was discarded twice.
func evictCounts(t *testing.T, rig *t2Rig, pins int) {
	t.Helper()
	if rig.src.Pins() != pins || rig.kv.open.Load() != int64(pins) {
		t.Errorf("%d pins and %d open snapshots, want %d and %d", rig.src.Pins(), rig.kv.open.Load(), pins, pins)
	}
	if opened, discards, open := rig.kv.opened.Load(), rig.kv.discards.Load(), rig.kv.open.Load(); discards != opened-open {
		t.Errorf("%d snapshots opened, %d still open and %d Discard calls: a snapshot was released more than once", opened, open, discards)
	}
}

// TestBug0942AFullSourceGivesTheLongestIdlePlaceToANewCopier: a source whose places are all
// held does not answer SEED_BUSY while one of them has been idle past the grace: it releases the
// place idle the longest and serves the new copier. The copier that lost its place is told
// SEED_RESTART (pin gone) when it calls again, by ack or by a resume registration, and the
// places that were called more recently are untouched (BUG-0942 part 2).
func TestBug0942AFullSourceGivesTheLongestIdlePlaceToANewCopier(t *testing.T) {
	rig := evictRig(t, 300*time.Second)
	// The clock is 3 s after r1 registered. r1 calls at 10 s; at 18 s the idle times are
	// r1 8 s, r2 17 s and r3 16 s: r2 is idle the longest although r1 registered first.
	rig.advance(7 * time.Second)
	if reply := rig.ack("r1", t2ID(1), 1<<20); t2Kind(reply) != transport.KindSeedChunk {
		t.Fatalf("r1's ack got %s, want SEED_CHUNK", rig.describe(reply))
	}
	rig.advance(8 * time.Second)

	accept := rig.mustAccept(rig.register("n4", t2ID(4), 0, nil))
	if accept.Resume {
		t.Error("the new copier's accept says resume; it has nothing to resume")
	}
	evictCounts(t, rig, 3)

	if reason := rig.restartReason(rig.ack("r2", t2ID(2), 1<<20)); reason != seedRestartPinGone {
		t.Errorf("the ack of the copier that lost its place got SEED_RESTART reason %d, want %d (pin gone)", reason, seedRestartPinGone)
	}
	if reason := rig.restartReason(rig.register("r2", t2ID(2), seedMaskResume, t2Key(2))); reason != seedRestartPinGone {
		t.Errorf("the resume of the copier that lost its place got SEED_RESTART reason %d, want %d (pin gone)", reason, seedRestartPinGone)
	}
	evictCounts(t, rig, 3)

	// r1 goes on from its second chunk, r3 from its first, and n4 reads the whole pair.
	if keys := t2Keys(rig.stream("r1", t2ID(1), 1<<20)); len(keys) != 4 {
		t.Errorf("r1 read %d more keys after another place was given away, want 4", len(keys))
	}
	if keys := t2Keys(rig.stream("r3", t2ID(3), 1<<20)); len(keys) != 6 {
		t.Errorf("r3 read %d keys after another place was given away, want 6", len(keys))
	}
	if keys := t2Keys(rig.stream("n4", t2ID(4), 1<<20)); len(keys) != 6 {
		t.Errorf("the new copier read %d keys, want 6", len(keys))
	}
	evictCounts(t, rig, 0)
}

// TestBug0942APlaceIdleUnderTheGraceIsNotGivenAway: a copier that called within the grace
// keeps its place, and the new copier gets SEED_BUSY with the time until the place idle the
// longest passes the grace. The grace is min(seed_resume_hold_seconds, 15 s).
func TestBug0942APlaceIdleUnderTheGraceIsNotGivenAway(t *testing.T) {
	busyFor := func(t *testing.T, rig *t2Rig) time.Duration {
		t.Helper()
		reply := rig.register("n4", t2ID(4), 0, nil)
		if t2Kind(reply) != transport.KindSeedBusy {
			t.Fatalf("the new copier got %s, want SEED_BUSY", rig.describe(reply))
		}
		busy, err := transport.DecodeSeedBusy(payloadOf(*reply))
		if err != nil {
			t.Fatalf("decoding SEED_BUSY: %v", err)
		}
		evictCounts(t, rig, 3)
		return time.Duration(busy.RetryAfterMs) * time.Millisecond
	}

	t.Run("exactly the grace is not past it", func(t *testing.T) {
		rig := evictRig(t, 300*time.Second)
		// r1 has been idle 3 s; 9 s more is 12 s, and the place is due in 3 s.
		rig.advance(9 * time.Second)
		if left := busyFor(t, rig); left != 3*time.Second {
			t.Errorf("SEED_BUSY names a wait of %s, want 3s: the 15 s grace less the 12 s the place idle the longest has been silent", left)
		}
		// At exactly 15 s the place still stands; the fallback interval is the hint.
		rig.advance(3 * time.Second)
		if left := busyFor(t, rig); left != time.Second {
			t.Errorf("SEED_BUSY names a wait of %s at exactly the grace, want the busy interval 1s", left)
		}
		rig.advance(time.Millisecond)
		rig.mustAccept(rig.register("n4", t2ID(4), 0, nil))
		evictCounts(t, rig, 3)
	})

	t.Run("a hold shorter than 15 s is the grace", func(t *testing.T) {
		rig := evictRig(t, 6*time.Second)
		rig.advance(time.Second)
		if left := busyFor(t, rig); left != 2*time.Second {
			t.Errorf("SEED_BUSY names a wait of %s, want 2s: the 6 s hold less the 4 s the oldest place has been silent", left)
		}
	})

	t.Run("every call counts: an ack, a resume and the closing round's catch-up", func(t *testing.T) {
		rig := evictRig(t, 300*time.Second)
		rig.advance(13 * time.Second)
		// Each place was last called 14 to 16 s ago; each copier calls in its own way.
		if reply := rig.ack("r1", t2ID(1), 1<<20); t2Kind(reply) != transport.KindSeedChunk {
			t.Fatalf("r1's ack got %s, want SEED_CHUNK", rig.describe(reply))
		}
		if accept := rig.mustAccept(rig.register("r2", t2ID(2), seedMaskResume, nil)); !accept.Resume {
			t.Error("r2's registration of its own seed_id was not a resume")
		}
		rig.src.touch(t2Slot, t2DB, "r3")
		rig.advance(14 * time.Second)
		if left := busyFor(t, rig); left != time.Second {
			t.Errorf("SEED_BUSY names a wait of %s, want 1s: every place was called 14 s ago", left)
		}
	})

	t.Run("a source that refuses for its disk gives no place away", func(t *testing.T) {
		rig := evictRig(t, 300*time.Second)
		rig.advance(60 * time.Second)
		rig.set(func(r *t2Rig) { r.diskPct = 99 })
		if reason := rig.refusedReason(rig.register("n4", t2ID(4), 0, nil)); reason != seedRefusedDisk {
			t.Errorf("SEED_REFUSED reason %d, want %d (disk)", reason, seedRefusedDisk)
		}
		evictCounts(t, rig, 3)
		for n := byte(1); n <= 3; n++ {
			if reply := rig.ack(fmt.Sprintf("r%d", n), t2ID(n), 1<<20); t2Kind(reply) != transport.KindSeedChunk {
				t.Errorf("r%d's ack after the disk refusal got %s, want SEED_CHUNK", n, rig.describe(reply))
			}
		}
	})
}

// TestBug0942OnePlaceIsGivenAwayPerNewCopier: each new copier takes one place, the one idle the
// longest at that moment, and the table never holds more than incoming_seeds_max.
func TestBug0942OnePlaceIsGivenAwayPerNewCopier(t *testing.T) {
	rig := evictRig(t, 300*time.Second)
	rig.advance(30 * time.Second)
	// Idle: r1 33 s, r2 32 s, r3 31 s. They go in that order, one per new copier.
	for n, loser := range []string{"r1", "r2", "r3"} {
		id := t2ID(byte(10 + n))
		rig.mustAccept(rig.register(fmt.Sprintf("n%d", 10+n), id, 0, nil))
		evictCounts(t, rig, 3)
		if reason := rig.restartReason(rig.ack(loser, t2ID(byte(n+1)), 1<<20)); reason != seedRestartPinGone {
			t.Errorf("%s was not the place given to new copier %d: its ack got reason %d", loser, n, reason)
		}
		for _, keeper := range []string{"r1", "r2", "r3"}[n+1:] {
			// A registration of its own seed_id is a call too, but it must not be made here: it
			// would reset the idle time this test orders the places by. The table is read instead.
			if !rig.src.Holds(t2Slot, t2DB, keeper) {
				t.Errorf("%s lost its place when new copier %d registered, before %s's was due", keeper, n, loser)
			}
		}
	}
	// The three new places were all called just now: the next copier waits.
	if reply := rig.register("n20", t2ID(20), 0, nil); t2Kind(reply) != transport.KindSeedBusy {
		t.Errorf("a fourth new copier got %s, want SEED_BUSY: no place is idle past the grace", rig.describe(reply))
	}
	evictCounts(t, rig, 3)
}
