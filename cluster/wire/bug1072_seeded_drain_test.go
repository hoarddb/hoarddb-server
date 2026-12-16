package wire

import (
	"sync/atomic"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/transport"
)

// TestBug1072ADrainingPlaceOfACopierAlreadyReadyIsGivenAwayAfterTheGrace: a receiver whose
// closing SEED_ACK is lost (the call times out under load, or the receiver is killed after its
// ready record and finishes on its own sync after a restart) is ready and never calls this
// source again. Its pin is past its final chunk, so the eviction grace exempted it and it held
// a seed place for the whole resume hold (300 s): a joiner that moved its pulls to this source
// after another source was killed was answered SEED_BUSY past the harness's 90 s stall bound.
// Once the receiver's SEEDED bit for the pair is committed the pin has no closing round left to
// serve, so the grace judges it again.
// [BREAK: leave longestIdleLocked's draining exemption blind to the SEEDED bit]
func TestBug1072ADrainingPlaceOfACopierAlreadyReadyIsGivenAwayAfterTheGrace(t *testing.T) {
	c, seed := drainNode(t)
	var jReady atomic.Bool
	c.rig.src.cfg.Seeded = func(slot uint16, db uint64, node string) bool {
		return slot == t2Slot && db == t2DB && node == "j" && jReady.Load()
	}
	jReady.Store(true)
	c.rig.advance(20 * time.Second)
	if reply := c.rig.ack("r2", t2ID(2), 1<<20); t2Kind(reply) != transport.KindSeedChunk {
		t.Fatalf("r2's ack got %s, want SEED_CHUNK", c.rig.describe(reply))
	}
	reply := c.newCopier("n9", 9)
	if t2Kind(reply) != transport.KindSeedAccept {
		t.Fatalf("a new copier got %s from a full source whose silent place belongs to a copier ready for 20 s, want SEED_ACCEPT", c.rig.describe(reply))
	}
	evictCounts(t, c.rig, 2)
	if reason := c.rig.restartReason(c.rig.ack("j", seed, 1<<20)); reason != seedRestartPinGone {
		t.Errorf("a late ack of j got reason %d, want %d: its place was given away", reason, seedRestartPinGone)
	}
}

// TestBug1072ADrainingPlaceOfACopierNotYetReadyStaysExempt: without the committed bit the
// draining exemption stands, as BUG-0942 needs for a closing round that outlasts the grace.
func TestBug1072ADrainingPlaceOfACopierNotYetReadyStaysExempt(t *testing.T) {
	c, _ := drainNode(t)
	c.rig.src.cfg.Seeded = func(uint16, uint64, string) bool { return false }
	c.rig.advance(20 * time.Second)
	if reply := c.rig.ack("r2", t2ID(2), 1<<20); t2Kind(reply) != transport.KindSeedChunk {
		t.Fatalf("r2's ack got %s, want SEED_CHUNK", c.rig.describe(reply))
	}
	if reply := c.newCopier("n9", 9); t2Kind(reply) != transport.KindSeedBusy {
		t.Fatalf("a new copier got %s while the only silent place drains for a copier not yet ready, want SEED_BUSY", c.rig.describe(reply))
	}
	if served, err := c.closingRound("j"); !served {
		t.Fatalf("j's closing round was not served (error %v)", err)
	}
}

// TestBug1072ABitSetBeforeThePinDoesNotEndTheDrainingExemption: a receiver that seeds a pair
// again (it restarted the attempt, or held the pair before) can carry the SEEDED bit of its
// earlier ready. That bit says nothing about the attempt now draining, so the place stays.
func TestBug1072ABitSetBeforeThePinDoesNotEndTheDrainingExemption(t *testing.T) {
	c := newCatchUpPinNodeWith(t, SeedOptions{IncomingMax: 2, ResumeHold: 300 * time.Second, ChunkEntries: 2, BusyRetryAfter: time.Second})
	c.rig.src.cfg.Seeded = func(slot uint16, db uint64, node string) bool { return node == "j" }
	c.rig.writes(6)
	seed := t2ID(1)
	c.rig.mustAccept(c.newCopier("j", 1))
	for chunks := 1; ; chunks++ {
		reply := c.rig.ack("j", seed, 1<<20)
		if t2Kind(reply) != transport.KindSeedChunk {
			t.Fatalf("j's ack %d got %s, want SEED_CHUNK", chunks, c.rig.describe(reply))
		}
		chunk, err := transport.DecodeSeedChunk(append([]byte(nil), payloadOf(*reply)...))
		if err != nil {
			t.Fatalf("decoding j's chunk %d: %v", chunks, err)
		}
		if chunk.Final {
			break
		}
		if chunks > 10 {
			t.Fatal("j's stream never reached its final chunk")
		}
	}
	c.rig.mustAccept(c.newCopier("r2", 2))
	c.rig.advance(20 * time.Second)
	if reply := c.rig.ack("r2", t2ID(2), 1<<20); t2Kind(reply) != transport.KindSeedChunk {
		t.Fatalf("r2's ack got %s, want SEED_CHUNK", c.rig.describe(reply))
	}
	if reply := c.newCopier("n9", 9); t2Kind(reply) != transport.KindSeedBusy {
		t.Fatalf("a new copier got %s while the only silent place drains for a copier whose bit predates its pin, want SEED_BUSY", c.rig.describe(reply))
	}
}
