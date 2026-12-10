package wire

import (
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster/machine"
	"github.com/hoarddb/hoarddb-server/transport"
)

// registerPair sends SEED_REGISTER for an explicit pair, which the rig's own helpers fix to
// (t2Slot, t2DB).
func (r *t2Rig) registerPair(from string, id [16]byte, slot uint16) *transport.Message {
	r.t.Helper()
	msg := t2Message(transport.EncodeSeedRegister(transport.SeedRegister{Header: transport.Envelope{Epoch: r.epoch.Load(), Slot: slot, DBID: t2DB}, SeedID: id}))
	reply, err := r.src.Serve(from, msg)
	if err != nil {
		r.t.Fatalf("SEED_REGISTER from %s for slot %d: %v", from, slot, err)
	}
	return reply
}

// ackPair is ack for an explicit pair.
func (r *t2Rig) ackPair(from string, id [16]byte, slot uint16) *transport.Message {
	r.t.Helper()
	applied, _ := r.cuts.Load(id)
	cut, _ := applied.(transport.SeedPosition)
	msg := t2Message(transport.EncodeSeedAck(transport.SeedAck{Header: transport.Envelope{Epoch: r.epoch.Load(), Slot: slot, DBID: t2DB}, SeedID: id, Applied: cut, CreditBytes: 1 << 20}), nil)
	reply, err := r.src.Serve(from, msg)
	if err != nil {
		r.t.Fatalf("SEED_ACK from %s: %v", from, err)
	}
	return reply
}

// drainToFinal reads j's chunks up to and including the final one, and stops there: the receiver
// is draining its buffer and has not closed the seed.
func (r *t2Rig) drainToFinal(from string, id [16]byte) {
	r.t.Helper()
	for chunks := 0; ; chunks++ {
		reply := r.ack(from, id, 1<<20)
		if t2Kind(reply) != transport.KindSeedChunk || chunks > 10 {
			r.t.Fatalf("%s's ack %d got %s, want SEED_CHUNK up to the final one", from, chunks, r.describe(reply))
		}
		chunk, err := transport.DecodeSeedChunk(append([]byte(nil), payloadOf(*reply)...))
		if err != nil {
			r.t.Fatalf("decoding a chunk of %s: %v", from, err)
		}
		if chunk.Final {
			return
		}
	}
}

// TestBug1097ANotServedRegistrationGivesUpTheRequestersOldPlace (BUG-1097): a receiver whose
// closing round was fenced by a leader change restarts on a fresh cut, which is a new seed_id,
// and registers again. A source that cannot serve that registration (it redirects to the owner,
// holds no copy, has no owner to name, or is a retired holder that now owns the pair) used to
// drop only the pin of the new seed_id, of which there is none. The old pin, past its final
// chunk and so exempt from the eviction grace, then held a place for the whole
// seed_resume_hold_seconds, and a joiner's restarted pairs filled every source with such places.
// The drop must also be no wider than the requester's pair: another requester's pin on the same
// pair, and the same requester's pin on another pair, stay.
func TestBug1097ANotServedRegistrationGivesUpTheRequestersOldPlace(t *testing.T) {
	cases := []struct {
		name  string
		setup func(*t2Rig)
		want  byte
	}{
		{"redirect to the owner", func(r *t2Rig) { r.owner = "n2" }, transport.KindSeedRedirect},
		{"no copy held here", func(r *t2Rig) { r.holds = false }, transport.KindSeedRefused},
		{"no owner known", func(r *t2Rig) { r.owner = "" }, transport.KindSeedRefused},
		{"retired holder that owns the pair", func(r *t2Rig) { r.state, r.intact = machine.SlotRetired, true }, transport.KindSeedRefused},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rig := newT2Rig(t, SeedOptions{IncomingMax: 4, ResumeHold: 300 * time.Second, ChunkEntries: 2})
			rig.writes(6)
			oldSeed := t2ID(1)
			rig.mustAccept(rig.register("j", oldSeed, 0, nil))
			rig.drainToFinal("j", oldSeed)
			otherPair := t2Slot + 1
			rig.mustAccept(rig.registerPair("j", t2ID(2), otherPair))
			otherRequester := t2ID(3)
			rig.mustAccept(rig.register("k", otherRequester, 0, nil))
			evictCounts(t, rig, 3)

			rig.set(tc.setup)
			reply := rig.register("j", t2ID(4), 0, nil)
			if t2Kind(reply) != tc.want {
				t.Fatalf("j's new registration got %s, want kind 0x%02x", rig.describe(reply), tc.want)
			}
			// j's pin for this pair is gone; j's pin for the other pair and k's pin for this one stay.
			evictCounts(t, rig, 2)
			rig.set(func(r *t2Rig) { r.owner, r.holds, r.state, r.intact = "n1", true, machine.SlotReady, false })
			if reply := rig.ackPair("j", t2ID(2), otherPair); t2Kind(reply) != transport.KindSeedChunk {
				t.Errorf("j's pin of the other pair was dropped: its ack got %s", rig.describe(reply))
			}
			if reply := rig.ack("k", otherRequester, 1<<20); t2Kind(reply) != transport.KindSeedChunk {
				t.Errorf("k's pin of the same pair was dropped: its ack got %s", rig.describe(reply))
			}
			if reason := rig.restartReason(rig.ack("j", oldSeed, 1<<20)); reason != seedRestartPinGone {
				t.Errorf("j's old pin answered reason %d, want %d (pin gone)", reason, seedRestartPinGone)
			}
		})
	}
}
