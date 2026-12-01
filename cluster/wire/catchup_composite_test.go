package wire

import (
	"context"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/storage"
)

// The composite harness of the BUG-0980 note (section 6, the last row of R-1): a real Handoff on a
// new owner, a real Replicator on each side, and a source log whose reads cost what they cost on the
// J-4 VMs, scaled. handoff_herd_test.go wires Handoff to u33Catch, which marks a pair current
// without a log, so it cannot show a slow read. Green here does not predict J-4: this link does not
// serialise calls on one connection per peer (the note's section 3.2); J-4 is the only check of that.

const (
	compositePairs   = 64
	compositeOthers  = 100000
	compositePerRead = 5 * time.Microsecond
)

// compositeAppend writes one record of a pair at pos into node's log, keyed for database u33DB, and
// returns its log sequence.
func compositeAppend(t *testing.T, node *u32Node, slot uint16, pos cluster.Position) uint64 {
	t.Helper()
	rec := u32Record(t, pos, cluster.Position{})
	cursor, err := node.wal.AppendFrom("3.41", rec.Record.Class, storage.PositionKey(slot, u33DB, storage.LogPosition(pos)), storage.EncodeWALRecord(0, rec.Record.RequestID, rec.Record.Body), storage.WALOrigin{Kind: storage.WALOriginOwn, Epoch: pos.Epoch})
	if err != nil {
		t.Fatalf("AppendFrom slot %d %s: %v", slot, pos, err)
	}
	return cursor
}

// TestAJoinersBehindPairsOpenOnALongLog: a new owner B holds 64 pairs, each two records behind its
// copy A, whose log holds about 100,000 entries of other pairs and costs 5 us an entry to read. B's
// Handoff gives each catch-up 250 ms inside a Tick. Before R-1 each answer read A's whole log,
// about 0.5 s, so no answer ever arrived in time and no pair opened in 20 s (the stall of BUG-0980);
// with R-1 an answer reads back from the pair's tail and every pair opens.
func TestAJoinersBehindPairsOpenOnALongLog(t *testing.T) {
	state := u33State(1, 3, u33Active("A", "B"))
	table := cluster.BuildTable(state)
	var owned []uint16
	for slot := range uint16(barrierSlots) {
		if owner, _ := table.Owner(slot, 3); owner.ID == "B" {
			owned = append(owned, slot)
			if len(owned) == compositePairs {
				break
			}
		}
	}
	if len(owned) < compositePairs {
		t.Fatalf("B owns only %d slots", len(owned))
	}

	// A, the copy B catches up from: each pair's 1:1 and 1:2, the other pairs' entries, then each
	// pair's 1:3 and 1:4 near the end of the log.
	// Segments of 1 MiB: an OpenCursor walks the headers of the segment it lands in, which on a
	// 64 MiB segment costs 35 to 44 ms on the VMs and about 100 ms here under -race, and 64 of them
	// at once would be the seek's cost, not the read's (R-1 step 2, the seek index, is about that
	// one). The read is what this test measures.
	wal, err := storage.OpenWALWithOptions(t.TempDir(), nil, storage.WALOptions{SegmentBytes: 1 << 20})
	if err != nil {
		t.Fatalf("OpenWALWithOptions: %v", err)
	}
	t.Cleanup(func() {
		if err := wal.Close(); err != nil {
			t.Errorf("closing the source's WAL: %v", err)
		}
	})
	source := newU32Node(t, "A", func(cfg *ReplicatorConfig) {
		cfg.Log = &slowLog{Log: wal, perEntry: compositePerRead}
	})
	source.wal = wal
	source.committed.Store(1)
	for _, slot := range owned {
		compositeAppend(t, source, slot, cluster.Position{Epoch: 1, Seq: 1})
		compositeAppend(t, source, slot, cluster.Position{Epoch: 1, Seq: 2})
	}
	fillOthers(t, source, 1, compositeOthers)
	tail := cluster.Position{Epoch: 1, Seq: 4}
	for _, slot := range owned {
		compositeAppend(t, source, slot, cluster.Position{Epoch: 1, Seq: 3})
		cursor := compositeAppend(t, source, slot, tail)
		source.pairs.With(slot, u33DB, func(p *cluster.Pair) {
			p.AppliedPos, p.AppendedSeq, p.AppendedEpoch, p.TailCursor = tail, tail.Seq, tail.Epoch, cursor
		})
	}

	// B, the new owner: a real Replicator that asks A, and a real Handoff whose catch-up it is.
	joiner := newU32Node(t, "B", nil)
	joiner.committed.Store(1)
	joiner.catchUpFrom(source, source)
	joiner.ownerID = "B"
	clock := &u33Clock{}
	link := &u57herdLink{u33Link: newU33Link(), blocked: map[string]bool{}}
	link.replies["A"] = PositionReply{State: PositionStateReady, AppliedPos: tail}
	handoff := NewHandoff(HandoffConfig{Self: "B", Pairs: joiner.pairs, Link: link, CatchUp: joiner.rep, Drain: joiner.rep, Clock: clock, Retry: u33Retry})
	handoff.OnEpoch(state)
	for _, slot := range owned {
		u33SetApplied(joiner.pairs, slot, u33DB, cluster.Position{Epoch: 1, Seq: 2})
		if held, decided := handoff.RestartHold(slot, u33DB, 3, 1); !held || !decided {
			t.Fatalf("slot %d: held %v decided %v", slot, held, decided)
		}
	}
	clock.set(u57r19Bound)

	held := func() int {
		count := 0
		for _, slot := range owned {
			if joiner.pairs.Snapshot(slot, u33DB).Flags&flagAwaiting != 0 {
				count++
			}
		}
		return count
	}
	began := time.Now()
	ticks := 0
	for held() > 0 && time.Since(began) < 20*time.Second {
		if err := handoff.Tick(context.Background()); err != nil {
			t.Logf("Tick %d: %.300v", ticks, err)
		}
		ticks++
	}
	if left := held(); left > 0 {
		t.Fatalf("%d of %d pairs still held after %d Ticks in %s: their catch-ups do not fit the Tick's budget", left, len(owned), ticks, time.Since(began).Round(time.Millisecond))
	}
	for _, slot := range owned {
		if applied := joiner.pairs.Snapshot(slot, u33DB).AppliedPos; applied != tail {
			t.Fatalf("slot %d opened at %s, want the copy's %s", slot, applied, tail)
		}
	}
	t.Logf("%d pairs opened in %d Ticks, %s", len(owned), ticks, time.Since(began).Round(time.Millisecond))
}
