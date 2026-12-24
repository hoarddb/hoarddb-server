package wire

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/transport"
)

// TestBug1078ACopierWhoseFinishWaitsOnTheLeaderGivesItsPlaceBack (BUG-1078): a pull that has
// streamed its final chunk and drained its buffer still has its finish to do, and the finish
// reads bucket declarations, which nobody can answer while the leader is dead. Every retry of the
// finish failed, the closing SEED_ACK came only once the pair was ready, and the source held the
// pin, past its final chunk and so exempt from the eviction grace, until the leader was back or
// for the whole seed_resume_hold_seconds: a source's four places filled that way and the join's
// other pulls read SEED_BUSY for minutes. Nothing the finish does needs the source, so the place
// is given back as soon as the drain is recorded; the pair still becomes ready, with the source's
// data, once the leader answers.
// [BREAK: send the closing SEED_ACK only after StageSeedReady, as before the fix]
func TestBug1078ACopierWhoseFinishWaitsOnTheLeaderGivesItsPlaceBack(t *testing.T) {
	rig := newT3Rig(t, t3Options{})
	owner := t3NewSource(t, "x", "x", uint64(rig.state.Epoch), SeedOptions{ChunkEntries: 3, IncomingMax: 1})
	rig.owner, rig.sources = "x", map[string]*t3Source{"x": owner}
	owner.fill(t, rig.slot, reconDB, 10, t3Cut(t, rig), 42)
	var leaderUp atomic.Bool
	var finishes atomic.Int64
	rig.puller.cfg.DeriveExpiry = func(context.Context, uint16, uint64) error {
		finishes.Add(1)
		if !leaderUp.Load() {
			return errors.New("the declaration could not be read: the leader cannot yet say")
		}
		return nil
	}

	ctx, cancel := context.WithCancel(context.Background())
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		rig.puller.Run(ctx)
	}()
	defer func() {
		cancel()
		<-finished
	}()
	rig.puller.Queue(rig.slot, reconDB)
	waitFor(t, "the finish to fail twice while the leader is down", func() bool { return finishes.Load() >= 2 })

	if pins := owner.src.Pins(); pins != 0 {
		t.Fatalf("the source still holds %d pin(s) for a copier whose drain is done and whose finish waits on the leader: its place is kept from every other copier", pins)
	}
	other := t2Message(transport.EncodeSeedRegister(transport.SeedRegister{
		Header: rig.puller.header(reconcileKey{slot: rig.slot, db: reconDB}), SeedID: [16]byte{0x78},
	}))
	reply, err := owner.src.Serve("n9", other)
	if err != nil {
		t.Fatalf("SEED_REGISTER of another copier: %v", err)
	}
	if t2Kind(reply) != transport.KindSeedAccept {
		t.Fatalf("another copier got kind 0x%02x from the source with one place, want SEED_ACCEPT (0x%02x): the place was not given back", t2Kind(reply), transport.KindSeedAccept)
	}
	if rig.isReady() {
		t.Fatal("the pair is ready although its finish has not run")
	}

	leaderUp.Store(true)
	waitFor(t, "the pair to be ready once the leader answers", rig.isReady)
	t3SameEntries(t, t3Dump(t, rig.kv, rig.slot, reconDB), owner.dump(t, rig.slot, reconDB))
}

// waitFor polls done until it holds, within pullBudget.
func waitFor(t *testing.T, what string, done func() bool) {
	t.Helper()
	deadline := time.Now().Add(pullBudget)
	for !done() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %s waiting for %s", pullBudget, what)
		}
		time.Sleep(2 * time.Millisecond)
	}
}
