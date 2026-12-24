//go:build bug1011measure

package wire

import (
	"sync/atomic"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/storage"
)

// timingKV times the store syncs of a pull: explicit KV.Sync calls and synced batch commits.
type timingKV struct {
	storage.KV
	syncNanos atomic.Int64
	syncs     atomic.Int64
}

func (k *timingKV) Sync() error {
	start := time.Now()
	err := k.KV.Sync()
	k.syncNanos.Add(int64(time.Since(start)))
	k.syncs.Add(1)
	return err
}

func (k *timingKV) NewBatch() storage.KVBatch { return &timingBatch{KVBatch: k.KV.NewBatch(), kv: k} }

type timingBatch struct {
	storage.KVBatch
	kv *timingKV
}

func (b *timingBatch) Commit(sync bool) error {
	if !sync {
		return b.KVBatch.Commit(false)
	}
	start := time.Now()
	err := b.KVBatch.Commit(true)
	b.kv.syncNanos.Add(int64(time.Since(start)))
	b.kv.syncs.Add(1)
	return err
}

// TestMeasureEmptyPairSeedRate (BUG-1011 fix report): wall time per empty pair, split into the
// time spent in store syncs and the rest (wire round trips, scans, unsynced commits).
func TestMeasureEmptyPairSeedRate(t *testing.T) {
	for _, pairs := range []int{64, 1000} {
		badger := t3OpenKV(t, t.TempDir())
		timing := &timingKV{KV: badger}
		rig := newT3Rig(t, t3Options{kv: timing})
		owner := t3NewSource(t, "x", "x", uint64(rig.state.Epoch), SeedOptions{})
		rig.owner, rig.sources = "x", map[string]*t3Source{"x": owner}
		cut := t3Cut(t, rig)
		slots := seedingSlots(t, rig, pairs)
		for _, slot := range slots {
			owner.pairs.With(slot, reconDB, func(pair *cluster.Pair) { pair.AppliedPos = cut })
		}
		syncsBefore, nanosBefore := timing.syncs.Load(), timing.syncNanos.Load()
		start := time.Now()
		pullAll(t, rig, slots)
		wall := time.Since(start)
		syncs := timing.syncs.Load() - syncsBefore
		inSync := time.Duration(timing.syncNanos.Load() - nanosBefore)
		t.Logf("MEASURE pairs=%d wall=%v pairs/s=%.0f per-pair=%v syncs=%d sync-time=%v (%.0f%%) sync-per-pair=%v rest-per-pair=%v",
			pairs, wall.Round(time.Millisecond), float64(pairs)/wall.Seconds(), (wall / time.Duration(pairs)).Round(time.Microsecond),
			syncs, inSync.Round(time.Millisecond), 100*inSync.Seconds()/wall.Seconds(),
			(inSync / time.Duration(pairs)).Round(time.Microsecond), ((wall - inSync) / time.Duration(pairs)).Round(time.Microsecond))
		if err := badger.Close(); err != nil {
			t.Errorf("closing the receiver store: %v", err)
		}
	}
}
