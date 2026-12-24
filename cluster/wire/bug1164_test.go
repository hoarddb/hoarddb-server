package wire

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
	"github.com/hoarddb/hoarddb-server/storage"
)

// TestADropMarkerAnsweredUnknownThenHeldSaysUnknown: a dropping marker that applied and was answered
// unknown is repeated, and the repeat answers moved because the marker is in. That marker is this run's
// own step, so a later step that is held must answer unknown, never not_applied (BUG-1164 a).
//
// [RED on the base: the drop answers not_applied while the marker is in (BUG-1164)]
func TestADropMarkerAnsweredUnknownThenHeldSaysUnknown(t *testing.T) {
	rig := newU42Rig(t)
	config := rig.drop.cfg
	inner := rig.sender
	var once sync.Once
	config.Sender = senderFunc(func(ctx context.Context, req WriteRequest) (WriteAnswer, error) {
		if req.RewriteSpec == nil {
			return inner.Write(ctx, req)
		}
		switch req.RewriteSpec.Kind {
		case RewriteDropMarker:
			hit := false
			once.Do(func() { hit = true })
			answer, err := inner.Write(ctx, req)
			if hit && err == nil {
				answer.Outcome = machine.OutcomeUnknown
			}
			return answer, err
		case RewriteDropReverseUpsert:
			return WriteAnswer{Held: true}, nil
		}
		return inner.Write(ctx, req)
	})
	rig.drop = NewDropBucket(config)
	err := rig.drop.Run(context.Background(), rig.dbID, "User")
	if err == nil {
		t.Fatal("a drop whose reverse-index write was held answered success")
	}
	if word, _ := outcomeOf(err); word != WriteUnknown {
		t.Fatalf("the drop with its marker in answered %q (%v), want %q", word, err, WriteUnknown)
	}
}

// TestASyncDropDeadlineAfterTheLastSlotHandsOff: a synchronous drop whose deadline runs out after
// the last slot is swept, during the swept-bitmap write, hands the rest to the background loop and
// answers BUCKET_DROPPING with its commands, never a bare deadline error (BUG-1164 b).
//
// [RED on the base: the drop answers "the swept bitmap ...: context deadline exceeded" (BUG-1164)]
func TestASyncDropDeadlineAfterTheLastSlotHandsOff(t *testing.T) {
	rig := newU42Async(t)
	orderKeys := rig.keys(rig.orderBucket())
	config := rig.drop.cfg
	inner := rig.sender
	config.Sender = senderFunc(func(ctx context.Context, req WriteRequest) (WriteAnswer, error) {
		if req.RewriteSpec != nil && req.RewriteSpec.Kind == RewriteDropSwept {
			<-ctx.Done()
			return WriteAnswer{}, ctx.Err()
		}
		return inner.Write(ctx, req)
	})
	rig.drop = NewDropBucket(config)
	ctx, cancel := context.WithTimeout(context.Background(), dropSweepMargin+3*time.Second)
	defer cancel()
	err := rig.drop.Run(ctx, rig.dbID, "User")
	if err == nil {
		t.Fatal("a drop whose bitmap write outlived its deadline answered success")
	}
	if errors.Is(err, context.DeadlineExceeded) || strings.Contains(err.Error(), "deadline exceeded") {
		t.Fatalf("the drop answered a bare deadline error: %v", err)
	}
	var refusal *cluster.Error
	if !errors.As(err, &refusal) || refusal.Code != cluster.CodeBucketDropping {
		t.Fatalf("the drop answered %v, want a BUCKET_DROPPING refusal", err)
	}
	if !strings.Contains(refusal.Message, "drop bucket User in app") {
		t.Fatalf("the refusal %q names no command", refusal.Message)
	}
	if err := rig.node.retire.Drain(context.Background()); err != nil {
		t.Fatal(err)
	}
	rig.goneEventually()
	rig.wantGone(orderKeys)
}

// enqueueSyncKV counts the syncs of the store under it.
type enqueueSyncKV struct {
	storage.KV
	syncs atomic.Int64
}

func (k *enqueueSyncKV) Sync() error {
	k.syncs.Add(1)
	return k.KV.Sync()
}

// TestEnqueueSyncsWhenEveryRecordIsPresent: a hand-off's Enqueue that finds every 'b' record present
// still syncs once, because a record a concurrent writer committed may not be on disk yet, and the
// hand-off answers applied on it (BUG-1164 c).
//
// [RED on the base: Enqueue returns without a sync (BUG-1164)]
func TestEnqueueSyncsWhenEveryRecordIsPresent(t *testing.T) {
	badger := openKV(t, t.TempDir())
	t.Cleanup(func() { _ = badger.Close() })
	kv := &enqueueSyncKV{KV: badger}
	rig := newU43RigOn(t, kv)
	if err := rig.sweep.RecordSweeps(u43DB, u43Bucket, []uint16{u43Slot}); err != nil {
		t.Fatal(err)
	}
	before := kv.syncs.Load()
	if err := rig.sweep.Enqueue(u43DB, u43Bucket); err != nil {
		t.Fatal(err)
	}
	if got := kv.syncs.Load() - before; got != 1 {
		t.Fatalf("Enqueue with every record present synced %d times, want 1", got)
	}
}
