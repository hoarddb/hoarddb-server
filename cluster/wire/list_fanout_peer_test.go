package wire_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
	"github.com/hoarddb/hoarddb-server/storage"
	"github.com/hoarddb/hoarddb-server/store"
)

// TestSlotListIsServedOnThePeerDataChannel drives the SLOT_LIST handler of one node: its own slots
// answer with status 0 and every document in them, a slot another node owns is refused with
// NOT_OWNER and a call at another epoch with STALE_EPOCH, each as a status 1 refusal and never as
// entries (BUG-0765).
func TestSlotListIsServedOnThePeerDataChannel(t *testing.T) {
	world := newCountWorld(t, 2, 40)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	n1 := world.c.Node("n1")
	var mine, theirs []uint16
	wantMine := 0
	for _, id := range world.ids {
		owner, _, err := n1.Owner(ctx, world.database, world.bucket, id)
		if err != nil {
			t.Fatal(err)
		}
		encoded, err := store.EncodeComponent(id)
		if err != nil {
			t.Fatal(err)
		}
		slot := storage.SlotOf(storage.PlacementKey(world.database, world.bucket, encoded))
		if owner == "n1" {
			mine = append(mine, slot)
			wantMine++
		} else {
			theirs = append(theirs, slot)
		}
	}
	if len(mine) == 0 || len(theirs) == 0 {
		t.Fatalf("n1 owns %d and the others %d of the documents; the test needs both", len(mine), len(theirs))
	}

	kind, body, err := n1.ServeSlotListForTest(ctx, wire.SlotCountCall{From: "n2", Database: world.database, Bucket: world.bucket, Slots: mine})
	if err != nil || kind != wire.KindSlotListReply {
		t.Fatalf("SLOT_LIST of n1's own slots: kind 0x%02x, %v; want SLOT_LIST_REPLY 0x0f", kind, err)
	}
	if len(body) == 0 || body[0] != 0 {
		t.Fatalf("SLOT_LIST answer starts with %x, want the status byte 0", body[:min(len(body), 1)])
	}
	if got, err := wire.DecodeSlotListAnswerForTest(body); err != nil || got != wantMine {
		t.Fatalf("SLOT_LIST of n1's own slots listed %d documents, %v; want %d", got, err, wantMine)
	}

	for name, call := range map[string]struct {
		epoch uint64
		slots []uint16
		code  cluster.Code
	}{
		"a slot another node owns": {slots: theirs, code: cluster.CodeNotOwner},
		"another epoch":            {epoch: 1 << 40, slots: mine, code: cluster.CodeStaleEpoch},
	} {
		kind, body, err := n1.ServeSlotListForTest(ctx, wire.SlotCountCall{From: "n2", Epoch: call.epoch, Database: world.database, Bucket: world.bucket, Slots: call.slots})
		if err != nil {
			t.Fatalf("SLOT_LIST for %s: %v; want the refusal as a reply", name, err)
		}
		if kind != wire.KindSlotListReply || len(body) == 0 || body[0] != 1 {
			t.Fatalf("SLOT_LIST for %s: kind 0x%02x body %x; want a 0x0f reply with status 1", name, kind, body[:min(len(body), 8)])
		}
		_, refusal := wire.DecodeSlotListAnswerForTest(body)
		var coded *cluster.Error
		if !errors.As(refusal, &coded) || coded.Code != call.code {
			t.Errorf("SLOT_LIST for %s: %v; want a refusal with %v", name, refusal, call.code)
		}
	}
}
