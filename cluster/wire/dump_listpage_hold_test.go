package wire

import (
	"context"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// TestAPinnedEntryListPageEndsThePinOnAHold: [GUARD the entry's own pinned list page (Node.listPage,
// what RING_LIST with a snapshot runs) admits its mask after the pin is acquired, so a held pair
// refuses SNAPSHOT_ENDED and ends the pin instead of the gate's retryable hold refusal (BUG-1262)].
func TestAPinnedEntryListPageEndsThePinOnAHold(t *testing.T) {
	node := s0OpenClusterNode(t, t.TempDir(), nil)
	dbID := s0Schema(t, node)
	ctx := context.Background()
	if _, err := node.Insert(ctx, u30iDB, "User", bson.D{{Key: "_id_", Value: "u1"}, {Key: "Name", Value: "one"}}); err != nil {
		t.Fatalf("Insert: %v", err)
	}
	ref, err := node.bucket(ctx, u30iDB, "User")
	if err != nil {
		t.Fatal(err)
	}
	id := dumpID(7)
	dumps := node.cl.dumps
	s0Await(t, "the node to open a dump pin", 20*time.Second, func() bool {
		_, err := dumps.open(id, "", node.topology.Committed(), []uint64{dbID})
		return err == nil
	})
	req := pageRequest{ref: ref, limit: 10, ceiling: 1 << 20, pin: pinRead{snapshot: id}}
	page, err := node.listPage(ctx, req)
	if err != nil || len(page.Entries) != 1 {
		t.Fatalf("PRECONDITION NOT REACHED: the pinned page with nothing held has %d entries, %v", len(page.Entries), err)
	}
	held := page.Entries[0].Slot
	node.pairs.With(held, dbID, func(pair *cluster.Pair) { pair.Flags |= flagAwaiting })
	t.Cleanup(func() { node.pairs.With(held, dbID, func(pair *cluster.Pair) { pair.Flags &^= flagAwaiting }) })

	page, err = node.listPage(ctx, req)
	if err == nil {
		t.Fatalf("a pinned entry page of a held pair was answered with %d entries", len(page.Entries))
	}
	wantSnapshotEnded(t, "a pinned entry page of a held pair", err, "left a hold or was reset")
	if _, err := dumps.touch(id); err == nil {
		t.Fatalf("the pin is still held after the entry's pinned page found its pair held")
	}
}
