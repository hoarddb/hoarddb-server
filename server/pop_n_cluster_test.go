package server

import (
	"context"
	"testing"

	"github.com/hoarddb/hoarddb-server/config"
	"github.com/hoarddb/hoarddb-server/transport"
)

// Pop-n build step 7: a pop of N on a cluster is one logged write, judged on
// every copy by the result ceiling its owner stamped on it.

// TestPopCeilingClampsTheStamp: a logged pop is judged by its stamp clamped to
// the range the setting is clamped to, so no stamp makes an applier hold more
// than 24 MiB or less than 1 MiB; an unlogged pop, or a logged one with no
// stamp, is judged by the node's own ceiling. Guards: either bound of the
// clamp in Server.popCeiling.
func TestPopCeilingClampsTheStamp(t *testing.T) {
	s := newTestServer(t)
	logged := withApplySeq(context.Background(), 7)
	for _, row := range []struct {
		what      string
		ctx       context.Context
		requested int64
		want      int64
		stamped   bool
	}{
		{"an unlogged pop naming a ceiling", context.Background(), 4 << 20, s.maxResultBytes(), false},
		{"a logged pop with no stamp", logged, 0, s.maxResultBytes(), false},
		{"a logged pop stamped within the range", logged, 4 << 20, 4 << 20, true},
		{"a logged pop stamped below 1 MiB", logged, 1000, config.MinMaxResultBytes, true},
		{"a logged pop stamped above 24 MiB", logged, 1 << 30, config.MaxMaxResultBytes, true},
	} {
		if ceiling, stamped := s.popCeiling(row.ctx, row.requested); ceiling != row.want || stamped != row.stamped {
			t.Errorf("%s (%d) is judged at %d, stamped %v; want %d, %v", row.what, row.requested, ceiling, stamped, row.want, row.stamped)
		}
	}
}

// TestFieldEmptyPopWaitsForNoSync is the field form of TestEmptyPopWaitsForNoSync:
// pop() and pop({limit: 5}) of an empty store field commit nothing and wait
// for no sync. Guard: emptyPop false for a field pop in
// Server.writeFieldLocked.
func TestFieldEmptyPopWaitsForNoSync(t *testing.T) {
	s, kv := newCountingServer(t)
	if resp, err := s.CreateBucket(CreateBucketRequest{Database: "app", Name: "posts", Type: BucketTypeHash,
		Options: storesOption(StoreDeclaration{Name: "Comments", Engine: "fifoStore"})}); err != nil || !resp.Success {
		t.Fatalf("create posts: %+v, %v", resp, err)
	}
	handler := NewHandler(s)
	handlerSend(t, handler, transport.OpPut, InsertRequest{Database: "app", Bucket: "posts", Key: "p1", Data: map[string]interface{}{"title": "p1"}})
	for _, limit := range []int{0, 5} {
		before := kv.syncs.Load()
		handlerSend(t, handler, transport.OpFieldPop, FieldPopRequest{FieldRequest: FieldRequest{Database: "app", Bucket: "posts", Key: "p1", Field: "Comments"}, Limit: limit})
		if got := kv.syncs.Load() - before; got != 0 {
			t.Errorf("an empty field pop with limit %d waited for %d syncs, want 0", limit, got)
		}
	}
}
