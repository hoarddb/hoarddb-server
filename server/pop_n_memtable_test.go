package server

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"
	"github.com/hoarddb/hoarddb-bson/bson/primitive"

	"github.com/hoarddb/hoarddb-server/transport"
)

// A heap pop on a cluster of mixed memtable sizes (pop-n D3's blocker). The
// pop is one logged write whose batch is its deletes, so the owner at 64 MiB
// can commit a pop that the 32 MiB replica cannot. That replica must stall on
// it, as it does on a batch put, and never acknowledge it as applied while it
// keeps the entries its owner removed.

const (
	// longIDHeapEntries is a whole pop({limit: 100}).
	longIDHeapEntries = 100
	// longIDBytes is each entry's id. The id is part of a heap key, so a pop
	// of every entry deletes about 6.4 MB of keys: over a 32 MiB member's
	// 5 MB atomic batch, under a 64 MiB member's.
	longIDBytes = 64_000
)

// TestBatchTooLargeReasonForAPop: a pop's batch is the deletes of the entries
// it removes, which its small request does not show, and a restart at the
// same size refuses the same deletes again. The stall reason must name the
// pop and tell the operator to resize the member, never that it already runs
// the size the batch fits.
func TestBatchTooLargeReasonForAPop(t *testing.T) {
	popEntry := func(op transport.Opcode, request any) ReplEntry {
		payload, err := bson.Marshal(request)
		if err != nil {
			t.Fatalf("encoding a pop: %v", err)
		}
		return ReplEntry{Seq: 7, Op: int32(op), Bucket: "b", Payload: payload}
	}
	tests := []struct {
		name  string
		entry ReplEntry
		want  []string
	}{
		{name: "heap pop of 100", entry: popEntry(transport.OpHeapPop, PopRequest{Database: "app", Bucket: "b", Limit: 100}),
			want: []string{"pop of up to 100 entries"}},
		{name: "fifo pop with no limit", entry: popEntry(transport.OpFIFOPop, PopRequest{Database: "app", Bucket: "b"}),
			want: []string{"pop of up to 1 entry"}},
		{name: "field pop of 40", entry: popEntry(transport.OpFieldPop, FieldPopRequest{FieldRequest: FieldRequest{Database: "app", Bucket: "b", Key: "p1", Field: "Comments"}, Limit: 40}),
			want: []string{"pop of up to 40 entries"}},
	}
	for _, row := range tests {
		t.Run(row.name, func(t *testing.T) {
			reason := batchTooLargeReason(32, row.entry)
			for _, want := range append(row.want, "runs a 32 MiB memtable", "memtable", "Set storage.memtable_mb", "SIGTERM") {
				if !strings.Contains(reason, want) {
					t.Errorf("reason %q does not contain %q", reason, want)
				}
			}
			for _, unwanted := range []string{"do not resize", "0.0 MB", "from its own log"} {
				if strings.Contains(reason, unwanted) {
					t.Errorf("reason %q contains %q", reason, unwanted)
				}
			}
		})
	}
}

// TestBatchTooLargeReasonForACascade: a delete and a TTL expiry commit the
// document and every element and index entry beneath it, none of which the
// request shows, so the reason cannot size the batch and must not print a
// size. The only fix is a larger memtable: a restart at the same size refuses
// the same cascade again from the log, which is how a member once stayed
// stalled on advice to "restart, do not resize" (pop-n D3 verification).
func TestBatchTooLargeReasonForACascade(t *testing.T) {
	cascadeEntry := func(op transport.Opcode, request any) ReplEntry {
		payload, err := bson.Marshal(request)
		if err != nil {
			t.Fatalf("encoding a delete: %v", err)
		}
		return ReplEntry{Seq: 7, Op: int32(op), Bucket: "b", Payload: payload}
	}
	expiry := bson.M{"database": "app", "bucket": "b", "key": "k1",
		"expire_if": bson.M{"field": "CreatedAt", "date_before": primitive.NewDateTimeFromTime(time.Now()), "seconds_before": time.Now().Unix()}}
	tests := []struct {
		name  string
		entry ReplEntry
		want  []string
	}{
		{name: "client delete", entry: cascadeEntry(transport.OpDelete, bson.M{"database": "app", "bucket": "b", "key": "k1"}),
			want: []string{"owner's delete at sequence 7"}},
		{name: "ttl expiry", entry: cascadeEntry(transport.OpDelete, expiry),
			want: []string{"owner's TTL expiry at sequence 7"}},
	}
	for _, row := range tests {
		t.Run(row.name, func(t *testing.T) {
			reason := batchTooLargeReason(32, row.entry)
			for _, want := range append(row.want, `bucket "b"`, "runs a 32 MiB memtable", "Set storage.memtable_mb", "SIGTERM") {
				if !strings.Contains(reason, want) {
					t.Errorf("reason %q does not contain %q", reason, want)
				}
			}
			for _, unwanted := range []string{"do not resize", "0.0 MB", "from its own log", "k1"} {
				if strings.Contains(reason, unwanted) {
					t.Errorf("reason %q contains %q", reason, unwanted)
				}
			}
		})
	}
}

// TestABatchTooLargePopIsRecognisedByItsTypeNotItsWording pins how a replica
// knows its store refused an entry as too large: by the store's typed error,
// which the apply's outcome carries, and not by the answer's text. A pop's
// answer words the refusal for a client and does not carry the store's
// sentence; the refusal must be recognised all the same, so a later rewording
// of any handler's message cannot turn a refusal into an acknowledgement.
func TestABatchTooLargePopIsRecognisedByItsTypeNotItsWording(t *testing.T) {
	s := newTestServerFloorMemtable(t)
	createTestBucket(t, s, "app", "heap", BucketTypeHeap)
	for n := range longIDHeapEntries {
		id := fmt.Sprintf("%03d", n) + strings.Repeat("i", longIDBytes-3)
		if _, err := s.Push(PushRequest{Database: "app", Bucket: "heap", Data: map[string]interface{}{"_id_": id}, Priority: int64(n)}); err != nil {
			t.Fatalf("setup: pushing entry %d: %v", n, err)
		}
	}

	ctx, outcome := withApplyOutcome(context.Background())
	answer, err := s.PopCtx(ctx, PopRequest{Database: "app", Bucket: "heap", Limit: longIDHeapEntries})
	if err != nil {
		t.Fatalf("pop({limit: %d}) at the 32 MiB floor: %v", longIDHeapEntries, err)
	}
	if answer.Found {
		t.Fatalf("setup: pop({limit: %d}) at the 32 MiB floor removed %d entries; it must not fit one batch", longIDHeapEntries, len(answer.Items))
	}
	if !outcome.tooLarge {
		t.Fatalf("the store refused the pop as too large and the apply's outcome does not say so; answer %q", answer.Message)
	}
	for _, ownerOutcome := range []int32{ownerOutcomeApplied, ownerOutcomeOwed} {
		if !ownerCommittedWhatThisNodeCannot(ReplEntry{Op: int32(transport.OpHeapPop), OwnerOutcome: ownerOutcome}, outcome) {
			t.Errorf("a replica whose store refused, as too large, a pop its owner reports %d is not recognised; answer %q", ownerOutcome, answer.Message)
		}
	}
	if ownerCommittedWhatThisNodeCannot(ReplEntry{Op: int32(transport.OpHeapPop), OwnerOutcome: ownerOutcomeUnknown}, outcome) {
		t.Error("a pop its owner did not commit is recognised as one the owner committed and this node cannot")
	}
	if ownerCommittedWhatThisNodeCannot(ReplEntry{Op: int32(transport.OpHeapPop), OwnerOutcome: ownerOutcomeApplied}, &applyOutcome{}) {
		t.Error("an apply with no too-large refusal is recognised as one")
	}
}
