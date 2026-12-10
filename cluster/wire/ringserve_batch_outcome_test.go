package wire

import (
	"context"
	"fmt"
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/transport"
)

// batchErrorPayloads returns the OpError payload of each answer of a RING_BATCH reply frame, nil for an
// answered operation.
func batchErrorPayloads(t *testing.T, frame *transport.Frame) [][]byte {
	t.Helper()
	if frame.Opcode != transport.OpRingReply {
		t.Fatalf("a batch whose operations all ran answered %s %x, want RING_REPLY: no frame-level error follows an operation", frame.Opcode, frame.Payload)
	}
	var reply struct {
		Answers []struct {
			Error []byte `bson:"error"`
		} `bson:"answers"`
	}
	if err := bson.Unmarshal(frame.Payload, &reply); err != nil {
		t.Fatal(err)
	}
	payloads := make([][]byte, len(reply.Answers))
	for i, answer := range reply.Answers {
		payloads[i] = answer.Error
	}
	return payloads
}

// TestABatchAnswersCarryAnOutcomePerOperation: each refused operation of a frame carries the outcome of its
// own refusal. The operations the deadline never reached are not_applied; an operation whose commit was not
// synced is unknown; and in both frames every operation was answered, so the frame is a RING_REPLY and no
// frame-level error follows an operation that started.
func TestABatchAnswersCarryAnOutcomePerOperation(t *testing.T) {
	t.Run("the not-attempted tail is not_applied", func(t *testing.T) {
		node, _ := u63Fresh(t)
		handler, err := NewRingHandler(node, u66Next, ringBatchSlowAllow{})
		if err != nil {
			t.Fatal(err)
		}
		ref, err := node.bucket(context.Background(), u30iDB, "Box")
		if err != nil {
			t.Fatal(err)
		}
		env := &u66Env{node: node, ref: ref}
		var requests []RingKeyedRequest
		for i := range 6 {
			requests = append(requests, env.doc(t, cluster.OpUpsert, fmt.Sprint("slow-", i), "x"))
		}
		payload, err := EncodeRingBatch(RingBatchRequest{Prologue: RingPrologue{DeadlineMs: 40}, Ops: ringBatchOpsOf(requests...)})
		if err != nil {
			t.Fatal(err)
		}
		frame, err := handler(context.Background(), transport.NewFrameWithID(transport.OpRingBatch, u66ID(), payload))
		if err != nil {
			t.Fatal(err)
		}
		for i, refusal := range batchErrorPayloads(t, frame) {
			if refusal == nil {
				t.Fatalf("operation %d was answered, want not attempted", i)
			}
			if word, _ := outcomeMemberOf(t, refusal); word != "not_applied" {
				t.Fatalf("operation %d answered write_outcome %q, want not_applied: %x", i, word, refusal)
			}
		}
	})
	t.Run("a commit that was not synced is unknown", func(t *testing.T) {
		box := newOutcomeBox(t)
		box.node.writer.cfg.Advancer = commitFaultAdvancer{PairAdvancer: box.node.writer.cfg.Advancer, fail: failedSyncCommit}
		payload, err := EncodeRingBatch(RingBatchRequest{Ops: ringBatchOpsOf(box.push(t, "a"))})
		if err != nil {
			t.Fatal(err)
		}
		frame, err := box.handler(context.Background(), transport.NewFrameWithID(transport.OpRingBatch, u66ID(), payload))
		if err != nil {
			t.Fatal(err)
		}
		payloads := batchErrorPayloads(t, frame)
		if len(payloads) != 1 || payloads[0] == nil {
			t.Fatalf("answers %x, want one refusal", payloads)
		}
		if word, _ := outcomeMemberOf(t, payloads[0]); word != "unknown" {
			t.Fatalf("write_outcome %q, want unknown: %x", word, payloads[0])
		}
	})
}
