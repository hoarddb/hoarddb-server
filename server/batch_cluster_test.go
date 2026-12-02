package server

import (
	"errors"
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/ring"
	"github.com/hoarddb/hoarddb-server/transport"
)

// The batch-request spec's cluster tests (§9 T-C1 to T-C14, and T-5, T-9,
// T-15 on a cluster). Buckets are User_<id> in testDatabase, each declaring
// Feed (fifo), Inbox (fifo) and Posts (hash), with the user's document.

// TestClusterBatchSubBatchAnswersAcrossBuilds is the rest of T-C11, on the
// coordinator's mapping: a refusal without a mark makes every write unknown,
// as does an answer count that is not the entries'; BatchNotRun, an epoch and
// a member-mismatch refusal make them not_applied; reads say nothing changed.
func TestClusterBatchSubBatchAnswersAcrossBuilds(t *testing.T) {
	items := []batchItem{{op: transport.OpFieldPush, database: "app", bucket: "b"}, {op: transport.OpFieldLen, database: "app", bucket: "b"}}
	b := &batchCoordinator{frame: transport.NewFrame(transport.OpBatch, nil), items: items,
		entries: []ReplEntry{{Op: int32(transport.OpFieldPush), Bucket: "b"}, {Op: int32(transport.OpFieldLen), Bucket: "b"}}}
	owner := ring.Node{ID: "n2"}
	outcomes := func(answers []batchAnswer) []string {
		got := make([]string, len(answers))
		for i, answer := range answers {
			var refusal ErrorResponse
			if err := bson.Unmarshal(answer.payload, &refusal); err != nil {
				t.Fatal(err)
			}
			got[i] = refusal.WriteOutcome
		}
		return got
	}
	cases := []struct {
		name string
		resp *ReplPushResponse
		err  error
		want string
	}{
		{"lost", nil, errors.New("connection reset"), outcomeUnknown},
		{"older build's mid-loop refusal", &ReplPushResponse{Success: false, Error: "bucket not found", WriteOutcome: outcomeNotApplied}, nil, outcomeUnknown},
		{"one answer short", &ReplPushResponse{Success: true, BatchAnswers: []ReplPushResponse{{Success: true}}}, nil, outcomeUnknown},
		{"batch not run", &ReplPushResponse{Success: false, BatchNotRun: true, Error: "invalid cluster token"}, nil, outcomeNotApplied},
		{"epoch", &ReplPushResponse{Success: false, Refusal: refusalEpoch, Epoch: 9}, nil, outcomeNotApplied},
		{"member mismatch", &ReplPushResponse{Success: false, Refusal: refusalMemberMismatch}, nil, outcomeNotApplied},
	}
	for _, tc := range cases {
		got := outcomes(b.subBatchAnswers(owner, []int{0, 1}, 3, tc.resp, tc.err))
		if got[0] != tc.want || got[1] != "" {
			t.Errorf("%s: outcomes %q; want %q for the write and none for the read", tc.name, got, tc.want)
		}
	}
}

// TestClusterBatchRelayedAnswerDepth is T-C12: a sub-batch answer deeper than
// the relayed limit is refused as a lone relayed answer is.
func TestClusterBatchRelayedAnswerDepth(t *testing.T) {
	deep := bson.D{{Key: "leaf", Value: 1}}
	for i := 0; i < peerAnswerDepthLimit+2; i++ {
		deep = bson.D{{Key: "n", Value: deep}}
	}
	payload := mustMarshalBatch(t, deep)
	resp := &ReplPushResponse{Success: true, BatchAnswers: []ReplPushResponse{{Success: true, Responses: []ReplResponse{{Opcode: int32(transport.OpFieldGet), Payload: payload}}}}}
	if err := refuseDeepPeerAnswer(resp); err == nil {
		t.Fatal("a deep answer inside BatchAnswers was accepted")
	}
	if err := refuseDeepPeerAnswer(&ReplPushResponse{Responses: resp.BatchAnswers[0].Responses}); err == nil {
		t.Fatal("the lone relayed scan accepted the same answer")
	}
}

// TestForwardedChainGoesOnAfterAnAppliedItem: an item answered `applied`
// (stored, write concern not met) does not stop its chain on the one-by-one
// path, as it does not on the local path (§4.3); the next item is sent, not
// answered "was not applied. Resend from item 1", which would double a push.
func TestForwardedChainGoesOnAfterAnAppliedItem(t *testing.T) {
	payload := mustMarshalBSON(t, FieldRequest{Database: batchTestDB, Bucket: "User_1", Key: "1", Field: "Feed", Data: map[string]interface{}{"n": 1}})
	items := make([]batchItem, 3)
	for i := range items {
		items[i] = batchItem{op: transport.OpFieldPush, payload: payload, database: batchTestDB, bucket: "User_1"}
	}
	sent := 0
	send := func(i int) batchAnswer {
		sent++
		if i == 0 {
			shortfall := withOutcome(outcomeApplied, errors.New("only 1 of 2 copies confirmed"))
			return answerFromFrame(errorFrame(&transport.Frame{Opcode: items[i].op}, shortfall))
		}
		return batchAnswer{opcode: transport.OpFieldPush, payload: mustMarshalBSON(t, FieldResponse{Success: true})}
	}
	answers := make(map[int]batchAnswer)
	runForwardedChain(items, []int{0, 1, 2}, send, func(i int, answer batchAnswer) { answers[i] = answer })
	if sent != 3 {
		t.Fatalf("the chain sent %d of its 3 items after an applied first item, want 3", sent)
	}
	for _, i := range []int{1, 2} {
		if got := classifyAnswer(items[i], answers[i]); got != batchItemOK {
			t.Errorf("item %d classified %q, want ok", i+1, got)
		}
	}
}
