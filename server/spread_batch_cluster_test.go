package server

import (
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/transport"
)

// Step 5 tests on a cluster: the doors, the failures and the log of a spread
// BATCH (spread MVP note, rev 2.1, section 5 row 5; the encryption addendum's
// S5-1).

// answerError decodes a BATCH item's ERROR answer.
func batchItemRefusal(t testing.TB, answer BatchAnswer, what string) ErrorResponse {
	t.Helper()
	return batchAnswerError(t, answer, what)
}

// TestSpreadBatchRefusesEveryItemOfADroppingCollection: once a drop has begun
// (the born set says dropping), a BATCH is refused at its first item with the
// dropping line, nothing is applied, and the rest are not run.
func TestSpreadBatchRefusesEveryItemOfADroppingCollection(t *testing.T) {
	n := spreadBatchNode(t, 6)
	if resp, err := n.s.Update(UpdateRequest{Database: "app", Bucket: "User", Key: bornDocumentID, Set: map[string]interface{}{bornDroppingField: true}, Admitted: true}); err != nil || !resp.Success {
		t.Fatalf("marking the collection dropping: %+v, %v", resp, err)
	}
	answers, refusal := decodeBatchReply(t, n.sendRaw(transport.OpBatch, spreadMarshal(t, BatchRequest{Items: []BatchItem{feedPush(t, "User", 0), feedPush(t, "User", 1), feedLenItem(t, "User", 0)}})))
	if refusal != nil {
		t.Fatalf("the batch was refused whole: %+v", refusal)
	}
	first := batchItemRefusal(t, answers[0], "the first item")
	if !strings.Contains(first.Message, "is being dropped") || first.WriteOutcome != outcomeNotApplied {
		t.Errorf("the first item answered %+v, want the dropping line and not_applied", first)
	}
	for i := 1; i < 3; i++ {
		if later := batchItemRefusal(t, answers[i], "a later item"); !strings.Contains(later.Message, "Not run") {
			t.Errorf("item %d answered %+v, want not run", i+1, later)
		}
	}
}
