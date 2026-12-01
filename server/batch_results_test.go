package server

import (
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/transport"
)

// wireResult is one entry of a bulk answer's results (build doc BD-5).
type wireResult struct {
	ID           string `bson:"id"`
	WriteOutcome string `bson:"write_outcome"`
	Code         int32  `bson:"code"`
	Message      string `bson:"message"`
}

// wireBatchAnswer is what a BATCH_PUT_OK or BATCH_UPSERT_OK carries.
type wireBatchAnswer struct {
	IDs     []string     `bson:"ids"`
	Count   int32        `bson:"count"`
	Success bool         `bson:"success"`
	Results []wireResult `bson:"results"`
}

func decodeBatchAnswer(t *testing.T, frame *transport.Frame, want transport.Opcode) wireBatchAnswer {
	t.Helper()
	if frame.Opcode != want {
		t.Fatalf("answered %s, want %s: %s", frame.Opcode, want, frame.Payload)
	}
	var answer wireBatchAnswer
	if err := bson.Unmarshal(frame.Payload, &answer); err != nil {
		t.Fatalf("decoding the %s answer: %v", want, err)
	}
	return answer
}

// TestBatchResultsOnePerPosition: a BATCH_PUT of three new ids answers three
// applied results carrying their ids, and three ids.
func TestBatchResultsOnePerPosition(t *testing.T) {
	s := newTestServer(t)
	handler := NewHandler(s)
	handlerSend(t, handler, transport.OpCreateDB, CreateDatabaseRequest{Name: "app"})
	handlerSend(t, handler, transport.OpCreateBucket, CreateBucketRequest{Database: "app", Name: "docs", Type: BucketTypeHash})

	request := BatchInsertRequest{Database: "app", Bucket: "docs", Data: []map[string]interface{}{
		{"_id_": "x", "v": int32(1)}, {"_id_": "y", "v": int32(2)}, {"_id_": "z", "v": int32(3)},
	}}
	answer := decodeBatchAnswer(t, sendOrderFrame(t, rootSession(), handler, transport.OpBatchPut, mustMarshalBSON(t, request)), transport.OpBatchPutOK)
	if len(answer.IDs) != 3 || len(answer.Results) != 3 {
		t.Fatalf("ids %v, results %+v, want three of each", answer.IDs, answer.Results)
	}
	for index, want := range []string{"x", "y", "z"} {
		entry := answer.Results[index]
		if entry.ID != want || entry.WriteOutcome != outcomeApplied || entry.Code != 0 {
			t.Errorf("results[%d] = %+v, want applied for %q with no code", index, entry, want)
		}
	}
}
