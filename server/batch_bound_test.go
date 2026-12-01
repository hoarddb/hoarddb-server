package server

import (
	"bytes"
	"fmt"
	"log/slog"
	"regexp"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/storage"
)

// longHexRun matches the storage key the old refusal leaked to the client.
var longHexRun = regexp.MustCompile(`[0-9a-f]{16,}`)

// TestOverBudgetBatchRefusalSaysWhatToDo defends CLAUDE.md rule 3:
// a batch over the store's atomic bound is refused whole, and the client text
// names the bound, says nothing was written, says what to send instead, and
// keeps the sentinel that ingest matches to halve a batch. The hex storage key
// belongs in the server log.
func TestOverBudgetBatchRefusalSaysWhatToDo(t *testing.T) {
	engines := []BucketType{BucketTypeHash, BucketTypeBTree, BucketTypeFIFO, BucketTypeLIFO, BucketTypeHeap}
	for _, engine := range engines {
		t.Run(string(engine), func(t *testing.T) {
			s := newTestServerFloorMemtable(t)
			createTestBucket(t, s, "app", "big", engine)

			payload := strings.Repeat("x", 100*1024)
			documents := make([]map[string]interface{}, 60)
			for i := range documents {
				documents[i] = map[string]interface{}{"_id_": fmt.Sprintf("k%03d", i), "body": payload}
			}
			refusal, err := s.BatchInsert(BatchInsertRequest{Database: "app", Bucket: "big", Data: documents})
			if err != nil {
				t.Fatalf("BatchInsert error = %v, want an in-band refusal", err)
			}
			if refusal.Success {
				t.Fatal("60 x 100 KiB was accepted; the atomic bound is about 5 MB")
			}

			byteBound := groupThousands(int(s.kv.MaxBatchBytes()))
			for _, want := range []string{
				storage.ErrBatchTooLarge.Error(),
				byteBound,
				"none of it was written",
				"Send fewer or smaller documents",
				"hoarddb ingest",
			} {
				if !strings.Contains(refusal.Message, want) {
					t.Errorf("refusal %q does not contain %q", refusal.Message, want)
				}
			}
			if hexKey := longHexRun.FindString(refusal.Message); hexKey != "" {
				t.Errorf("refusal shows the storage key %q to the client; it belongs in the log", hexKey)
			}
		})
	}
}

// TestEntryCountRefusalSaysTheEntryCountBound: for small documents the entry
// count, not the byte count, is what a batch runs out of first, so a caller told
// only about bytes would shrink the wrong thing.
func TestEntryCountRefusalSaysTheEntryCountBound(t *testing.T) {
	s := newTestServerFloorMemtable(t)
	createTestBucket(t, s, "app", "tiny", BucketTypeHash)

	documents := make([]map[string]interface{}, 60000)
	for i := range documents {
		documents[i] = map[string]interface{}{"_id_": fmt.Sprintf("k%06d", i), "n": int32(i)}
	}
	refusal, err := s.BatchInsert(BatchInsertRequest{Database: "app", Bucket: "tiny", Data: documents})
	if err != nil {
		t.Fatalf("BatchInsert error = %v, want an in-band refusal", err)
	}
	if refusal.Success {
		t.Fatal("60,000 small documents were accepted in one batch; the entry bound is about 52,000")
	}
	for _, want := range []string{
		storage.ErrBatchTooLarge.Error(),
		"none of it was written",
		"entries",
		"Send fewer",
	} {
		if !strings.Contains(refusal.Message, want) {
			t.Errorf("refusal %q does not contain %q", refusal.Message, want)
		}
	}
	if !strings.Contains(refusal.Message, "entry-count") {
		t.Errorf("refusal %q does not say the entry-count bound was the one reached", refusal.Message)
	}
	if hexKey := longHexRun.FindString(refusal.Message); hexKey != "" {
		t.Errorf("refusal shows the storage key %q to the client", hexKey)
	}
}

// TestOverBudgetBatchRefusalLogsTheStorageKey: the key left the client's message
// for the server log, where an operator can still find where the batch stopped.
func TestOverBudgetBatchRefusalLogsTheStorageKey(t *testing.T) {
	s := newTestServerFloorMemtable(t)
	var logged bytes.Buffer
	s.logger = slog.New(slog.NewTextHandler(&logged, nil))
	createTestBucket(t, s, "app", "big", BucketTypeHash)

	payload := strings.Repeat("x", 100*1024)
	documents := make([]map[string]interface{}, 60)
	for i := range documents {
		documents[i] = map[string]interface{}{"_id_": fmt.Sprintf("k%03d", i), "body": payload}
	}
	if _, err := s.BatchInsert(BatchInsertRequest{Database: "app", Bucket: "big", Data: documents}); err != nil {
		t.Fatalf("BatchInsert error = %v", err)
	}
	for _, want := range []string{"level=WARN", "database=app", "bucket=big", "count=60", "reached at key"} {
		if !strings.Contains(logged.String(), want) {
			t.Errorf("log %q does not contain %q", logged.String(), want)
		}
	}
}

// TestBatchOverFiveMBCommitsWholeAtTheDefaultMemtable: the shipped 128 MiB
// memtable bounds a batch at about 20 MB, so the 6 MB batch the 32 MiB floor
// refuses commits, all of it.
func TestBatchOverFiveMBCommitsWholeAtTheDefaultMemtable(t *testing.T) {
	s := newTestServer(t)
	createTestBucket(t, s, "app", "big", BucketTypeHash)

	payload := strings.Repeat("x", 100*1024)
	documents := make([]map[string]interface{}, 60)
	for i := range documents {
		documents[i] = map[string]interface{}{"_id_": fmt.Sprintf("k%03d", i), "body": payload}
	}
	response, err := s.BatchInsert(BatchInsertRequest{Database: "app", Bucket: "big", Data: documents})
	if err != nil {
		t.Fatalf("BatchInsert error = %v", err)
	}
	if !response.Success || response.Count != 60 {
		t.Fatalf("60 x 100 KiB at the default memtable: success=%v count=%d message=%q, want all 60 committed", response.Success, response.Count, response.Message)
	}
}

// smallDocumentBatch is count small documents, the shape that reaches the
// store's entry-count bound before its byte bound.
func smallDocumentBatch(database, bucket string, count int) BatchInsertRequest {
	documents := make([]map[string]interface{}, count)
	for i := range documents {
		documents[i] = map[string]interface{}{"_id_": fmt.Sprintf("k%06d", i), "n": int32(i)}
	}
	return BatchInsertRequest{Database: database, Bucket: bucket, Data: documents, WriteConcern: "all"}
}
