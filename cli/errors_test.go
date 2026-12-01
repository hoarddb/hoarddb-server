package cli

import (
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"
)

func mustMarshal(t *testing.T, document interface{}) []byte {
	t.Helper()
	payload, err := bson.Marshal(document)
	if err != nil {
		t.Fatalf("marshal %T: %v", document, err)
	}
	return payload
}
