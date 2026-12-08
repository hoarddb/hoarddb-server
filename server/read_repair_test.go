package server

import (
	"fmt"
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"
)

func docField(t *testing.T, data []byte, field string) string {
	t.Helper()
	var doc map[string]interface{}
	if err := bson.Unmarshal(data, &doc); err != nil {
		t.Fatalf("decode doc: %v", err)
	}
	return fmt.Sprintf("%v", doc[field])
}
