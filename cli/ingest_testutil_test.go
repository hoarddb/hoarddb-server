package cli

import (
	"bytes"
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"
)

// bsonDocumentBytes marshals doc to the bytes a .bson file holds.
func bsonDocumentBytes(t *testing.T, doc interface{}) []byte {
	t.Helper()
	encoded, err := bson.Marshal(doc)
	if err != nil {
		t.Fatalf("marshal fixture document: %v", err)
	}
	return encoded
}

// bsonStream concatenates documents the way a .bson file does.
func bsonStream(t *testing.T, docs ...interface{}) []byte {
	t.Helper()
	var stream bytes.Buffer
	for _, doc := range docs {
		stream.Write(bsonDocumentBytes(t, doc))
	}
	return stream.Bytes()
}
