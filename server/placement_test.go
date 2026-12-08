package server

import (
	"encoding/hex"
	"testing"
)

// TestPlacementKeyIsTheFrozenEncoding pins the bytes the ring hashes for a
// bucket to the frozen (database, bucket) encoding (entity-placement §A.3,
// Q4; storage/testdata/slot-vectors.json). The hex strings are copied from
// that vector file, not produced by the code under test: a changed encoding
// moves every bucket of every cluster, so it must fail here.
func TestPlacementKeyIsTheFrozenEncoding(t *testing.T) {
	for _, vector := range []struct {
		database, bucket, keyHex string
	}{
		{database: "app", bucket: "users", keyHex: "03617070057573657273"},
		{database: "ab", bucket: "c", keyHex: "0261620163"},
		{database: "a", bucket: "bc", keyHex: "0161026263"},
		{database: "app", bucket: "sessions", keyHex: "036170700873657373696f6e73"},
	} {
		got := hex.EncodeToString([]byte(placementOf(vector.database, vector.bucket).encoded))
		if got != vector.keyHex {
			t.Errorf("placementOf(%q, %q) = %s, want %s", vector.database, vector.bucket, got, vector.keyHex)
		}
	}
}
