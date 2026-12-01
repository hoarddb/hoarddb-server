package server

import (
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/transport"
)

// TestUnscopedOpcodesNameNoScope is the regression test: an opcode whose rule is not
// scoped to a database or bucket names no scope for the router either, whatever
// fields its payload carries, so it runs on the node the client reached.
func TestUnscopedOpcodesNameNoScope(t *testing.T) {
	payload, err := bson.Marshal(bson.M{"database": "app", "bucket": "users", "name": "users"})
	if err != nil {
		t.Fatalf("marshal payload: %v", err)
	}
	for op, rule := range opRules {
		if rule.Scope != ScopeNone || hasWireLayoutPayload(op) {
			continue
		}
		frame := transport.NewFrame(op, payload)
		bucket, database, err := scopeOfFrame(frame, decodeFrameMeta(frame.Payload))
		if err != nil {
			t.Errorf("%s: scopeOfFrame: %v", op, err)
			continue
		}
		if bucket != "" || database != "" {
			t.Errorf("%s has no scope in opRules but the router reads bucket %q in database %q", op, bucket, database)
		}
	}
}
