package server

import (
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/transport"
)

// Owner ruling 53 (option C), exit (i): a holder that refused a create of
// another incarnation stalls the sender's stream (10a.6, review M-7). When that
// sender's stream carries a drop of the refused incarnation, the stall ends on
// its own: the holder never applies the stuck create, its another_incarnation
// record is gone, and replication from the sender resumes for every bucket.
// Nothing is lost — the holder's copy is another incarnation, and it keeps it.

// errorMessageOf decodes an error frame's message.
func errorMessageOf(t *testing.T, frame *transport.Frame) string {
	t.Helper()
	var refusal ErrorResponse
	if err := bson.Unmarshal(frame.Payload, &refusal); err != nil {
		t.Fatalf("decoding an error frame: %v", err)
	}
	return refusal.Message
}
