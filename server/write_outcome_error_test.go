package server

import (
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/transport"
)

// Step 7.4: an error for a write says whether the write was stored (spec
// §19.3.11 P4, §20.12.3).

// errorAnswerOf decodes an error frame, or fails the test when the frame is not
// one.
func errorAnswerOf(t *testing.T, frame *transport.Frame, what string) ErrorResponse {
	t.Helper()
	if frame.Opcode != transport.OpError {
		t.Fatalf("%s was answered %s, want an error: %s", what, frame.Opcode, frame.Payload)
	}
	var refusal ErrorResponse
	if err := bson.Unmarshal(frame.Payload, &refusal); err != nil {
		t.Fatalf("decoding the error for %s: %v", what, err)
	}
	return refusal
}

// requireOutcome checks an error's code and write_outcome.
func requireOutcome(t *testing.T, refusal ErrorResponse, what, outcome string, code transport.ErrorCode) {
	t.Helper()
	if refusal.WriteOutcome != outcome || transport.ErrorCode(refusal.Code) != code {
		t.Errorf("%s was answered code %d, write_outcome %q; want code %d, %q: %s",
			what, refusal.Code, refusal.WriteOutcome, code, outcome, refusal.Message)
	}
}
