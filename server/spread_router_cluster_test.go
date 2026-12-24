package server

import (
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/transport"
)

// Tests on a cluster: the router at the doors of a node that routes.

// errorCodeOf is an error frame's code.
func errorCodeOf(t testing.TB, frame *transport.Frame) transport.ErrorCode {
	t.Helper()
	var refused ErrorResponse
	if err := bson.Unmarshal(frame.Payload, &refused); err != nil {
		t.Fatalf("decoding the error frame: %v", err)
	}
	return transport.ErrorCode(refused.Code)
}
