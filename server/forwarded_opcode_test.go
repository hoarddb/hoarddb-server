package server

import (
	"context"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/transport"
)

// TestDispatchHandlesExactlyTheOpcodesItSaysItImplements is BUG-0561's drift
// test. An owner refuses a forwarded write by implementsOpcode before its log,
// and dispatch's default arm refuses one after it: every opcode dispatch runs
// must be in the implemented set, and the set must hold nothing dispatch
// refuses. Otherwise an owner logs and ships an opcode it then refuses, or
// refuses one it runs. Every value of the opcode byte is asked.
func TestDispatchHandlesExactlyTheOpcodesItSaysItImplements(t *testing.T) {
	s := newTestServer(t)
	implemented := 0
	for value := 0; value <= 0xFF; value++ {
		op := transport.Opcode(value)
		answer, err := s.dispatch(context.Background(), transport.NewFrame(op, nil))
		refused := err == nil && answer != nil && answer.Opcode == transport.OpError &&
			strings.Contains(string(answer.Payload), "this server does not implement it")
		switch {
		case implementsOpcode(op) && refused:
			t.Errorf("opcode 0x%02X (%s) is in the implemented set, but dispatch answers that it does not implement it", value, op)
		case !implementsOpcode(op) && !refused:
			t.Errorf("dispatch runs opcode 0x%02X (%s), which is not in the implemented set: "+
				"an owner would refuse it when forwarded although it can run it; add it to localHandlers", value, op)
		}
		if implementsOpcode(op) {
			implemented++
		}
	}
	if implemented == 0 {
		t.Fatal("the implemented set is empty")
	}
}
