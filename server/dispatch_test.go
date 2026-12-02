package server

import (
	"context"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/transport"
)

// TestUnsupportedOpcodeMessageUsesReadableRequestID: the request id is
// 16 bytes, and the refusal must print it the way the server log does (hex),
// not as a decimal byte array (BUG-0262).
func TestUnsupportedOpcodeMessageUsesReadableRequestID(t *testing.T) {
	s := newTestServer(t)
	const unassignedOpcode = transport.Opcode(0x7F)
	frame := transport.NewFrame(unassignedOpcode, nil)

	resp, err := s.dispatch(rootContext(), frame)
	if err != nil {
		t.Fatalf("dispatching an unknown opcode returned a transport error: %v", err)
	}
	if resp.Opcode != transport.OpError {
		t.Fatalf("unknown opcode answered %s, want OpError", resp.Opcode)
	}
	var refusal ErrorResponse
	if err := bson.Unmarshal(resp.Payload, &refusal); err != nil {
		t.Fatalf("decode refusal: %v", err)
	}

	if !strings.Contains(refusal.Message, "unsupported opcode 0x7F") {
		t.Errorf("refusal %q no longer names the opcode the CLI matches on", refusal.Message)
	}
	if !strings.Contains(refusal.Message, frame.RequestIDString()) {
		t.Errorf("refusal %q does not carry the request id %s as the log prints it", refusal.Message, frame.RequestIDString())
	}
	if strings.Contains(refusal.Message, "[") {
		t.Errorf("refusal %q prints the request id as a byte array", refusal.Message)
	}
}

// TestUnsupportedOpcodeIsNotInternal is BUG-0735: a frame for an opcode this
// build does not run is a request from a newer build, not a server fault, so it
// is answered UNSUPPORTED_VERSION with the build and the fix in the sentence.
// INTERNAL is the one code a driver never retries, and both the dispatcher and
// the authorization layer's default deny used to answer it.
func TestUnsupportedOpcodeIsNotInternal(t *testing.T) {
	s := newTestServer(t)
	const unassignedOpcode = transport.Opcode(0x7F)

	answer, err := s.dispatch(rootContext(), transport.NewFrame(unassignedOpcode, nil))
	if err != nil {
		t.Fatalf("dispatching an unknown opcode returned a transport error: %v", err)
	}
	refusal := refusalOf(t, answer)
	if got := transport.ErrorCode(refusal.Code); got != transport.ErrUnsupportedVersion {
		t.Errorf("an unknown opcode is answered %s, want %s: a newer client meets an older build, not a server fault, and a driver never retries %s",
			got, transport.ErrUnsupportedVersion, transport.ErrInternal)
	}
	for _, want := range []string{"unsupported opcode 0x7F", "version=", "upgrade"} {
		if !strings.Contains(refusal.Message, want) {
			t.Errorf("refusal %q does not say %q", refusal.Message, want)
		}
	}

	// The authorization layer refuses an opcode it has no rule for before the
	// dispatcher is reached, which is the voice a real older node answers in
	// (cli/storefields.go). It must name the same code and the same fix.
	ctx := transport.WithSession(context.Background(), &transport.Session{})
	err = s.authorize(ctx, transport.NewFrame(unassignedOpcode, nil))
	if err == nil {
		t.Fatal("the authorization layer accepted an opcode with no rule")
	}
	if got := codeFor(err); got != transport.ErrUnsupportedVersion {
		t.Errorf("the default deny of an unknown opcode is answered %s, want %s: %v", got, transport.ErrUnsupportedVersion, err)
	}
	for _, want := range []string{"no authorization rule is declared for opcode 0x7F", "version=", "upgrade"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("the default deny %q does not say %q", err, want)
		}
	}
}

// TestAnUnknownOpcodeOnARingNodeIsNotInternal is BUG-0735's wire half and
// runs on ring mode: a ring client whose build sends an opcode this node does
// not know (a newer ring verb, or a value no build runs) reaches the
// authorization gate first, and its default deny used to answer INTERNAL. It
// is answered UNSUPPORTED_VERSION, naming the opcode, the build and the fix.
func TestAnUnknownOpcodeOnARingNodeIsNotInternal(t *testing.T) {
	qs, addr := newTCPEnabledServer(t, nil)
	if qs.ringNode == nil {
		t.Fatal("the server opened no entry-ring node: the ring handler is not in the frame's path")
	}
	client := dialTCPServer(t, addr)
	client.login()

	refusal := refusalOf(t, client.ringSend(transport.Opcode(0x7F), nil))
	if got := transport.ErrorCode(refusal.Code); got != transport.ErrUnsupportedVersion {
		t.Errorf("an unknown opcode on a ring node is answered %s, want %s: the request is from a newer build, and INTERNAL is the code a driver never retries",
			got, transport.ErrUnsupportedVersion)
	}
	if refusal.WriteOutcome != "" {
		t.Errorf("a refused frame that never reached a store carries write_outcome %q", refusal.WriteOutcome)
	}
	for _, want := range []string{"opcode 0x7F", "version=", "upgrade"} {
		if !strings.Contains(refusal.Message, want) {
			t.Errorf("refusal %q does not say %q", refusal.Message, want)
		}
	}
}
