package wire

import (
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// codeSnapshotEnded is SNAPSHOT_ENDED's number on the wire, written out so the
// test names the wire value a driver matches on, not the constant.
const codeSnapshotEnded cluster.Code = 0x2D

// TestSnapshotEndedCodeRegistered: [GUARD a read through an ended dump snapshot reaches a client as
// SNAPSHOT_ENDED (0x2D), the one code that says the dump must start again, not as UNAVAILABLE,
// which a driver retries, nor as INTERNAL]. The refusal is built for every reason, answered as a
// ring error frame and decoded again.
func TestSnapshotEndedCodeRegistered(t *testing.T) {
	if !ringCodeRegistered(codeSnapshotEnded) {
		t.Fatalf("code 0x%02X is not in the ring code registry", uint16(codeSnapshotEnded))
	}
	if name := codeSnapshotEnded.String(); name != "SNAPSHOT_ENDED" {
		t.Fatalf("code 0x%02X is named %s, want SNAPSHOT_ENDED", uint16(codeSnapshotEnded), name)
	}
	for _, reason := range []endReason{endUnknown, endClosed, endMaxAge, endIdle, endEpoch, endReleased, endWrites, endStopped} {
		refusal := ringRefusalOf(dumpPinEnded("n1", dumpID(1), dumpPinEnd{reason: reason}))
		if refusal.Code != codeSnapshotEnded {
			t.Errorf("a read through a snapshot ended for %s is answered %s, want SNAPSHOT_ENDED", reason.metric(), refusal.Code)
			continue
		}
		payload, err := EncodeRingError(refusal)
		if err != nil {
			t.Fatalf("encoding the %s refusal: %v", reason.metric(), err)
		}
		decoded, err := DecodeRingError(payload)
		if err != nil {
			t.Fatalf("decoding the %s refusal: %v", reason.metric(), err)
		}
		if decoded.Code != codeSnapshotEnded || decoded.Message != refusal.Message {
			t.Errorf("the %s refusal decodes as %s %q, want SNAPSHOT_ENDED %q", reason.metric(), decoded.Code, decoded.Message, refusal.Message)
		}
	}
}
