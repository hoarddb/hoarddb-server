package wire

import (
	"bytes"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"
	ringwire "github.com/hoarddb/hoarddb-wire"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// outcomePayload is an OpError payload built member by member, so a test can place write_outcome
// where the codec under test must or must not accept it.
func outcomePayload(t *testing.T, members bson.D) []byte {
	t.Helper()
	raw, err := bson.Marshal(members)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func unavailableMembers(outcome any) bson.D {
	return bson.D{{Key: "code", Value: int32(cluster.CodeUnavailable)}, {Key: "message", Value: "the write may not have been applied"}, {Key: "write_outcome", Value: outcome}}
}

func notOwnerDetail() bson.D {
	return bson.D{{Key: "owner", Value: "node-b"}, {Key: "owner_addr", Value: "192.0.2.2:4433"}, {Key: "epoch", Value: int64(4)}, {Key: "slot", Value: int32(7)}}
}

// TestAnErrorPayloadWithWriteOutcomeDecodes: the member sits last in an UNAVAILABLE payload, and
// the decoder must take each of the three words. On the base the decoder refuses any member past
// detail.
func TestAnErrorPayloadWithWriteOutcomeDecodes(t *testing.T) {
	for _, word := range []string{"not_applied", "applied", "unknown"} {
		t.Run(word, func(t *testing.T) {
			refusal, err := DecodeRingError(outcomePayload(t, unavailableMembers(word)))
			if err != nil {
				t.Fatalf("an UNAVAILABLE payload with write_outcome %q was refused: %v", word, err)
			}
			if refusal.WriteOutcome != word {
				t.Fatalf("the decoded write_outcome is %q, want %q", refusal.WriteOutcome, word)
			}
			if encoded, err := EncodeRingError(refusal); err != nil || !bytes.Equal(encoded, outcomePayload(t, unavailableMembers(word))) {
				t.Fatalf("re-encoding gave %x, %v: the codec does not write the member where it reads it", encoded, err)
			}
		})
	}
}

// TestAMalformedWriteOutcomeIsRefusedByName: each malformed member is refused with text that names
// write_outcome, so a driver author reads what to fix. The base refuses these payloads too, with a
// layout sentence that does not name the member; the assertion is on the message. The positive
// control is the test above: the same payload with a good word decodes.
func TestAMalformedWriteOutcomeIsRefusedByName(t *testing.T) {
	cases := []struct {
		name    string
		payload []byte
	}{
		{"a word outside the three", outcomePayload(t, unavailableMembers("maybe"))},
		{"an empty string", outcomePayload(t, unavailableMembers(""))},
		{"a non-string", outcomePayload(t, unavailableMembers(int32(1)))},
		{"before detail", outcomePayload(t, bson.D{
			{Key: "code", Value: int32(cluster.CodeNotOwner)}, {Key: "message", Value: "slot 7 belongs to node-b"},
			{Key: "write_outcome", Value: "unknown"}, {Key: "detail", Value: notOwnerDetail()}})},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := DecodeRingError(tc.payload)
			if err == nil {
				t.Fatal("the payload was accepted")
			}
			if !strings.Contains(err.Error(), "write_outcome") {
				t.Fatalf("the refusal %q does not name write_outcome", err)
			}
		})
	}
}

// TestAnUnchangedWireDecodesTheNewFrame: a driver built on the released wire module, which drops a
// top-level member it does not know, reads a frame carrying write_outcome as the same code and
// message as the frame without it. This is what lets the server change ship before any driver does.
func TestAnUnchangedWireDecodesTheNewFrame(t *testing.T) {
	for _, word := range []string{"not_applied", "applied", "unknown"} {
		t.Run(word, func(t *testing.T) {
			without, err := ringwire.DecodeRingError(outcomePayload(t, unavailableMembers("unknown")[:2]))
			if err != nil {
				t.Fatalf("the released wire refuses the frame without the member: %v", err)
			}
			with, err := ringwire.DecodeRingError(outcomePayload(t, unavailableMembers(word)))
			if err != nil {
				t.Fatalf("the released wire refuses the frame with write_outcome %q: %v", word, err)
			}
			if with.Code != without.Code || with.Message != without.Message {
				t.Fatalf("the released wire reads %+v with the member and %+v without it", with, without)
			}
		})
	}
}

// TestTheCodecAcceptsWriteOutcomeOnAnyCode: the server writes the member on UNAVAILABLE only, and the decoder
// takes it on a NOT_OWNER too, after detail, so a later widening is not a wire change. A word outside the three
// is refused on encode as it is on decode.
func TestTheCodecAcceptsWriteOutcomeOnAnyCode(t *testing.T) {
	notOwner := RingError{Code: cluster.CodeNotOwner, Message: "slot 7 belongs to node-b",
		Detail: &cluster.Detail{Owner: "node-b", OwnerAddr: "192.0.2.2:4433", Epoch: 4, Slot: 7}, WriteOutcome: WriteNotApplied}
	payload, err := EncodeRingError(notOwner)
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := DecodeRingError(payload)
	if err != nil || decoded.WriteOutcome != WriteNotApplied || decoded.Code != cluster.CodeNotOwner {
		t.Fatalf("a NOT_OWNER with write_outcome decoded to %+v, %v", decoded, err)
	}
	if _, err := EncodeRingError(RingError{Code: cluster.CodeUnavailable, Message: "m", WriteOutcome: "applied_degraded"}); err == nil ||
		!strings.Contains(err.Error(), "write_outcome") {
		t.Fatalf("encoding applied_degraded on an error answered %v, want a refusal naming write_outcome", err)
	}
	// The released wire reads the frame this codec writes.
	for _, word := range []string{WriteNotApplied, WriteApplied, WriteUnknown} {
		frame, err := EncodeRingError(RingError{Code: cluster.CodeUnavailable, Message: "the write may not have been applied", WriteOutcome: word})
		if err != nil {
			t.Fatal(err)
		}
		read, err := ringwire.DecodeRingError(frame)
		if err != nil || uint16(read.Code) != uint16(cluster.CodeUnavailable) || read.Message != "the write may not have been applied" {
			t.Fatalf("the released wire read the server's frame with write_outcome %q as %+v, %v", word, read, err)
		}
	}
}
