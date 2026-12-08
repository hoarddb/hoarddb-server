package transport

import (
	"errors"
	"testing"
)

// TestReadIndexKindsRoundTripOnTheControlChannel (final review F4): READ_INDEX_REQ and
// READ_INDEX_REPLY are control-channel kinds 0x31 and 0x32 whose bodies decode back to what was
// encoded, and a body of the wrong length is refused.
func TestReadIndexKindsRoundTripOnTheControlChannel(t *testing.T) {
	if KindReadIndexReq != 0x31 || KindReadIndexReply != 0x32 {
		t.Fatalf("read index kinds are 0x%02x and 0x%02x, want 0x31 and 0x32", KindReadIndexReq, KindReadIndexReply)
	}
	for _, sent := range []ControlMessage{ReadIndexReq{Nonce: 7}, ReadIndexReply{Nonce: 7, ReadIndex: 1 << 40}} {
		if channel, ok := KindChannel(sent.controlKind()); !ok || channel != ChannelControl {
			t.Fatalf("%T is on %v (registered %v), want the control channel", sent, channel, ok)
		}
		payload, err := EncodeControl(Envelope{Epoch: 3, StateSeq: 9}, sent)
		if err != nil {
			t.Fatal(err)
		}
		_, got, err := DecodeControl(payload)
		if err != nil {
			t.Fatalf("decoding %T: %v", sent, err)
		}
		if got != sent {
			t.Fatalf("decoded %+v, sent %+v", got, sent)
		}
		if _, err := decodeControlBody(sent.controlKind(), payload[EnvelopeSize+1:]); !errors.Is(err, ErrControlBody) {
			t.Fatalf("a short %T body was not refused: %v", sent, err)
		}
	}
}
