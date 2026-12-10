package wire

import (
	"errors"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/transport"
)

// TestABuildWithoutSlotListIsRefusedByName: an owner that predates the kind answers the peer
// protocol's invalid-kind error; the listing turns it into a refusal that names the owner and the
// fix, never into a list of the other nodes.
func TestABuildWithoutSlotListIsRefusedByName(t *testing.T) {
	old := &transport.WireError{Code: transport.ErrInternal, Message: "INVALID_ARGUMENT: the data channel of this node does not serve kind 0x0e"}
	err := slotListNotServed("n2", old)
	var coded *cluster.Error
	if !errors.As(err, &coded) || coded.Code != cluster.CodeUnavailable {
		t.Fatalf("slotListNotServed = %v; want an UNAVAILABLE refusal", err)
	}
	for _, want := range []string{"n2", "'nodes'", "upgrade every member"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("the refusal %q does not contain %q", err, want)
		}
	}
	if other := slotListNotServed("n2", errors.New("connection reset")); other != nil {
		t.Errorf("a connection error was taken for a build without SLOT_LIST: %v", other)
	}
}

func slotListAnswerOf(t *testing.T, bodyBytes int) (answer, bareBSON []byte) {
	t.Helper()
	entries, err := AppendSlotRecord(nil, SlotRecord{Slot: 1, EncID: []byte{1}, Body: make([]byte, bodyBytes)})
	if err != nil {
		t.Fatal(err)
	}
	reply := SlotListReply{Entries: entries, More: bodyBytes%2 == 0}
	if bareBSON, err = EncodeSlotListReply(reply); err != nil {
		t.Fatal(err)
	}
	if answer, err = EncodeSlotListAnswer(reply); err != nil {
		t.Fatal(err)
	}
	return answer, bareBSON
}

// TestASlotListAnswerStartsWithItsStatusByteWhateverItsLength: every SLOT_LIST_REPLY is
// [status:1] then a body (conventions 6.3), so no length of reply, including one whose BSON
// length prefix begins with the byte 1, can be read as a refusal.
func TestASlotListAnswerStartsWithItsStatusByteWhateverItsLength(t *testing.T) {
	sawLengthStartingWithOne := false
	for bodyBytes := 0; bodyBytes < 700; bodyBytes++ {
		answer, bare := slotListAnswerOf(t, bodyBytes)
		sawLengthStartingWithOne = sawLengthStartingWithOne || bare[0] == forwardRefused
		if answer[0] != slotListAnswered {
			t.Fatalf("a %d-byte answer starts with status %d, want %d", len(answer), answer[0], slotListAnswered)
		}
		got, err := decodeSlotListAnswer(answer)
		if err != nil {
			t.Fatalf("a %d-byte answer was refused: %v", len(answer), err)
		}
		if len(got.Entries) != 1 || got.Entries[0].Slot != 1 || len(got.Entries[0].Body) != bodyBytes || got.More != (bodyBytes%2 == 0) {
			t.Fatalf("a %d-byte answer decoded to %+v", len(answer), got)
		}
	}
	if !sawLengthStartingWithOne {
		t.Fatal("no reply document of up to 700 body bytes starts with the byte 1; the test does not cover the old ambiguous case")
	}
}

// TestASlotListRefusalKeepsItsCodeAndWords: the refusal form is the forwards' [1][code:2][len:4][msg].
func TestASlotListRefusalKeepsItsCodeAndWords(t *testing.T) {
	sent := &cluster.Error{Code: cluster.CodeNotOwner, Message: "n2 does not own slot 7. Run 'nodes' to see the owners"}
	_, err := decodeSlotListAnswer(EncodeForwardRefusal(sent))
	var got *cluster.Error
	if !errors.As(err, &got) || got.Code != sent.Code || got.Message != sent.Message {
		t.Fatalf("the refusal decoded to %v, want code %v and %q", err, sent.Code, sent.Message)
	}
}

// TestASlotListAnswerThatIsNeitherFormIsRefusedWithAnError: an empty body, an unknown status, a
// bare BSON document with no status byte (a reply in the unframed form) and a truncated or padded
// refusal all fail; none is read as entries.
func TestASlotListAnswerThatIsNeitherFormIsRefusedWithAnError(t *testing.T) {
	refusal := EncodeForwardRefusal(&cluster.Error{Code: cluster.CodeStaleEpoch, Message: "stale"})
	cases := map[string][]byte{
		"empty":                       nil,
		"unknown status":              {2, 0, 0},
		"truncated refusal":           refusal[:len(refusal)-1],
		"refusal with trailing bytes": append(append([]byte(nil), refusal...), 0),
		"status only":                 {slotListRefused},
	}
	for bodyBytes := 0; bodyBytes < 700; bodyBytes++ {
		_, bare := slotListAnswerOf(t, bodyBytes)
		if _, err := decodeSlotListAnswer(bare); err == nil {
			t.Fatalf("a %d-byte reply with no status byte was accepted", len(bare))
		}
	}
	for name, body := range cases {
		if _, err := decodeSlotListAnswer(body); err == nil {
			t.Errorf("%s: %x was accepted", name, body)
		}
	}
}
