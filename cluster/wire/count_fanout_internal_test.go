package wire

import (
	"errors"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/transport"
)

// TestSlotCountAnswerIsACountOrARefusal pins the two bodies of a SLOT_COUNT_REPLY: the spec's
// {count} document and the refusal form that starts with the marker byte 1, which a count document
// (its first byte is its length) never does.
func TestSlotCountAnswerIsACountOrARefusal(t *testing.T) {
	counted, err := EncodeSlotCountReply(SlotCountReply{Count: 1 << 33})
	if err != nil {
		t.Fatal(err)
	}
	if counted[0] == forwardRefused {
		t.Fatalf("a count body starts with %d, the refusal marker", counted[0])
	}
	if got, err := decodeSlotCountAnswer(counted); err != nil || got != 1<<33 {
		t.Fatalf("decoding a count body = %d, %v; want %d", got, err, int64(1)<<33)
	}
	refusal := &cluster.Error{Code: cluster.CodeNotOwner, Message: "not mine"}
	_, err = decodeSlotCountAnswer(EncodeForwardRefusal(refusal))
	var coded *cluster.Error
	if !errors.As(err, &coded) || coded.Code != cluster.CodeNotOwner || coded.Message != "not mine" {
		t.Fatalf("decoding a refusal body: %v; want NOT_OWNER %q", err, "not mine")
	}
}

// TestABuildWithoutSlotCountIsRefusedByName: an owner that predates the kind answers the peer
// protocol's invalid-kind error; the count turns it into a refusal that names the owner and the
// fix, never into a count of the other nodes.
func TestABuildWithoutSlotCountIsRefusedByName(t *testing.T) {
	old := &transport.WireError{Code: transport.ErrInternal, Message: "INVALID_ARGUMENT: the data channel of this node does not serve kind 0x10"}
	err := slotCountNotServed("n2", old)
	var coded *cluster.Error
	if !errors.As(err, &coded) || coded.Code != cluster.CodeUnavailable {
		t.Fatalf("slotCountNotServed = %v; want an UNAVAILABLE refusal", err)
	}
	for _, want := range []string{"n2", "'nodes'", "upgrade every member"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("the refusal %q does not contain %q", err, want)
		}
	}
	if other := slotCountNotServed("n2", errors.New("connection reset")); other != nil {
		t.Errorf("a connection error was taken for a build without SLOT_COUNT: %v", other)
	}
}
