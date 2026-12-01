package wire

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/peer"
)

// TestTheWriteFunnelRefusesAnOversizeUpdateBeforeAnythingIsOrdered (BUG-0946): every write of a
// node passes nodeSender.Write, so an update whose values exceed the peer bound is refused there
// with a coded INVALID_ARGUMENT before a slot is acquired or a position taken. The node is a
// zero value on purpose: a refusal that reached the owner's pair would dereference it.
func TestTheWriteFunnelRefusesAnOversizeUpdateBeforeAnythingIsOrdered(t *testing.T) {
	big := bytes.Repeat([]byte{'x'}, maxDocumentBytes/2+1)
	req := WriteRequest{Slot: 3, DBID: 7, Op: cluster.Op{
		Class: cluster.OpUpdate,
		EncID: []byte{1},
		Fields: []cluster.FieldOp{
			{FieldID: 1, OpCode: cluster.UpdateSet, Value: big},
			{FieldID: 2, OpCode: cluster.UpdateSet, Value: big},
		},
	}}
	_, err := nodeSender{node: &Node{}}.Write(context.Background(), req)
	var coded *cluster.Error
	if !errors.As(err, &coded) || coded.Code != cluster.CodeInvalidArgument {
		t.Fatalf("an update of %d bytes was answered %v, want an INVALID_ARGUMENT refusal", 2*len(big), err)
	}
	for _, want := range []string{"MiB", "Nothing was written", "pointer document"} {
		if !strings.Contains(coded.Message, want) {
			t.Errorf("the refusal does not contain %q: %s", want, coded.Message)
		}
	}
}

// TestOpPayloadBytesCountsEveryValueAnOpCarries pins what the funnel measures: ids, field
// values and guard values, the parts a client controls.
func TestOpPayloadBytesCountsEveryValueAnOpCarries(t *testing.T) {
	op := cluster.Op{
		EncID: make([]byte, 3), IDValue: make([]byte, 5),
		Fields: []cluster.FieldOp{{Value: make([]byte, 7)}, {Value: make([]byte, 11)}},
		Guard:  []cluster.GuardTerm{{Value: make([]byte, 13)}},
	}
	if got, want := opPayloadBytes(op), 3+5+7+11+13; got != want {
		t.Fatalf("opPayloadBytes = %d, want %d", got, want)
	}
}

// TestATooLargeForwardIsACodedRefusalNamingTheLimit (review finding 3): a forward the transport
// refused for its size is INVALID_ARGUMENT with the limit and the fix, not UNAVAILABLE with the
// transport's raw text.
func TestATooLargeForwardIsACodedRefusalNamingTheLimit(t *testing.T) {
	cause := fmt.Errorf("sending 17825894 bytes to n2: %w (limit 16777216)", peer.ErrTooLarge)
	err := unreachableOwner(context.Background(), cluster.CondForwardWriteUnreachable, "n2", cause)
	refusal := ringRefusalOf(err)
	if refusal.Code != cluster.CodeInvalidArgument {
		t.Fatalf("a too-large forward was refused %s: %s", refusal.Code, refusal.Message)
	}
	for _, want := range []string{"15.94 MiB", "Nothing was written", "pointer document"} {
		if !strings.Contains(refusal.Message, want) {
			t.Errorf("the refusal does not contain %q: %s", want, refusal.Message)
		}
	}
	if !errors.Is(err, peer.ErrTooLarge) {
		t.Errorf("the refusal dropped the transport cause: %v", err)
	}
}

// TestSizesNearTheLimitReadDifferently (review finding 5): a size one KiB under the limit and the
// limit itself must not print the same, so the refusal of a document just over tells the
// developer how far over it is.
func TestSizesNearTheLimitReadDifferently(t *testing.T) {
	if sizeText(maxDocumentBytes) == sizeText(maxDocumentBytes-1024) {
		t.Fatalf("%q reads the same for the limit and 1 KiB under it", sizeText(maxDocumentBytes))
	}
	if !strings.Contains(sizeText(maxDocumentBytes), "16711680 bytes") {
		t.Fatalf("the limit prints as %q, want its byte count", sizeText(maxDocumentBytes))
	}
}

// TestSizeRefusalsPrintTheUnitOnce: sizeText already carries "MiB", so a template that adds
// another reads "(15.94 MiB) MiB".
func TestSizeRefusalsPrintTheUnitOnce(t *testing.T) {
	for name, err := range map[string]error{
		"write":    writeTooLarge(17825792),
		"document": documentTooLarge("app", "files", "a", 17825792),
		"message":  messageTooLarge(),
	} {
		var coded *cluster.Error
		if !errors.As(err, &coded) {
			t.Fatalf("%s: not a coded error: %v", name, err)
		}
		if strings.Contains(coded.Message, "MiB) MiB") {
			t.Errorf("%s refusal prints the unit twice: %s", name, coded.Message)
		}
	}
}
