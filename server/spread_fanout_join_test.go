package server

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/transport"
)

// movingPartDoor is the one-member door with one part answering as a part
// does while it moves mid fan-out: its read was sent on once already and
// found the part moved again (readMovedOnRetry).
type movingPartDoor struct {
	localSpreadDoor
	moving string
}

func (d movingPartDoor) readParts(ctx context.Context, database string, reads []partRead, held *resultBudget) []partAnswer {
	answers := d.localSpreadDoor.readParts(ctx, database, reads, held)
	for i, read := range reads {
		if read.part == d.moving {
			fireAnswerHooks(answers[i : i+1])
			answers[i] = partAnswer{err: readMovedOnRetry(database, read.part)}
		}
	}
	return answers
}

// TestFanOutRefusesWhenAPartMovesMidRead: a part whose read meets its take-over
// mid fan-out (moved on retry, or the hand-off) refuses the whole read,
// retryable and under the collection's name, with no document of the other
// parts returned: never a short count.
func TestFanOutRefusesWhenAPartMovesMidRead(t *testing.T) {
	n := newSpreadNode(t, nil)
	for i := 0; i < 50; i++ {
		if reply := n.send(transport.OpPut, InsertRequest{Database: "app", Bucket: "User", Key: fmt.Sprintf("m-%d", i), Data: map[string]interface{}{"N": int32(i)}}); reply.Opcode == transport.OpError {
			t.Fatal(refusalText(t, reply))
		}
	}
	template, err := n.s.loadSpreadTemplate("app", "User")
	if err != nil {
		t.Fatal(err)
	}
	router := spreadRouter{s: n.s, door: movingPartDoor{localSpreadDoor: localSpreadDoor{s: n.s}, moving: partName("User", spreadPartOf(t, "m-7"))}, t: template}
	for label, read := range fanOutRequests() {
		if read.op == transport.OpDumpStart {
			continue
		}
		reply := router.routeFanOut(context.Background(), transport.NewFrame(read.op, spreadMarshal(t, read.request)))
		if hook := reply.TakeWrittenHook(); hook != nil {
			hook()
		}
		text := refusalTextOrEmpty(t, reply)
		if reply.Opcode != transport.OpError || errorCodeOf(t, reply) != transport.ErrUnavailable || !strings.Contains(text, "moved to another node") ||
			!strings.Contains(text, `"User"`) || bsonNamesAPart(reply.Payload) {
			t.Errorf("%s with a part moving mid read answered %s %q, want the retry under the collection's name", label, reply.Opcode, reply.Payload)
		}
	}
	if held := n.s.queryInFlight(); held != 0 {
		t.Errorf("%d execute slots held", held)
	}
}
