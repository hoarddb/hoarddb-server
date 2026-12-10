package wire

import (
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/transport"
)

// TestTheClassHookSeesOneOperationPerKeyedBatchAndGetMany: the class hook fires once for
// every operation the handler admits, in request order — a lone keyed request, each operation
// of a RING_BATCH and each key of a RING_GET_MANY. All three paths admit through
// admitIn, so one hook there counts them all and a refused operation is still counted: it was
// attempted.
func TestTheClassHookSeesOneOperationPerKeyedBatchAndGetMany(t *testing.T) {
	node, _ := u63Fresh(t)
	var seen []RingClass
	node.cfg.ClassObserved = func(class RingClass) { seen = append(seen, class) }
	env := u66ServeWith(t, node)
	c := env.login(t)

	// One keyed read, on a bucket this session may read.
	keyed := *env.read(t, RingClassGet, "b1", "", 0).Read
	if frame := c.keyed(RingKeyedRequest{Read: &keyed}); frame.Opcode != transport.OpRingReply {
		t.Fatalf("the keyed get was answered %s, want RING_REPLY", frame.Opcode)
	}

	// Two batch operations of two different classes.
	batch := RingBatchRequest{Ops: ringBatchOpsOf(env.doc(t, cluster.OpInsert, "u1", "one"), env.doc(t, cluster.OpUpsert, "u2", "two"))}
	if frame := c.batch(batch); frame.Opcode != transport.OpRingReply {
		t.Fatalf("the batch was answered %s, want RING_REPLY", frame.Opcode)
	}

	// Three get-many keys: get, get_fields, get.
	fields := env.read(t, RingClassGetFields, "b1", "", 0).Read
	fields.Fields = []string{"Name"}
	many := RingGetManyRequest{Reads: []RingRead{
		*env.read(t, RingClassGet, "b1", "", 0).Read,
		*fields,
		*env.read(t, RingClassGet, "absent", "", 0).Read,
	}}
	payload, err := EncodeRingGetMany(many)
	if err != nil {
		t.Fatalf("encoding the get-many: %v", err)
	}
	if frame := c.send(transport.OpRingGetMany, u66ID(), payload); frame.Opcode != transport.OpRingReply {
		t.Fatalf("the get-many was answered %s, want RING_REPLY", frame.Opcode)
	}

	want := []RingClass{RingClassGet, cluster.OpInsert, cluster.OpUpsert, RingClassGet, RingClassGetFields, RingClassGet}
	if len(seen) != len(want) {
		t.Fatalf("the class hook saw %d operations, want %d: %x", len(seen), len(want), seen)
	}
	for i := range want {
		if seen[i] != want[i] {
			t.Errorf("operation %d of the hook was class 0x%02x, want 0x%02x: %x", i, seen[i], want[i], seen)
		}
	}
}

// TestAnUndecodableFrameCountsTheCodeTheClientIsTold: a RING_KEYED payload too short to decode
// is answered INVALID_ARGUMENT, and INVALID_ARGUMENT is the code the refusal hook is told
// : the counter counts what the client was told, not what the decoder said internally.
func TestAnUndecodableFrameCountsTheCodeTheClientIsTold(t *testing.T) {
	node, _ := u63Fresh(t)
	var codes []cluster.Code
	node.cfg.RefusalObserved = func(code cluster.Code) { codes = append(codes, code) }
	env := u66ServeWith(t, node)
	c := env.login(t)

	u66Refusal(t, c.send(transport.OpRingKeyed, u66ID(), []byte{0x01}), cluster.CodeInvalidArgument)

	if len(codes) != 1 {
		t.Fatalf("the refusal hook was told %d refusals for one refused frame, want 1: %v", len(codes), codes)
	}
	if codes[0] != cluster.CodeInvalidArgument {
		t.Errorf("the refusal hook was told %s, want INVALID_ARGUMENT, the code the frame answered", codes[0])
	}
}
