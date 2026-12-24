package wire

import (
	"context"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"
	"github.com/hoarddb/hoarddb-bson/bson/bsontype"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/store"
)

// valueThenElement is typed followed by one string element named key: the bytes parse as BSON,
// and a document that stored them would hold the key twice.
func valueThenElement(t *testing.T, typed []byte, key string) []byte {
	t.Helper()
	longer := append(append([]byte(nil), typed...), byte(bsontype.String))
	longer = append(append(longer, key...), 0)
	return append(longer, typedValue(t, "junk")[1:]...)
}

// storedBody is the stored document's bytes, or the reason it could not be read.
func storedBody(world *expandWorld, id string) string {
	document, err := world.server.node.Get(context.Background(), u30iDB, "Typed", id)
	if err != nil {
		return "no document: " + err.Error()
	}
	return string(document.Body)
}

// TestARawWriteOfTwoValuesForOneFieldIsRefused: [BUG-1274 a value is one value: further bytes
// after it are refused by every door and operator that takes a ring client's bytes, and nothing
// is written].
func TestARawWriteOfTwoValuesForOneFieldIsRefused(t *testing.T) {
	world, ctx := typedFieldsWorld(t)
	node := world.server.node
	if _, err := node.Insert(ctx, u30iDB, "Typed", bson.D{{Key: "_id_", Value: "seeded"}, {Key: "Age", Value: int64(30)}, {Key: "Tags", Value: bson.A{"a"}}}); err != nil {
		t.Fatal(err)
	}
	ref := world.bucket(t, "Typed")
	fieldID := func(name string) uint16 {
		entry, ok := entryNamed(ref.table, name)
		if !ok {
			t.Fatalf("Typed declares no %s", name)
		}
		return entry.ID
	}
	opFor := func(class byte, id string) cluster.Op {
		encID, err := store.EncodeComponent(id)
		if err != nil {
			t.Fatal(err)
		}
		op := ref.template()
		op.Class, op.EncID = class, encID
		return op
	}
	refused := func(t *testing.T, err error) {
		t.Helper()
		if err == nil {
			t.Error("the write was taken")
			return
		}
		text := refusalText(t, err, cluster.CodeInvalidArgument)
		if !strings.Contains(text, "bytes that are not part of it") || !strings.HasSuffix(text, "Send the type byte then the BSON bytes of one value") {
			t.Errorf("the refusal does not say what to fix:\n%s", text)
		}
	}

	null := []byte{byte(bsontype.Null)}
	values := []struct {
		name, field string
		typed       []byte
	}{
		{"null", "Age", null},
		{"int", "Age", typedValue(t, int64(36))},
		{"string", "Name", typedValue(t, "Ada")},
		{"any", "Anything", typedValue(t, true)},
	}
	batcher := &ringServer{node: node, authz: u70AllowAll{}, resultBudget: maxRingBatchBudget, elementCeiling: maxResultBytes + ringReplyEnvelopeBytes,
		batchWorkers: newBatchWorkerPool(batchWorkerIdle)}
	documentDoors := []struct {
		name  string
		class byte
		send  func(op cluster.Op, request byte) error
	}{
		{"insert", cluster.OpInsert, func(op cluster.Op, _ byte) error {
			_, err := world.server.writeDocument(ctx, ref, ref.template(), op, writeOptions{})
			return err
		}},
		{"upsert", cluster.OpUpsert, func(op cluster.Op, _ byte) error {
			_, err := world.server.writeDocument(ctx, ref, ref.template(), op, writeOptions{})
			return err
		}},
		{"batch", cluster.OpInsert, func(op cluster.Op, request byte) error {
			reply := batcher.serveBatch(ctx, [16]byte{0x12, 0x74, request}, RingBatchRequest{Ops: []cluster.Op{op}})
			if len(reply.Answers) != 1 {
				t.Fatalf("a batch of one answered %+v", reply)
			}
			if refusal := reply.Answers[0].Error; refusal != nil {
				return &cluster.Error{Code: refusal.Code, Message: refusal.Message}
			}
			return nil
		}},
	}
	for _, door := range documentDoors {
		for index, row := range values {
			t.Run(door.name+" "+row.name, func(t *testing.T) {
				id := door.name + "-" + row.name
				op := opFor(door.class, id)
				op.IDValue = stringValue(id)
				op.Fields = []cluster.FieldOp{{FieldID: fieldID(row.field), Value: valueThenElement(t, row.typed, row.field)}}
				refused(t, door.send(op, byte(index+1)))
				if body := storedBody(world, id); !strings.HasPrefix(body, "no document: ") {
					t.Errorf("a document was stored that holds %s %d times", row.field, strings.Count(body, row.field+"\x00"))
				}
			})
		}
	}

	update := func(field cluster.FieldOp, guard []cluster.GuardTerm) error {
		op := opFor(cluster.OpUpdate, "seeded")
		op.Fields, op.Guard = []cluster.FieldOp{field}, guard
		_, err := world.server.writeUpdate(ctx, ref, op, op, writeOptions{})
		return err
	}
	guard := []cluster.GuardTerm{{FieldID: fieldID("Age"), Value: valueThenElement(t, null, "Age")}}
	operators := []struct {
		name, field string
		code        byte
		typed       []byte
	}{
		{"set", "Age", cluster.UpdateSet, null},
		{"min", "Age", cluster.UpdateMin, null},
		{"max", "Name", cluster.UpdateMax, typedValue(t, "zz")},
		{"push", "Tags", cluster.UpdatePush, typedValue(t, "b")},
		{"add to set", "Tags", cluster.UpdateAddToSet, typedValue(t, "b")},
	}
	unchanged := func(t *testing.T, before string) {
		t.Helper()
		if after := storedBody(world, "seeded"); after != before {
			t.Errorf("the refused write changed the document to %q", after)
		}
	}
	for _, row := range operators {
		t.Run("update "+row.name, func(t *testing.T) {
			before := storedBody(world, "seeded")
			refused(t, update(cluster.FieldOp{FieldID: fieldID(row.field), OpCode: row.code, Value: valueThenElement(t, row.typed, row.field)}, nil))
			unchanged(t, before)
		})
	}
	t.Run("update guard", func(t *testing.T) {
		before := storedBody(world, "seeded")
		refused(t, update(cluster.FieldOp{FieldID: fieldID("Age"), OpCode: cluster.UpdateSet, Value: typedValue(t, int64(31))}, guard))
		unchanged(t, before)
	})
	t.Run("delete guard", func(t *testing.T) {
		op := opFor(cluster.OpDelete, "seeded")
		op.Guard = guard
		refused(t, ringCheckGuard(ref, op))
	})
}
