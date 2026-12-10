package wire

import (
	"context"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"
	"github.com/hoarddb/hoarddb-bson/bson/primitive"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/store"
)

// typedFieldsWorld is a bucket that declares one field of each scalar word the tests probe.
func typedFieldsWorld(t *testing.T) (*expandWorld, context.Context) {
	t.Helper()
	world := newExpandWorld(t, u70AllowAll{})
	node, ctx := world.server.node, context.Background()
	if _, err := node.CreateBucket(ctx, u30iDB, "Typed",
		Field{Name: "Name", Type: "string"}, Field{Name: "Age", Type: "int"}, Field{Name: "Small", Type: "int32"},
		Field{Name: "Ratio", Type: "double"}, Field{Name: "Price", Type: "decimal"}, Field{Name: "Born", Type: "datetime"},
		Field{Name: "Open", Type: "bool"}, Field{Name: "Tags", Type: "array"}, Field{Name: "Venue", Type: "object"},
		Field{Name: "Ref", Type: "uuid"}, Field{Name: "Anything", Type: "any"}, Field{Name: "Count", Type: "number"}); err != nil {
		t.Fatal(err)
	}
	return world, ctx
}

// typedValue encodes a Go value as a field value on the wire: the type byte then the BSON bytes.
func typedValue(t *testing.T, value any) []byte {
	t.Helper()
	kind, raw, err := bson.MarshalValue(value)
	if err != nil {
		t.Fatal(err)
	}
	return append([]byte{byte(kind)}, raw...)
}

// writeTyped sends an insert of document typed-fields-1 with one field set to value, through the
// handler every ring client reaches.
func writeTyped(t *testing.T, world *expandWorld, field string, value any) error {
	t.Helper()
	bucket := world.bucket(t, "Typed")
	entry, ok := entryNamed(bucket.table, field)
	if !ok {
		t.Fatalf("Typed declares no %s", field)
	}
	encID, _ := store.EncodeComponent("t1")
	op := cluster.Op{Class: cluster.OpInsert, EncID: encID, IDValue: stringValue("t1"), Fields: []cluster.FieldOp{{FieldID: entry.ID, Value: typedValue(t, value)}}}
	return ringCheckDocument(bucket, op, world.server.referenceNamer(context.Background(), bucket))
}

// TestAWriteOfTheWrongScalarTypeIsRefused: [BUG-0280 a declared scalar type is checked on the
// ring's write door, the handler every client reaches; each row is one declared word and one
// value, and the accepted rows are the widening and null rules of typed-fields-spec 3.3 and 4.2].
func TestAWriteOfTheWrongScalarTypeIsRefused(t *testing.T) {
	world, _ := typedFieldsWorld(t)
	id := [16]byte{1, 2, 3}
	cases := []struct {
		name   string
		field  string
		value  any
		refuse bool
	}{
		{"string into int", "Age", "abc", true},
		{"int64 into int", "Age", int64(36), false},
		{"int32 into int", "Age", int32(36), false},
		{"double into int", "Age", 36.0, true},
		{"null into int", "Age", primitive.Null{}, false},
		{"int into string", "Name", int64(5), true},
		{"string into string", "Name", "Ada", false},
		{"int64 within range into int32", "Small", int64(70000), false},
		{"int64 out of range into int32", "Small", int64(1) << 40, true},
		{"int into double", "Ratio", int64(10), false},
		{"int above 2^53 into double", "Ratio", int64(1)<<60 + 1, true},
		{"double into double", "Ratio", 9.5, false},
		{"int into decimal", "Price", int64(10), true},
		{"double into decimal", "Price", 0.1, true},
		{"decimal into decimal", "Price", primitive.NewDecimal128(0, 1), false},
		{"string into datetime", "Born", "2026-12-01T18:30:00Z", true},
		{"datetime into datetime", "Born", primitive.DateTime(1730628000000), false},
		{"number into bool", "Open", int64(1), true},
		{"bool into bool", "Open", true, false},
		{"string into array", "Tags", "talk", true},
		{"array into array", "Tags", primitive.A{"talk"}, false},
		{"string into object", "Venue", "Tirana", true},
		{"document into object", "Venue", bson.D{{Key: "City", Value: "Tirana"}}, false},
		{"string into uuid", "Ref", "0192a3b4-c5d6-7890-abcd-ef1234567890", true},
		{"binary subtype 0 into uuid", "Ref", primitive.Binary{Subtype: 0, Data: id[:]}, true},
		{"short uuid binary into uuid", "Ref", primitive.Binary{Subtype: 4, Data: id[:4]}, true},
		{"uuid into uuid", "Ref", primitive.Binary{Subtype: 4, Data: id[:]}, false},
		{"string into any", "Anything", "x", false},
		{"document into any", "Anything", bson.D{{Key: "a", Value: 1}}, false},
		{"decimal into number", "Count", primitive.NewDecimal128(0, 1), false},
		{"double into number", "Count", 1.5, false},
		{"string into number", "Count", "many", true},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			err := writeTyped(t, world, test.field, test.value)
			if !test.refuse {
				if err != nil {
					t.Fatalf("a correctly typed value was refused: %v", err)
				}
				return
			}
			refusalText(t, err, cluster.CodeFieldType)
		})
	}
}

// TestTheTypeRefusalNamesTheFieldTheTypesAndTheFix: [BUG-0280 rule 3: the text names the field,
// the declared type, the type received and the exact statement that changes the declaration,
// and it never echoes the value].
func TestTheTypeRefusalNamesTheFieldTheTypesAndTheFix(t *testing.T) {
	world, _ := typedFieldsWorld(t)
	text := refusalText(t, writeTyped(t, world, "Age", "secret-text"), cluster.CodeFieldType)
	for _, want := range []string{
		`Field "Age" in bucket "Typed" (database "app") is declared int`,
		"is a string",
		"so the document was not written",
		"Send Age as int, for example {Age: 36}",
		"alter bucket Typed in app { add",
	} {
		if !strings.Contains(text, want) {
			t.Errorf("the refusal lacks %q:\n%s", want, text)
		}
	}
	if strings.Contains(text, "secret-text") {
		t.Errorf("the refusal echoes the value:\n%s", text)
	}
}

// TestAnAbsentFieldIsAccepted: [BUG-0280 a field that is not in the document is not checked: a
// declared field is optional].
func TestAnAbsentFieldIsAccepted(t *testing.T) {
	world, _ := typedFieldsWorld(t)
	bucket := world.bucket(t, "Typed")
	name, _ := entryNamed(bucket.table, "Name")
	encID, _ := store.EncodeComponent("t2")
	op := cluster.Op{Class: cluster.OpInsert, EncID: encID, IDValue: stringValue("t2"), Fields: []cluster.FieldOp{{FieldID: name.ID, Value: typedValue(t, "Ada")}}}
	if err := ringCheckDocument(bucket, op, world.server.referenceNamer(context.Background(), bucket)); err != nil {
		t.Fatalf("a document with only Name was refused: %v", err)
	}
}

// TestAnUpdateOfTheWrongScalarTypeIsRefused: [BUG-0280 set, min and max write a value into the
// field, so each is checked; a correct set is applied].
func TestAnUpdateOfTheWrongScalarTypeIsRefused(t *testing.T) {
	world, ctx := typedFieldsWorld(t)
	if _, err := world.server.node.Insert(ctx, u30iDB, "Typed", bson.D{{Key: "_id_", Value: "u1"}, {Key: "Age", Value: int64(30)}}); err != nil {
		t.Fatal(err)
	}
	bucket := world.bucket(t, "Typed")
	age, _ := entryNamed(bucket.table, "Age")
	encID, _ := store.EncodeComponent("u1")
	update := func(code byte, value any) error {
		sent := cluster.Op{Class: cluster.OpUpdate, EncID: encID, Fields: []cluster.FieldOp{{FieldID: age.ID, OpCode: code, Value: typedValue(t, value)}}}
		op := bucket.template()
		op.Class, op.EncID = cluster.OpUpdate, encID
		_, err := world.server.writeUpdate(ctx, bucket, op, sent, writeOptions{})
		return err
	}
	for name, code := range map[string]byte{"set": cluster.UpdateSet, "min": cluster.UpdateMin, "max": cluster.UpdateMax} {
		text := refusalText(t, update(code, "abc"), cluster.CodeFieldType)
		if !strings.Contains(text, `Field "Age" in bucket "Typed"`) || !strings.Contains(text, "so the document was not changed") {
			t.Errorf("%s: the refusal is %s", name, text)
		}
	}
	if err := update(cluster.UpdateSet, int64(31)); err != nil {
		t.Fatalf("a correctly typed set was refused: %v", err)
	}
}

// TestTheNodeAPIChecksTheScalarType: [BUG-0280 the in-process Node API is a second way to write,
// and it must not be a way around the declaration].
func TestTheNodeAPIChecksTheScalarType(t *testing.T) {
	world, ctx := typedFieldsWorld(t)
	node := world.server.node
	_, err := node.Insert(ctx, u30iDB, "Typed", bson.D{{Key: "_id_", Value: "n1"}, {Key: "Age", Value: "abc"}})
	text := refusalText(t, err, cluster.CodeFieldType)
	if !strings.Contains(text, `Field "Age" in bucket "Typed"`) {
		t.Errorf("the insert refusal is %s", text)
	}
	_, err = node.Upsert(ctx, u30iDB, "Typed", bson.D{{Key: "_id_", Value: "n1"}, {Key: "Age", Value: "abc"}})
	text = refusalText(t, err, cluster.CodeFieldType)
	if !strings.Contains(text, `Field "Age" in bucket "Typed"`) {
		t.Errorf("the upsert refusal is %s", text)
	}
	if _, err := node.Insert(ctx, u30iDB, "Typed", bson.D{{Key: "_id_", Value: "n2"}, {Key: "Age", Value: int64(3)}, {Key: "Name", Value: primitive.Null{}}}); err != nil {
		t.Fatalf("a correctly typed insert with a null was refused: %v", err)
	}
	_, err = node.Update(ctx, UpdateRequest{Database: u30iDB, Bucket: "Typed", ID: "n2", Set: bson.D{{Key: "Age", Value: "abc"}}})
	refusalText(t, err, cluster.CodeFieldType)
}
