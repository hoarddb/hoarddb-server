package cli

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"
	"github.com/hoarddb/hoarddb-bson/bson/bsontype"
)

// This file is BUG-1017: a statement's document literal must read the Extended
// JSON wrappers the data-types page of the user docs documents as writable, as `hoarddb
// ingest` and the legacy command path already do, or a documented datetime is
// stored as an embedded document and `expire at` cannot be filled from a prompt.

// storedElement returns the one element pushed to id.field of bucket.
func storedElement(t *testing.T, fake *u52Fake, bucket, id, field string) bson.Raw {
	t.Helper()
	stored := fake.buckets["app."+bucket].stores[storeKey(id, field)]
	if len(stored) != 1 {
		t.Fatalf("%s.%s holds %d elements, want 1", id, field, len(stored))
	}
	return stored[0]
}

// TestPushTakesExtendedJSONDate: the push the store-types page of the user docs shows for an
// expiring queue reaches the server as a BSON datetime, so the server's expiry
// check accepts it.
func TestPushTakesExtendedJSONDate(t *testing.T) {
	session, fake := u52Session()
	if _, err := u52Run(session, "create database app", "use app",
		`create bucket Device { Name string, Log fifoStore expire at "ts" }`,
		`db.Device.insert({_id_: "dev-1", Name: "Hallway sensor"})`); err != nil {
		t.Fatal(err)
	}
	if _, err := u52Run(session, `db.Device["dev-1"].Log.push({ts: {$date: "2026-01-01T00:00:00Z"}, Celsius: 21.5})`); err != nil {
		t.Fatalf("the documented push of a datetime was refused: %v", err)
	}
	ts := storedElement(t, fake, "Device", "dev-1", "Log").Lookup("ts")
	if ts.Type != bsontype.DateTime {
		t.Fatalf("ts arrived as %s, want a BSON datetime", ts.Type)
	}
	want := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC).UnixMilli()
	if got, ok := ts.DateTimeOK(); !ok || got != want {
		t.Fatalf("ts = %d, want %d", got, want)
	}
}

// TestPushTakesEveryDocumentedExtendedJSONValue: each wrapper of the type table
// in the data-types page of the user docs arrives as the BSON type it names, not as a
// one-key document.
func TestPushTakesEveryDocumentedExtendedJSONValue(t *testing.T) {
	cases := []struct {
		name    string
		literal string
		want    bsontype.Type
	}{
		{"numberLong", `{$numberLong: "3000000000"}`, bsontype.Int64},
		{"numberInt", `{$numberInt: "5"}`, bsontype.Int32},
		{"numberDouble", `{$numberDouble: "1.5"}`, bsontype.Double},
		{"numberDecimal", `{$numberDecimal: "19.99"}`, bsontype.Decimal128},
		{"oid", `{$oid: "507f1f77bcf86cd799439011"}`, bsontype.ObjectID},
		{"uuid", `{$uuid: "0192a3b4-c5d6-7890-abcd-ef1234567890"}`, bsontype.Binary},
		{"date milliseconds", `{$date: 1730628000000}`, bsontype.DateTime},
		{"timestamp", `{$timestamp: {t: 1, i: 1}}`, bsontype.Timestamp},
		{"regularExpression", `{$regularExpression: {pattern: "a", options: "i"}}`, bsontype.Regex},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			session, fake := u52Session()
			if _, err := u52Run(session, "create database app", "use app",
				"create bucket Sample { Field any, Log fifoStore }",
				`db.Sample.insert({_id_: "s-1"})`); err != nil {
				t.Fatal(err)
			}
			if _, err := u52Run(session, `db.Sample["s-1"].Log.push({Field: `+c.literal+`})`); err != nil {
				t.Fatalf("%s was refused: %v", c.literal, err)
			}
			field := storedElement(t, fake, "Sample", "s-1", "Log").Lookup("Field")
			if field.Type != c.want {
				t.Fatalf("%s arrived as %s, want %s", c.literal, field.Type, c.want)
			}
		})
	}
}

// TestAMalformedWrapperIsAParseError: a wrapper the decoder refuses is refused
// at its position with the wrapper's own shape, not stored as a one-key
// document the server then reports as "an embedded document".
func TestAMalformedWrapperIsAParseError(t *testing.T) {
	session, _ := u52Session()
	if _, err := u52Run(session, "create database app", "use app",
		"create bucket Sample { Field any, Log fifoStore }",
		`db.Sample.insert({_id_: "s-1"})`); err != nil {
		t.Fatal(err)
	}
	_, err := session.Execute(context.Background(), `db.Sample["s-1"].Log.push({Field: {$oid: "507f"}})`)
	var refusal *RingError
	if !errors.As(err, &refusal) || refusal.Code != "PARSE_ERROR" || !strings.Contains(refusal.Message, "$oid") {
		t.Fatalf("a malformed $oid reads %v, want PARSE_ERROR naming $oid and its form", err)
	}
}

// TestPushKeepsANestedExtendedJSONValue: the wrapper is read at any depth, and a
// store element may hold one inside an object or an array.
func TestPushKeepsANestedExtendedJSONValue(t *testing.T) {
	session, fake := u52Session()
	if _, err := u52Run(session, "create database app", "use app",
		"create bucket Event { Meta object, Log fifoStore }",
		`db.Event.insert({_id_: "e-1"})`); err != nil {
		t.Fatal(err)
	}
	if _, err := u52Run(session, `db.Event["e-1"].Log.push({Meta: {At: {$date: "2026-01-01T00:00:00Z"}, Tags: [{$oid: "507f1f77bcf86cd799439011"}]}})`); err != nil {
		t.Fatalf("a nested wrapper was refused: %v", err)
	}
	element := storedElement(t, fake, "Event", "e-1", "Log")
	meta := element.Lookup("Meta", "At")
	if meta.Type != bsontype.DateTime {
		t.Fatalf("Meta.At arrived as %s, want a BSON datetime", meta.Type)
	}
	if tag := element.Lookup("Meta", "Tags", "0"); tag.Type != bsontype.ObjectID {
		t.Fatalf("Meta.Tags[0] arrived as %s, want an object id", tag.Type)
	}
}
