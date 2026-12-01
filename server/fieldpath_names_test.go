package server

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/transport"
)

// requireUnreachableName fails unless err is E-18 naming field, answered
// FIELD_TYPE.
func requireUnreachableName(t *testing.T, what string, err error, field string, parts ...string) {
	t.Helper()
	if err == nil {
		t.Errorf("%s was stored; a top-level name containing \".\", \"[\" or \"]\" must be refused", what)
		return
	}
	if !errors.Is(err, ErrFieldType) || codeFor(err) != transport.ErrFieldType {
		t.Errorf("%s was refused with %v (code %s); want E-18 answered FIELD_TYPE", what, err, codeFor(err))
	}
	for _, part := range append([]string{`Field name "` + field + `" in this document cannot be stored`, "Nothing was written."}, parts...) {
		if !strings.Contains(err.Error(), part) {
			t.Errorf("%s was refused with %q; want it to say %q", what, err, part)
		}
	}
}

// TestTopLevelNameWithADotOrBracketIsRefused is OQ-25 / E-18 on an undeclared
// bucket: every write that stores a whole document refuses a top-level name no
// path can reach, and stores nothing.
func TestTopLevelNameWithADotOrBracketIsRefused(t *testing.T) {
	s := newPostServer(t)
	createTestBucket(t, s, "app", "people", BucketTypeHash)
	createTestBucket(t, s, "app", "queue", BucketTypeFIFO)

	_, err := s.Insert(InsertRequest{Database: "app", Bucket: "people", Key: "a", Data: map[string]interface{}{"Address.City": "Tirana"}})
	requireUnreachableName(t, "an insert", err, "Address.City",
		`bucket "people" (database "app")`,
		"(Address.City is the member City of Address)",
		"Nest it instead, for example {Address: {City: …}}, or rename it without the character, for example Address_City.")
	if documentOf(t, s, "app", "people", "a") != nil {
		t.Error("the refused insert stored the document")
	}
	_, err = s.Insert(InsertRequest{Database: "app", Bucket: "people", Key: "b", Data: map[string]interface{}{"Lines[3]": 1, "ok": 1}})
	requireUnreachableName(t, "a put", err, "Lines[3]", "(Lines[3] is position 3 of Lines)")
	_, err = s.Insert(InsertRequest{Database: "app", Bucket: "people", Key: "c", Data: map[string]interface{}{"odd]": 1}})
	requireUnreachableName(t, "a name with a lone bracket", err, "odd]", "Rename it without the character, for example odd.")

	_, err = s.Push(PushRequest{Database: "app", Bucket: "queue", Data: map[string]interface{}{"a.b": 1}})
	requireUnreachableName(t, "a fifo push", err, "a.b")
	_, err = s.Push(PushRequest{Database: "app", Bucket: "people", Data: map[string]interface{}{"a.b": 1}})
	requireUnreachableName(t, "a hash push", err, "a.b")

	_, err = s.BatchInsert(BatchInsertRequest{Database: "app", Bucket: "people", Data: []map[string]interface{}{
		{"_id_": "first", "ok": 1}, {"_id_": "second", "x.y": 1},
	}})
	requireUnreachableName(t, "a batch", err, "x.y", `Document 2 of the batch (_id_ "second"): `)
	if documentOf(t, s, "app", "people", "first") != nil {
		t.Error("the refused batch stored its first document")
	}

	_, err = s.FieldPushCtx(context.Background(), FieldRequest{Database: "app", Bucket: "Post", Key: "p1", Field: "Comments",
		Data: map[string]interface{}{"by.whom": "x"}})
	requireUnreachableName(t, "a field-store push", err, "by.whom")
	_, err = s.FieldPutCtx(context.Background(), FieldRequest{Database: "app", Bucket: "Post", Key: "p1", Field: "Tags", Element: "t1",
		Data: map[string]interface{}{"x[0]": "x"}})
	requireUnreachableName(t, "a field-store put", err, "x[0]")
}

// TestNestedNameWithADotIsStored: only top-level names are scanned (spec
// §4.9.8): a member name with a dot inside an object is stored, unreachable by
// a path, as the user documentation says.
func TestNestedNameWithADotIsStored(t *testing.T) {
	s := newTestServer(t)
	createTestBucket(t, s, "app", "people", BucketTypeHash)
	mustInsert(t, s, "app", "people", "a", map[string]interface{}{"Address": map[string]interface{}{"a.b": int32(1)}})
	if doc := documentOf(t, s, "app", "people", "a"); doc == nil {
		t.Fatal("a nested name with a dot was refused")
	}
}

// TestRestoreRefusesAnUnreachableName: restore sends each document down the
// client path, so a dumped document holding a dotted top-level name is
// refused with E-18 before it is written (spec §4.9.8, the CHANGELOG note).
func TestRestoreRefusesAnUnreachableName(t *testing.T) {
	s := newTestServer(t)
	if _, err := s.CreateDatabase("app"); err != nil {
		t.Fatalf("CreateDatabase: %v", err)
	}
	raw, err := bson.Marshal(bson.D{{Key: "_id_", Value: "legacy"}, {Key: "Address.City", Value: "Tirana"}})
	if err != nil {
		t.Fatalf("encoding: %v", err)
	}
	_, done, message := restoreBucketRaw(t, s, rootContext(), RestoreStartRequest{
		Database: "app", Bucket: "people", FormatVersion: 2, StoreType: BucketTypeHash, Bytes: int64(len(raw)),
	}, raw, 1)
	if done != nil {
		message += done.Message
	}
	if !strings.Contains(message, `Field name "Address.City" in this document cannot be stored`) {
		t.Errorf("restore answered %q, want E-18", message)
	}
	if documentOf(t, s, "app", "people", "legacy") != nil {
		t.Error("restore stored the document holding an unreachable name")
	}
}

// BenchmarkTopLevelNameScan is the E-18 scan's cost per write (spec §9.4):
// the budget is 30 ns a key, with no allocation.
func BenchmarkTopLevelNameScan(b *testing.B) {
	for _, keys := range []int{5, 20, 100} {
		document := make(map[string]interface{}, keys)
		for index := range keys {
			document["FieldNumber"+string(rune('A'+index%26))+string(rune('a'+index/26))] = int32(index)
		}
		b.Run(fmt.Sprintf("%d_keys", keys), func(b *testing.B) {
			b.ReportAllocs()
			for range b.N {
				if err := refuseUnreachableNames(document, "app", "bench"); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N)/float64(keys), "ns/key")
		})
	}
}
