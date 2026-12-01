package server

import (
	"fmt"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/transport"
)

// Document-placement build doc step 5: insert refuses an _id_ the bucket
// already holds (spec §6.3). MySQL's INSERT refuses a duplicate primary key
// with error 1062 and MongoDB's insertOne refuses a duplicate _id with E11000;
// neither replaces the stored row or document, and neither does hoardDB now.
// upsert is the replace verb.

// insertExistsServer is a standalone node with database "app" and bucket
// "User" of the given type, answering through NewHandler.
func insertExistsServer(t *testing.T, bucketType BucketType) (*Server, transport.RequestHandler) {
	t.Helper()
	s := newTestServer(t)
	handler := NewHandler(s)
	handlerSend(t, handler, transport.OpCreateDB, CreateDatabaseRequest{Name: "app"})
	handlerSend(t, handler, transport.OpCreateBucket, CreateBucketRequest{Database: "app", Name: "User", Type: bucketType})
	return s, handler
}

// requireDocumentExists decodes a refusal and fails unless it is
// DOCUMENT_EXISTS with write_outcome not_applied.
func requireDocumentExists(t *testing.T, frame *transport.Frame, what string) ErrorResponse {
	t.Helper()
	if frame.Opcode != transport.OpError {
		t.Fatalf("%s answered %s %s; want an ERROR frame, DOCUMENT_EXISTS", what, frame.Opcode, string(frame.Payload))
	}
	var refusal ErrorResponse
	if err := bson.Unmarshal(frame.Payload, &refusal); err != nil {
		t.Fatalf("%s: decoding the refusal: %v", what, err)
	}
	if transport.ErrorCode(refusal.Code) != transport.ErrDocumentExists {
		t.Fatalf("%s: code %#x %q; want DOCUMENT_EXISTS (%#x)", what, refusal.Code, refusal.Message, int(transport.ErrDocumentExists))
	}
	if refusal.WriteOutcome != outcomeNotApplied {
		t.Errorf("%s: write_outcome %q; want %q", what, refusal.WriteOutcome, outcomeNotApplied)
	}
	return refusal
}

// documentExistsText is spec §6.3's refusal for an id in a bucket.
func documentExistsText(database, bucket, id string) string {
	return fmt.Sprintf("Document %q already exists in bucket %q (database %q). To replace it, run db.%s.upsert({_id_: %q, ...}); "+
		"to change some fields, run db.%s.update(%q, {$set: {...}}). "+
		"If you are retrying an insert whose answer you did not get, it may have been stored: retry with upsert.",
		id, bucket, database, bucket, id, bucket, id)
}

// TestInsertRefusesExistingID is T-01 (and T-64's step-5 assertion: a PUT
// with no intent field refuses): the second PUT of {_id_: "jane"} is refused
// DOCUMENT_EXISTS, not_applied, and the stored document is the first.
func TestInsertRefusesExistingID(t *testing.T) {
	s, handler := insertExistsServer(t, BucketTypeHash)
	first := sendFrame(t, handler, transport.OpPut, InsertRequest{Database: "app", Bucket: "User",
		Data: map[string]interface{}{"_id_": "jane", "v": int32(1)}})
	if first.Opcode == transport.OpError {
		t.Fatalf("the first insert of jane was refused: %s", first.Payload)
	}
	second := sendFrame(t, handler, transport.OpPut, InsertRequest{Database: "app", Bucket: "User",
		Data: map[string]interface{}{"_id_": "jane", "v": int32(2)}})
	requireDocumentExists(t, second, "the second insert of jane")
	if stored := documentOf(t, s, "app", "User", "jane"); fmt.Sprint(stored["v"]) != "1" {
		t.Fatalf("after the refused insert jane is %v; want the first document, v 1", stored)
	}
}

// TestInsertExistsMessageNamesTheFix is T-02: the refusal is spec §6.3's three
// sentences, built from the bucket, the database and the id only. It names
// the verbs that do the job (upsert, update) and the retry rule, and never
// echoes a field value of the document it refused.
func TestInsertExistsMessageNamesTheFix(t *testing.T) {
	const secret = "Zanzibar-7731-private"
	_, handler := insertExistsServer(t, BucketTypeHash)
	handlerSend(t, handler, transport.OpPut, InsertRequest{Database: "app", Bucket: "User",
		Data: map[string]interface{}{"_id_": "jane", "Note": "first"}})
	refusal := requireDocumentExists(t, sendFrame(t, handler, transport.OpPut, InsertRequest{Database: "app", Bucket: "User",
		Data: map[string]interface{}{"_id_": "jane", "Note": secret}}), "the second insert of jane")
	if want := documentExistsText("app", "User", "jane"); refusal.Message != want {
		t.Errorf("refusal text:\n got: %s\nwant: %s", refusal.Message, want)
	}
	if strings.Contains(refusal.Message, secret) || strings.Contains(refusal.Message, "first") {
		t.Errorf("the refusal echoes the document's content: %q", refusal.Message)
	}
}

// TestBTreeInsertRefusesExistingKey is T-07: on a btree bucket BTREE_INSERT
// is insert, as PUT is, so each refuses a key the bucket holds.
func TestBTreeInsertRefusesExistingKey(t *testing.T) {
	s, handler := insertExistsServer(t, BucketTypeBTree)
	handlerSend(t, handler, transport.OpBTreeInsert, InsertRequest{Database: "app", Bucket: "User", Key: "k1",
		Data: map[string]interface{}{"v": int32(1)}})
	for _, op := range []transport.Opcode{transport.OpBTreeInsert, transport.OpPut} {
		requireDocumentExists(t, sendFrame(t, handler, op, InsertRequest{Database: "app", Bucket: "User", Key: "k1",
			Data: map[string]interface{}{"v": int32(2)}}), op.String()+" of the held key k1")
	}
	if stored := documentOf(t, s, "app", "User", "k1"); fmt.Sprint(stored["v"]) != "1" {
		t.Fatalf("after the refused inserts k1 is %v; want v 1", stored)
	}
}
