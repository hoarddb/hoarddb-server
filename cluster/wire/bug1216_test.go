package wire

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"
	"github.com/hoarddb/hoarddb-bson/bson/primitive"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/storage"
	"github.com/hoarddb/hoarddb-server/store"
)

// TestPushToAMissingDocumentNamesTheDocumentAndBucket pins BUG-1216: a push to
// a document that was never inserted names the id the developer typed and the
// bucket and database by name, never the owner's encoded id or numeric bucket
// id.
func TestPushToAMissingDocumentNamesTheDocumentAndBucket(t *testing.T) {
	env := u66Start(t)
	c := env.login(t)
	arg := u66Arg(t, func() ([]byte, error) { return encodeElementArg(u66Item(t, "coffee")) })
	refusal := u66Refusal(t, c.keyed(env.verb(t, "ghost", "Queue", cluster.VerbPush, arg)), cluster.CodeNotFound)
	for _, want := range []string{
		`document "ghost" does not exist`,
		`bucket "` + env.ref.name + `"`,
		`database "` + env.ref.db + `"`,
		`so its store field cannot be changed`,
		`db.` + env.ref.name + `.insert({_id_: "ghost"`,
	} {
		if !strings.Contains(refusal.Message, want) {
			t.Errorf("the refusal %q lacks %q", refusal.Message, want)
		}
	}
	for _, banned := range []string{
		"<id>", "<bucket>", "<Field>",
		"bucket " + strconv.FormatUint(env.ref.entry.Decl.BucketID, 10),
		fmt.Sprintf("%x", u66EncID(t, "ghost")),
	} {
		if strings.Contains(refusal.Message, banned) {
			t.Errorf("the refusal %q contains the internal %q", refusal.Message, banned)
		}
	}
}

// TestPushToAnExpiredDocumentKeepsTheExpiredExplanation pins the regression that
// namedNotFound must not replace the applier's explanation of an expired document
// with the plain "does not exist" text: the push is refused because the document
// has expired, and the refusal names the document, bucket and database without
// the owner's hex id or numeric bucket id.
func TestPushToAnExpiredDocumentKeepsTheExpiredExplanation(t *testing.T) {
	rig := newExpiryRig(t)
	rig.apply(expiryInsert(100))
	push := expiryPush(t, expiryElement(t, 2_000, "late"))
	push.ExpireNow = 1_000
	code, err := rig.applier.Precondition(testSlot, testDB, push)
	if err != nil || code != cluster.CodeNotFound {
		t.Fatalf("push past the expiry: precondition = (%v, %v), want NOT_FOUND", code, err)
	}
	text, said := rig.applier.Explain(code, testSlot, testDB, push)
	if !said {
		t.Fatal("the applier did not explain the NOT_FOUND of a push to an expired document")
	}
	ref := bucketRef{db: "shop", name: "Session"}
	got := namedNotFound(ref, push, &cluster.Error{Code: code, Message: text})
	coded, ok := got.(*cluster.Error)
	if !ok || coded.Code != cluster.CodeNotFound {
		t.Fatalf("namedNotFound = %#v, want a NOT_FOUND *cluster.Error", got)
	}
	refusal := coded.Message
	for _, want := range []string{
		"has expired",
		`document "doc"`,
		`bucket "Session"`,
		`database "shop"`,
	} {
		if !strings.Contains(refusal, want) {
			t.Errorf("the refusal %q lacks %q", refusal, want)
		}
	}
	for _, banned := range []string{
		"<id>", "<bucket>", "<database>",
		fmt.Sprintf("%x", push.EncID),
		"bucket " + strconv.FormatUint(push.BucketID, 10),
	} {
		if strings.Contains(refusal, banned) {
			t.Errorf("the refusal %q contains the internal %q", refusal, banned)
		}
	}
}

// TestPushToAMissingIntIDNamesTheDocumentAndBucket pins BUG-1216 for a non-string
// id: a push to a missing document whose _id is int 7 names the document as 7,
// the bucket and the database, with no placeholder or encoded id.
func TestPushToAMissingIntIDNamesTheDocumentAndBucket(t *testing.T) {
	env := u66Start(t)
	c := env.login(t)
	encID, err := store.EncodeComponent(int64(7))
	if err != nil {
		t.Fatal(err)
	}
	arg := u66Arg(t, func() ([]byte, error) { return encodeElementArg(u66Item(t, "coffee")) })
	op := env.header()
	op.Class, op.EncID = cluster.OpStoreVerb, encID
	op.Fields = []cluster.FieldOp{{FieldID: env.fieldID(t, "Queue"), Verb: cluster.VerbPush, Value: arg}}
	refusal := u66Refusal(t, c.keyed(RingKeyedRequest{Op: op}), cluster.CodeNotFound)
	for _, want := range []string{
		"document 7 does not exist",
		`bucket "` + env.ref.name + `"`,
		`database "` + env.ref.db + `"`,
		"so its store field cannot be changed",
		`db.` + env.ref.name + `.insert({_id_: 7`,
	} {
		if !strings.Contains(refusal.Message, want) {
			t.Errorf("the refusal %q lacks %q", refusal.Message, want)
		}
	}
	for _, banned := range []string{
		"<id>", "<bucket>", "<database>", "the document does not exist",
		"bucket " + strconv.FormatUint(op.BucketID, 10),
		fmt.Sprintf("%x", encID),
	} {
		if strings.Contains(refusal.Message, banned) {
			t.Errorf("the refusal %q contains the internal %q", refusal.Message, banned)
		}
	}
}

// TestPushToAnExpiredIntIDKeepsTheExpiredExplanation pins BUG-1216 for a
// non-string id on the expired path: the refusal keeps the expired explanation
// and names document 7, the bucket and the database, never the hex id, the
// numeric bucket id or a placeholder.
func TestPushToAnExpiredIntIDKeepsTheExpiredExplanation(t *testing.T) {
	rig := newExpiryRig(t)
	encID, err := store.EncodeComponent(int64(7))
	if err != nil {
		t.Fatal(err)
	}
	insert := expiryInsert(100)
	insert.EncID = encID
	insert.IDValue = []byte{0x10, 7, 0, 0, 0}
	rig.apply(insert)
	push := expiryPush(t, expiryElement(t, 2_000, "late"))
	push.EncID = encID
	push.ExpireNow = 1_000
	code, err := rig.applier.Precondition(testSlot, testDB, push)
	if err != nil || code != cluster.CodeNotFound {
		t.Fatalf("push past the expiry: precondition = (%v, %v), want NOT_FOUND", code, err)
	}
	text, said := rig.applier.Explain(code, testSlot, testDB, push)
	if !said {
		t.Fatal("the applier did not explain the NOT_FOUND of a push to an expired document")
	}
	ref := bucketRef{db: "shop", name: "Session"}
	got := namedNotFound(ref, push, &cluster.Error{Code: code, Message: text})
	coded, ok := got.(*cluster.Error)
	if !ok || coded.Code != cluster.CodeNotFound {
		t.Fatalf("namedNotFound = %#v, want a NOT_FOUND *cluster.Error", got)
	}
	refusal := coded.Message
	for _, want := range []string{
		"has expired",
		"document 7",
		`bucket "Session"`,
		`database "shop"`,
	} {
		if !strings.Contains(refusal, want) {
			t.Errorf("the refusal %q lacks %q", refusal, want)
		}
	}
	for _, banned := range []string{
		"<id>", "<bucket>", "<database>", "the document",
		fmt.Sprintf("%x", encID),
		"bucket " + strconv.FormatUint(push.BucketID, 10),
	} {
		if strings.Contains(refusal, banned) {
			t.Errorf("the refusal %q contains the internal %q", refusal, banned)
		}
	}
}

// TestManyVerbRefusalNamesIntDocumentAndBucket pins the many-verb sibling path:
// a push many to a tombstoned document whose _id is int 7 names the document,
// bucket and database and leaks no hex id, numeric bucket id or placeholder.
func TestManyVerbRefusalNamesIntDocumentAndBucket(t *testing.T) {
	env := u66Start(t)
	c := env.login(t)
	encID, err := store.EncodeComponent(int64(7))
	if err != nil {
		t.Fatal(err)
	}
	ref := env.ref
	doc := DocumentKey{Ref: storage.BucketRef{Slot: ref.slot(encID), DatabaseID: ref.dbID, BucketID: ref.entry.Decl.BucketID}, EncID: encID}
	u35Commit(t, env.node.kv, func(snap storage.KVSnapshot, batch storage.KVBatch) error {
		return batch.Set(doc.header(), tombstoneHeader)
	})
	arg := mustManyArg(t)(ElementsArg(manyElements(t, 2)))
	op := env.header()
	op.Class, op.EncID = cluster.OpStoreVerb, encID
	op.Fields = []cluster.FieldOp{{FieldID: env.fieldID(t, "Queue"), Verb: cluster.VerbPushMany, Value: arg}}
	refusal := u66Refusal(t, c.keyed(RingKeyedRequest{Op: op}), cluster.CodeInvalidArgument)
	for _, want := range []string{
		"document 7",
		`bucket "` + ref.name + `"`,
		`database "` + ref.db + `"`,
		"is deleted",
	} {
		if !strings.Contains(refusal.Message, want) {
			t.Errorf("the refusal %q lacks %q", refusal.Message, want)
		}
	}
	for _, banned := range []string{
		"<id>", "<bucket>", "<database>",
		"bucket " + strconv.FormatUint(op.BucketID, 10),
		fmt.Sprintf("%x", encID),
	} {
		if strings.Contains(refusal.Message, banned) {
			t.Errorf("the refusal %q contains the internal %q", refusal.Message, banned)
		}
	}
}

// TestManyVerbShapeRefusalNamesIntDocumentAndBucket pins the many-verb
// explainVerb sibling path with a non-string id: the owner path is reached
// directly, and namedNotFound names the document, bucket and database with no
// placeholder or id leak.
func TestManyVerbShapeRefusalNamesIntDocumentAndBucket(t *testing.T) {
	env := u66Start(t)
	encID, err := store.EncodeComponent(int64(7))
	if err != nil {
		t.Fatal(err)
	}
	ref := env.ref
	call := fieldCall{
		storeCall: storeCall{ref: ref, encID: encID, fieldID: env.fieldID(t, "Table")},
		engine:    store.FieldHash,
	}
	arg := mustManyArg(t)(ElementsArg(manyElements(t, 2)))
	opts, err := newWriteOptions(nil)
	if err != nil {
		t.Fatal(err)
	}
	_, err = env.node.sendVerb(context.Background(), call, cluster.VerbPushMany, arg, opts)
	if err == nil {
		t.Fatal("push many on a hashStore was accepted")
	}
	sent := cluster.Op{Class: cluster.OpStoreVerb, EncID: encID, BucketID: ref.entry.Decl.BucketID}
	got := namedNotFound(ref, sent, err)
	coded, ok := got.(*cluster.Error)
	if !ok || coded.Code != cluster.CodeInvalidArgument {
		t.Fatalf("namedNotFound = %#v, want an INVALID_ARGUMENT *cluster.Error", got)
	}
	refusal := coded.Message
	for _, want := range []string{
		"document 7",
		`bucket "` + ref.name + `"`,
		`database "` + ref.db + `"`,
		"push many cannot be applied",
	} {
		if !strings.Contains(refusal, want) {
			t.Errorf("the refusal %q lacks %q", refusal, want)
		}
	}
	for _, banned := range []string{
		"<id>", "<bucket>", "<database>",
		"bucket " + strconv.FormatUint(sent.BucketID, 10),
		fmt.Sprintf("%x", encID),
	} {
		if strings.Contains(refusal, banned) {
			t.Errorf("the refusal %q contains the internal %q", refusal, banned)
		}
	}
}

// useExpiringBucket points env at a new bucket whose documents expire at their field Until.
func useExpiringBucket(t *testing.T, env *u66Env) {
	t.Helper()
	ctx := context.Background()
	if _, err := env.node.CreateBucketExpiring(ctx, u30iDB, "Session", ExpireSpec{BucketField: "Until"},
		Field{Name: "Name", Type: "any"}, Field{Name: "Queue", Type: "fifoStore"}, Field{Name: "Until", Type: "datetime"}); err != nil {
		t.Fatal(err)
	}
	ref, err := env.node.bucket(ctx, u30iDB, "Session")
	if err != nil {
		t.Fatal(err)
	}
	env.ref = ref
}

// seedTooLargeExpired inserts id already past its expire time and gives it enough store keys that an
// insert or upsert cannot replace it in one batch.
func seedTooLargeExpired(t *testing.T, env *u66Env, id string) DocumentKey {
	t.Helper()
	past := primitive.NewDateTimeFromTime(time.Now().Add(-time.Hour))
	if _, err := env.node.Insert(context.Background(), u30iDB, env.ref.name, bson.D{{Key: "_id_", Value: id}, {Key: "Until", Value: past}}); err != nil {
		t.Fatal(err)
	}
	encID := u66EncID(t, id)
	ref := env.ref
	doc := DocumentKey{Ref: storage.BucketRef{Slot: ref.slot(encID), DatabaseID: ref.dbID, BucketID: ref.entry.Decl.BucketID}, EncID: encID}
	prefix := store.StorePrefix(doc.Ref.Slot, doc.Ref.DatabaseID, doc.Ref.BucketID, encID, env.fieldID(t, "Queue"))
	limit := clusterBatchBytes
	if own := env.node.kv.MaxBatchBytes(); own > 0 && own < limit {
		limit = own
	}
	count := int(limit/int64(storage.MaxKeyBytes+batchEntryOverhead)) + 2
	for base := 0; base < count; base += 10 {
		end := base + 10
		if end > count {
			end = count
		}
		u35Commit(t, env.node.kv, func(_ storage.KVSnapshot, batch storage.KVBatch) error {
			for i := base; i < end; i++ {
				key := append(append([]byte(nil), prefix...), 0x01)
				key = append(key, fmt.Sprintf("%08d", i)...)
				key = append(key, strings.Repeat("k", storage.MaxKeyBytes-len(key))...)
				if err := batch.Set(key, []byte{1}); err != nil {
					return err
				}
			}
			return nil
		})
	}
	return doc
}

// TestInsertAndUpsertOverALargeExpiredDocumentNameTheDocumentBucketAndDatabase pins
// BUG-1216 for the insert and upsert write paths: a write over an expired document
// whose keys do not fit one batch names the document, bucket and database and
// keeps no placeholder or numeric bucket id.
func TestInsertAndUpsertOverALargeExpiredDocumentNameTheDocumentBucketAndDatabase(t *testing.T) {
	env := u66Start(t)
	useExpiringBucket(t, env)
	c := env.login(t)
	for _, class := range []byte{cluster.OpInsert, cluster.OpUpsert} {
		name := "insert"
		if class == cluster.OpUpsert {
			name = "upsert"
		}
		t.Run(name, func(t *testing.T) {
			id := "dead-" + name
			seedTooLargeExpired(t, env, id)
			refusal := u66Refusal(t, c.keyed(env.doc(t, class, id, "again")), cluster.CodeInvalidArgument)
			for _, want := range []string{
				fmt.Sprintf("document %q in bucket %q of database %q", id, env.ref.name, env.ref.db),
				"has expired and holds too many keys to replace",
				fmt.Sprintf("db.%s.delete({_id_: %q})", env.ref.name, id),
			} {
				if !strings.Contains(refusal.Message, want) {
					t.Errorf("the refusal %q lacks %q", refusal.Message, want)
				}
			}
			for _, banned := range []string{
				"<id>", "<bucket>", "<database>",
				"bucket " + strconv.FormatUint(env.ref.entry.Decl.BucketID, 10),
				fmt.Sprintf("%x", u66EncID(t, id)),
			} {
				if strings.Contains(refusal.Message, banned) {
					t.Errorf("the refusal %q contains the internal %q", refusal.Message, banned)
				}
			}
		})
	}
}
