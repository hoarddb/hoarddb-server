package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"
	"github.com/hoarddb/hoarddb-go/ring"
	ringwire "github.com/hoarddb/hoarddb-wire"
)

// documentsFixture is a --json session on a fake ring with bucket Doc holding one document whose fields
// are a date, an ObjectID and binary, so a script reading it back sees what the type tags must keep.
func documentsFixture(t *testing.T) (*RingSession, context.Context) {
	t.Helper()
	session, fake, ctx := resultFixture(t)
	fake.returnDocuments = true
	configureOneShotSession(session, Invocation{}, &globalFlags{json: true})
	for _, statement := range []string{
		"use app",
		"create bucket Doc in app { Name string, Born datetime, Ref objectid, Raw binary, Age int }",
		`db.Doc.insert({_id_: "ada", Name: "Ada", Born: {$date: "2026-01-02T03:04:05Z"}, Ref: {$oid: "507f1f77bcf86cd799439011"}, Raw: {$binary: {base64: "aGk=", subType: "00"}}, Age: 36})`,
	} {
		if _, err := session.Execute(ctx, statement); err != nil {
			t.Fatalf("%s: %v", statement, err)
		}
	}
	return session, ctx
}

func documentResult(t *testing.T, session *RingSession, ctx context.Context, statement string) map[string]any {
	t.Helper()
	output, err := session.Execute(ctx, statement)
	if err != nil {
		t.Fatalf("%s: %v", statement, err)
	}
	return roundTrip(t, output.Result)
}

// wantTypedFields fails unless document keeps the date, ObjectID and binary as Extended JSON objects.
func wantTypedFields(t *testing.T, label string, document any, age float64) {
	t.Helper()
	fields, ok := document.(map[string]any)
	if !ok {
		t.Fatalf("%s: document is %T (%v), want an object", label, document, document)
	}
	want := map[string]any{
		"Born": map[string]any{"$date": "2026-01-02T03:04:05Z"},
		"Ref":  map[string]any{"$oid": "507f1f77bcf86cd799439011"},
		"Raw":  map[string]any{"$binary": map[string]any{"base64": "aGk=", "subType": "00"}},
	}
	for field, value := range want {
		if !reflect.DeepEqual(fields[field], value) {
			t.Errorf("%s: %s = %v, want %v", label, field, fields[field], value)
		}
	}
	if fields["Age"] != age {
		t.Errorf("%s: Age = %v (%T), want the number %v", label, fields["Age"], fields["Age"], age)
	}
}

// TestExtendedJSONEverywhere: a date, an ObjectID and binary survive point get, list and update.
func TestExtendedJSONEverywhere(t *testing.T) {
	session, ctx := documentsFixture(t)
	got := documentResult(t, session, ctx, `db.Doc["ada"].get()`)
	wantTypedFields(t, "get", got["document"], 36)
	listed := documentResult(t, session, ctx, "db.Doc.list()")
	documents, _ := listed["documents"].([]any)
	if len(documents) != 1 {
		t.Fatalf("list documents %v, want one", listed["documents"])
	}
	wantTypedFields(t, "list", documents[0], 36)
	updated := documentResult(t, session, ctx, `db.Doc.update({_id_: "ada", $set: {Age: 37}, return: "after"})`)
	wantTypedFields(t, "update", updated["document"], 37)
	if updated["document"].(map[string]any)["Age"] != float64(37) {
		t.Errorf("update document %v, want Age 37", updated["document"])
	}
}

// TestFindMissIsFoundFalseExitZero: a get of an absent key under --json is {"found": false}, no error.
func TestFindMissIsFoundFalseExitZero(t *testing.T) {
	session, ctx := documentsFixture(t)
	output, err := session.Execute(ctx, `db.Doc["nobody"].get()`)
	if err != nil {
		t.Fatalf("a miss is an error (exit %d): %v", ringExit(err), err)
	}
	got := roundTrip(t, output.Result)
	if got["found"] != false {
		t.Fatalf("found = %v, want false", got["found"])
	}
	if _, present := got["document"]; present {
		t.Fatalf("a miss carries a document: %v", got)
	}
	plain, _, plainCtx := resultFixture(t)
	if _, err := plain.Execute(plainCtx, "use app"); err != nil {
		t.Fatal(err)
	}
	if _, err := plain.Execute(plainCtx, `db.Alpha["nobody"].get()`); err == nil {
		t.Fatal("a text-mode miss must stay an error")
	}
}

// TestScanNextCursorOnlyWhenMore: next_cursor is present only when another page follows, and more always is.
func TestScanNextCursorOnlyWhenMore(t *testing.T) {
	session, ctx := documentsFixture(t)
	for _, id := range []string{"b", "c"} {
		if _, err := session.Execute(ctx, `db.Doc.insert({_id_: "`+id+`", Name: "n"})`); err != nil {
			t.Fatal(err)
		}
	}
	whole := documentResult(t, session, ctx, "db.Doc.list()")
	if whole["more"] != false {
		t.Fatalf("whole list more = %v, want false", whole["more"])
	}
	if _, present := whole["next_cursor"]; present {
		t.Fatalf("next_cursor present with no next page: %v", whole)
	}
	paged := documentResult(t, session, ctx, "db.Doc.list({limit: 2})")
	if paged["more"] != true || paged["next_cursor"] == nil || paged["next_cursor"] == "" {
		t.Fatalf("paged list = %v, want more true and a next_cursor", paged)
	}
	if documents, _ := paged["documents"].([]any); len(documents) != 2 {
		t.Fatalf("paged documents %v, want 2", paged["documents"])
	}
	empty := documentResult(t, session, ctx, `db.Doc.list({filter: {Name: "none"}})`)
	if !reflect.DeepEqual(empty["documents"], []any{}) || empty["more"] != false {
		t.Fatalf("empty list = %v, want documents [] and more false", empty)
	}
}

// TestInsertThenCountJSON: insert 3, count 3, and the insert result names the key and the outcome.
func TestInsertThenCountJSON(t *testing.T) {
	session, _, ctx := resultFixture(t)
	configureOneShotSession(session, Invocation{}, &globalFlags{json: true})
	if _, err := session.Execute(ctx, "use app"); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"a", "b"} {
		got := documentResult(t, session, ctx, `db.Alpha.insert({_id_: "`+id+`", Name: "n"})`)
		wantKeys(t, "insert", got, "id_made", "key", "outcome")
		if got["key"] != id || got["outcome"] != "applied" || got["id_made"] != false {
			t.Fatalf("insert result %v", got)
		}
	}
	minted := documentResult(t, session, ctx, `db.Alpha.insert({Name: "n"})`)
	if minted["id_made"] != true || minted["key"] == "" {
		t.Fatalf("insert without an _id_: %v, want a made key", minted)
	}
	counted := documentResult(t, session, ctx, "db.Alpha.count()")
	wantKeys(t, "count", counted, "count")
	if counted["count"] != float64(3) {
		t.Fatalf("count %v, want 3", counted["count"])
	}
	filtered := documentResult(t, session, ctx, `db.Alpha.count({filter: {Name: "none"}})`)
	if filtered["count"] != float64(0) {
		t.Fatalf("filtered count %v, want 0", filtered["count"])
	}
}

// TestDeleteAndUpdateResultKeys pins the member sets: the document is a member only when the owner sent one back.
func TestDeleteAndUpdateResultKeys(t *testing.T) {
	session, ctx := documentsFixture(t)
	plain := documentResult(t, session, ctx, `db.Doc.update({_id_: "ada", $set: {Age: 40}})`)
	wantKeys(t, "update", plain, "document", "key", "outcome")
	back := documentResult(t, session, ctx, `db.Doc.delete({_id_: "ada", return: "before"})`)
	wantKeys(t, "delete before", back, "document", "key", "outcome")
	if back["key"] != "ada" {
		t.Fatalf("delete key %v", back["key"])
	}
	documentResult(t, session, ctx, `db.Doc.insert({_id_: "x", Name: "n"})`)
	session.api.(*u52Fake).returnDocuments = false
	gone := documentResult(t, session, ctx, `db.Doc.delete({_id_: "x"})`)
	wantKeys(t, "delete", gone, "key", "outcome")
}

// TestDocumentIsAnObjectNotAString: the document member is an object in the encoded envelope.
func TestDocumentIsAnObjectNotAString(t *testing.T) {
	session, ctx := documentsFixture(t)
	output, err := session.Execute(ctx, `db.Doc["ada"].get()`)
	if err != nil {
		t.Fatal(err)
	}
	if output.Result == nil {
		t.Fatal("no Result")
	}
	encoded, err := json.Marshal(output.Result)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(encoded), `"document":"`) {
		t.Fatalf("document is a string: %s", encoded)
	}
}

// replyFake gives every bucket the owner replies a plain fake cannot: an expanded, served page; an expired
// and a missing read; an expanded read; and the write outcomes degraded and truncated. The key a
// statement names picks the reply: old is expired, gone is missing, big is a truncated retry (with its
// document), deg is applied_degraded with 2 copies.
type replyFake struct{ *u52Fake }

func (f replyFake) Bucket(database, name string) RingBucket {
	return replyHandle{RingBucket: f.u52Fake.Bucket(database, name)}
}

type replyHandle struct{ RingBucket }

func mustRaw(document bson.D) bson.Raw {
	raw, err := bson.Marshal(document)
	if err != nil {
		panic(err) // test helper: a literal that cannot marshal is a test bug
	}
	return raw
}

func replyExpansion(name string) bson.D {
	return bson.D{{Key: "expanded", Value: true}, {Key: "doc", Value: bson.D{{Key: "Name", Value: name}}}}
}

func (h replyHandle) List(ctx context.Context, filter any, page ring.PageRequest) (ring.EntryPage, error) {
	if len(page.Expand) == 0 {
		return h.RingBucket.List(ctx, filter, page)
	}
	return ring.EntryPage{
		// No _id_ in the body: the entry's id must be put in.
		Entries: []ring.Entry{{ID: "row", Body: mustRaw(bson.D{{Key: "Name", Value: "x<y>&z"}})}},
		Expanded: []bson.Raw{mustRaw(bson.D{{Key: "Author", Value: replyExpansion("a<b>&c")},
			{Key: "Editor", Value: bson.D{{Key: "expanded", Value: false}, {Key: "reason", Value: "id_type"}}}})},
		ExpandFiltered: 2, Served: "local",
	}, nil
}

func replyError(id string) error {
	switch id {
	case "old":
		return &ring.Error{Code: ringwire.CodeNotFound, Message: "expired", Detail: &ringwire.Detail{Expired: true}}
	case "gone":
		return fmt.Errorf("ring: no document %q: %w", id, ring.ErrNotFound)
	}
	return nil
}

func (h replyHandle) Get(ctx context.Context, id string) (bson.Raw, error) {
	if err := replyError(id); err != nil {
		return nil, err
	}
	return h.RingBucket.Get(ctx, id)
}

func (replyHandle) GetExpanded(_ context.Context, id string, _ []string, _ []ring.ExpandRequest, _ bool) (bson.Raw, bson.Raw, error) {
	if err := replyError(id); err != nil {
		return nil, nil, err
	}
	answer := mustRaw(bson.D{{Key: "Author", Value: replyExpansion("Grace")}})
	return mustRaw(bson.D{{Key: "Name", Value: "Ada"}}), answer, nil
}

func (replyHandle) StoreListExpanded(context.Context, string, string, int, []byte, *ring.ExpandRequest, bool) (ring.ElementPage, error) {
	return ring.ElementPage{}, nil
}

func (h replyHandle) Insert(ctx context.Context, id string, doc ring.Doc, options ...ring.CallOption) (ring.WriteResult, error) {
	if id == "deg" {
		return ring.WriteResult{Outcome: "applied_degraded", Copies: 2}, nil
	}
	return h.RingBucket.Insert(ctx, id, doc, options...)
}

func (h replyHandle) Update(ctx context.Context, id string, change ring.Update, options ...ring.CallOption) (ring.WriteResult, error) {
	switch id {
	case "big":
		// A deduped retry names a document it will not repeat: the flag wins over the body.
		return ring.WriteResult{Outcome: "applied", Copies: 1, DocumentTruncated: true, Document: mustRaw(bson.D{{Key: "Name", Value: "m"}})}, nil
	case "deg":
		return ring.WriteResult{Outcome: "applied_degraded", Copies: 2}, nil
	}
	return h.RingBucket.Update(ctx, id, change, options...)
}

func (h replyHandle) Delete(ctx context.Context, id string, options ...ring.CallOption) (ring.WriteResult, error) {
	if id == "deg" {
		return ring.WriteResult{Outcome: "applied_degraded", Copies: 2}, nil
	}
	return h.RingBucket.Delete(ctx, id, options...)
}

func replySession(t *testing.T) (*RingSession, context.Context) {
	t.Helper()
	session, fake, ctx := resultFixture(t)
	session.api = replyFake{fake}
	configureOneShotSession(session, Invocation{}, &globalFlags{json: true})
	if _, err := session.Execute(ctx, "use app"); err != nil {
		t.Fatal(err)
	}
	return session, ctx
}

// TestListResultCarriesExpansionServedAndId: an expanded list result names where it was served, what the
// where removed, each row's expansions (resolved or why not), puts the entry's id into a body that lacks
// it, and does not HTML-escape a document.
func TestListResultCarriesExpansionServedAndId(t *testing.T) {
	session, ctx := replySession(t)
	got := documentResult(t, session, ctx, "db.Alpha.list({expand: {Author: true}})")
	if got["served"] != "local" || got["where_removed"] != float64(2) {
		t.Fatalf("served/where_removed in %v", got)
	}
	row := got["documents"].([]any)[0].(map[string]any)
	if row["_id_"] != "row" || row["Name"] != "x<y>&z" {
		t.Fatalf("row %v, want _id_ row and the unescaped name", row)
	}
	want := []any{map[string]any{
		"Author": map[string]any{"expanded": true, "document": map[string]any{"Name": "a<b>&c"}},
		"Editor": map[string]any{"expanded": false, "reason": "id_type"}}}
	if !reflect.DeepEqual(got["expanded"], want) {
		t.Fatalf("expanded %v, want %v", got["expanded"], want)
	}
	output, err := session.Execute(ctx, "db.Alpha.list({expand: {Author: true}})")
	if err != nil {
		t.Fatal(err)
	}
	text := string(output.Result["documents"].([]any)[0].(json.RawMessage))
	if strings.Contains(text, "\\u003c") || !strings.Contains(text, "x<y>&z") {
		t.Fatalf("a document was HTML-escaped: %s", text)
	}
}

// TestListResultOmitsServedAndWhereRemovedWhenEmpty: a plain page has exactly these members.
func TestListResultOmitsServedAndWhereRemovedWhenEmpty(t *testing.T) {
	session, ctx := replySession(t)
	got := documentResult(t, session, ctx, "db.Alpha.list()")
	wantKeys(t, "plain list", got, "bucket", "database", "documents", "more")
}

// TestDocumentCarriesItsIdOnce: a body that already holds _id_ is not given a second one.
func TestDocumentCarriesItsIdOnce(t *testing.T) {
	session, ctx := documentsFixture(t)
	output, err := session.Execute(ctx, `db.Doc["ada"].get()`)
	if err != nil {
		t.Fatal(err)
	}
	text := string(output.Result["document"].(json.RawMessage))
	if count := strings.Count(text, `"_id_"`); count != 1 {
		t.Fatalf("document holds _id_ %d times: %s", count, text)
	}
}

// TestGetResultCarriesExpansionAndExpiry: an expanded get names its expansions and has the key's id.
func TestGetResultCarriesExpansionAndExpiry(t *testing.T) {
	session, ctx := replySession(t)
	got := documentResult(t, session, ctx, `db.Alpha["k"].get({expand: {Author: true}})`)
	want := map[string]any{"Author": map[string]any{"expanded": true, "document": map[string]any{"Name": "Grace"}}}
	if !reflect.DeepEqual(got["expanded"], want) || got["found"] != true {
		t.Fatalf("expanded get %v, want expanded %v", got, want)
	}
	if got["document"].(map[string]any)["_id_"] != "k" {
		t.Fatalf("document %v lacks the id", got["document"])
	}
}

// TestGetMissAndExpiryAreFoundFalse: a plain and an expanded read of an absent or an expired key are both
// found:false with exit 0, and only the expired one says so.
func TestGetMissAndExpiryAreFoundFalse(t *testing.T) {
	session, ctx := replySession(t)
	for _, statement := range []string{`db.Alpha["%s"].get()`, `db.Alpha["%s"].get({expand: {Author: true}})`} {
		missing := documentResult(t, session, ctx, strings.Replace(statement, "%s", "gone", 1))
		wantKeys(t, statement+" miss", missing, "bucket", "database", "found", "key")
		if missing["found"] != false {
			t.Fatalf("%s miss %v", statement, missing)
		}
		expired := documentResult(t, session, ctx, strings.Replace(statement, "%s", "old", 1))
		wantKeys(t, statement+" expired", expired, "bucket", "database", "expired", "found", "key")
		if expired["expired"] != true || expired["found"] != false {
			t.Fatalf("%s expired %v", statement, expired)
		}
	}
	plain, _, plainCtx := resultFixture(t)
	plain.api = replyFake{plain.api.(*u52Fake)}
	if _, err := plain.Execute(plainCtx, "use app"); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"old", "gone"} {
		if _, err := plain.Execute(plainCtx, `db.Alpha["`+id+`"].get({expand: {Author: true}})`); err == nil {
			t.Errorf("a text-mode expanded read of %q must stay an error", id)
		}
	}
}

// TestWriteResultOutcomes: a truncated retry says so and carries no document even when the owner sent one;
// a degraded write says how many copies confirmed, for insert, update and delete.
func TestWriteResultOutcomes(t *testing.T) {
	session, ctx := replySession(t)
	big := documentResult(t, session, ctx, `db.Alpha.update({_id_: "big", $set: {Name: "m"}})`)
	wantKeys(t, "truncated update", big, "document_truncated", "key", "outcome")
	if big["document_truncated"] != true {
		t.Fatalf("update %v", big)
	}
	for _, statement := range []string{`db.Alpha.insert({_id_: "deg", Name: "n"})`, `db.Alpha.update({_id_: "deg", $set: {Name: "m"}})`, `db.Alpha.delete({_id_: "deg"})`} {
		got := documentResult(t, session, ctx, statement)
		if got["outcome"] != "applied_degraded" || got["copies"] != float64(2) || got["key"] != "deg" {
			t.Errorf("%s: %v, want applied_degraded with 2 copies", statement, got)
		}
	}
	applied := documentResult(t, session, ctx, `db.Alpha.insert({_id_: "fine", Name: "n"})`)
	if _, present := applied["copies"]; present || applied["outcome"] != "applied" {
		t.Errorf("an applied insert %v carries copies or another outcome", applied)
	}
}

// TestTextSessionBuildsNoResult: a session that is not --json prints what it always did and builds no
// Result, so a text run pays no Extended JSON pass and a document the encoder cannot write cannot fail it.
func TestTextSessionBuildsNoResult(t *testing.T) {
	session, fake, ctx := resultFixture(t)
	fake.returnDocuments = true
	for _, statement := range []string{"use app", `db.Alpha.insert({_id_: "a", Name: "n"})`} {
		if _, err := session.Execute(ctx, statement); err != nil {
			t.Fatal(err)
		}
	}
	for _, statement := range []string{`db.Alpha["a"].get()`, "db.Alpha.list()", "db.Alpha.count()", `db.Alpha.insert({_id_: "b", Name: "n"})`,
		`db.Alpha.update({_id_: "a", $set: {Name: "m"}})`, `db.Alpha.delete({_id_: "b"})`} {
		output, err := session.Execute(ctx, statement)
		if err != nil {
			t.Fatalf("%s: %v", statement, err)
		}
		if output.Result != nil || len(output.Lines) == 0 {
			t.Errorf("%s: Result %v, lines %v; a text session builds no Result", statement, output.Result, output.Lines)
		}
	}
	if output, _ := session.Execute(ctx, `db.Alpha["a"].get()`); output.Lines[0] != `{"Name": "m", "_id_": "a"}` {
		t.Errorf("get prints %q", output.Lines[0])
	}
}

// runDocumentsThroughEnvelope runs statements through the real one-shot JSON path (executeJSONOneShot and
// writeObject) and returns the lines written to stdout.
func runDocumentsThroughEnvelope(t *testing.T, session *RingSession, secrets *secretSet, texts ...string) []string {
	t.Helper()
	var stdout, stderr bytes.Buffer
	inv := Invocation{Stdout: &stdout, Stderr: &stderr}
	flags := &globalFlags{json: true, secrets: secrets}
	var parsed []Statement
	var statements []statement
	for i, text := range texts {
		st, err := Parse(text, "app")
		if err != nil {
			t.Fatal(err)
		}
		parsed = append(parsed, st)
		statements = append(statements, statement{Index: i + 1, Origin: "-c", Text: text})
	}
	oneShotJob{inv: inv, flags: flags, session: session, parsed: parsed, statements: statements}.executeJSON(context.Background(), new(atomic.Bool))
	return strings.Split(strings.TrimSuffix(stdout.String(), "\n"), "\n")
}

// TestDocumentsThroughTheEnvelope: get, list and insert objects are one valid line each when written by the
// real encoder, with the document an object and its Extended JSON intact.
func TestDocumentsThroughTheEnvelope(t *testing.T) {
	session, _ := documentsFixture(t)
	lines := runDocumentsThroughEnvelope(t, session, newSecretSet(), `db.Doc["ada"].get()`, "db.Doc.list()", `db.Doc.insert({_id_: "zed", Name: "Z"})`)
	if len(lines) != 3 {
		t.Fatalf("%d lines, want 3: %q", len(lines), lines)
	}
	var get, list, insert struct {
		OK     bool           `json:"ok"`
		Result map[string]any `json:"result"`
	}
	for i, target := range []any{&get, &list, &insert} {
		if err := json.Unmarshal([]byte(lines[i]), target); err != nil {
			t.Fatalf("line %d is not JSON: %v: %s", i+1, err, lines[i])
		}
	}
	if !get.OK || !list.OK || !insert.OK {
		t.Fatalf("a statement failed: %q", lines)
	}
	wantTypedFields(t, "envelope get", get.Result["document"], 36)
	wantTypedFields(t, "envelope list", list.Result["documents"].([]any)[0], 36)
	if insert.Result["key"] != "zed" || insert.Result["outcome"] != "applied" {
		t.Fatalf("insert result %v", insert.Result)
	}
}

// TestRegisteredSecretsInDocumentsAreRedacted: a document is not exempt from the run's redactor. A registered
// credential is replaced as a value, inside a longer value and as a key, and one that equals an envelope
// key name damages the line, which becomes OUTPUT_WITHHELD.
func TestRegisteredSecretsInDocumentsAreRedacted(t *testing.T) {
	const secret = "s3cr3t-pass-9"
	session, ctx := documentsFixture(t)
	for _, statement := range []string{
		`db.Doc.insert({_id_: "leak", Name: "s3cr3t-pass-9"})`,
		`db.Doc.insert({_id_: "sub", Name: "prefix s3cr3t-pass-9 suffix"})`,
	} {
		if _, err := session.Execute(ctx, statement); err != nil {
			t.Fatalf("%s: %v", statement, err)
		}
	}
	secrets := newSecretSet()
	secrets.Add(secret)
	lines := runDocumentsThroughEnvelope(t, session, secrets, `db.Doc["leak"].get()`, `db.Doc["sub"].get()`, "db.Doc.list()")
	for _, line := range lines {
		if strings.Contains(line, secret) {
			t.Errorf("the secret reached stdout: %s", line)
		}
	}
	if !strings.Contains(lines[0], `"Name":"[REDACTED]"`) || !strings.Contains(lines[1], "prefix [REDACTED] suffix") {
		t.Errorf("value and substring not redacted in place: %q", lines[:2])
	}

	// As a key: the line stays valid and the key is replaced.
	keyed, _, keyedCtx := resultFixture(t)
	if _, err := keyed.Execute(keyedCtx, "use app"); err != nil {
		t.Fatal(err)
	}
	keyed.jsonMode = true
	fake := keyed.api.(*u52Fake)
	fake.buckets["app.Alpha"].docs = map[string]ring.Doc{"k": {"s3cr3t-pass-9": "x"}}
	fake.buckets["app.Alpha"].ids = []string{"k"}
	fake.buckets["app.Alpha"].info.Fields = append(fake.buckets["app.Alpha"].info.Fields, ring.FieldInfo{ID: 9, Name: "s3cr3t-pass-9", Type: "string"})
	keyLines := runDocumentsThroughEnvelope(t, keyed, secrets, `db.Alpha["k"].get()`)
	if strings.Contains(keyLines[0], secret) || !strings.Contains(keyLines[0], `"[REDACTED]":"x"`) {
		t.Errorf("a secret used as a key was not redacted: %s", keyLines[0])
	}

	// A secret that is also an envelope key name takes the member out of the line: the object is withheld.
	envelopeSecret := newSecretSet()
	envelopeSecret.Add("elapsed_ms")
	withheld := runDocumentsThroughEnvelope(t, session, envelopeSecret, `db.Doc["ada"].get()`)
	if !strings.Contains(withheld[0], `"code":"OUTPUT_WITHHELD"`) {
		t.Errorf("want OUTPUT_WITHHELD, got %s", withheld[0])
	}
}

// TestTextOneShotSessionKeepsMissAnError: a -c run without --json is configured by the same function as a
// --json run, and must still fail a miss and build no Result.
func TestTextOneShotSessionKeepsMissAnError(t *testing.T) {
	session, _, ctx := resultFixture(t)
	configureOneShotSession(session, Invocation{}, &globalFlags{json: false})
	if _, err := session.Execute(ctx, "use app"); err != nil {
		t.Fatal(err)
	}
	if _, err := session.Execute(ctx, `db.Alpha["nobody"].get()`); err == nil {
		t.Fatal("a text one-shot miss must be an error")
	}
	if _, err := session.Execute(ctx, `db.Alpha.insert({_id_: "a", Name: "n"})`); err != nil {
		t.Fatal(err)
	}
	if output, err := session.Execute(ctx, "db.Alpha.count()"); err != nil || output.Result != nil {
		t.Fatalf("count: Result %v, err %v; a text run builds no Result", output.Result, err)
	}
}
