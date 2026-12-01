package cli

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/ringclient"
)

// largeDocsStub is a bucket of three documents whose list page, unprojected, is refused as
// over the ceiling; projected to the id it lists them, and a get reads each.
func largeDocsStub(t *testing.T) *dumpStub {
	t.Helper()
	documents := map[string]bson.Raw{}
	var entries []ringclient.Entry
	for _, id := range []string{"a", "b", "c"} {
		body, err := bson.Marshal(bson.D{{Key: dumpBucketIDField, Value: id}, {Key: "Name", Value: "name-" + id}})
		if err != nil {
			t.Fatal(err)
		}
		documents["app/Docs/"+id] = body
		idOnly, err := bson.Marshal(bson.D{{Key: dumpBucketIDField, Value: id}})
		if err != nil {
			t.Fatal(err)
		}
		entries = append(entries, ringclient.Entry{ID: id, Body: bson.Raw(idOnly)})
	}
	return &dumpStub{
		databasePages: dumpStubDatabasePages([]ringclient.DatabaseSummary{{Name: "app", RF: 1}}, 500),
		bucketPages: map[string][]ringclient.BucketPage{
			"app": dumpStubBucketPages([]ringclient.BucketSummary{{Name: "Docs", State: "active"}}, 500),
		},
		descriptions: map[string]ringclient.DatabaseDescription{"app": {Name: "app", RF: 1, Storage: "disk"}},
		declarations: map[string]ringclient.BucketInfo{
			"app/Docs": {Database: "app", Name: "Docs", State: "active", Fields: []ringclient.FieldInfo{
				{Name: dumpBucketIDField, Type: "string"}, {Name: "Name", Type: "string"},
			}},
		},
		documentPages: map[string][]ringclient.EntryPage{"app/Docs": dumpStubDocumentPages(entries, 2)},
		unprojectedTooLarge: map[string]error{"app/Docs": &ringclient.Error{
			Code: cluster.CodeResultTooLarge, Message: "list app.Docs: the first document alone is 17825792 bytes",
		}},
		documents: documents,
	}
}

// tooLargeGet is what a get answers for a document no frame can carry.
func tooLargeGet() error {
	return &ringclient.Error{Code: cluster.CodeResultTooLarge, Message: "the document is too large for one frame"}
}

// TestDumpReadsADocumentOverTheListPageCeiling is T12: a page the list refuses as too large
// is read again with the id only and each document by key (spec 4.2), on a stub and on a real
// server with two documents of 15 MiB (the most a ring node takes in one write, about 15.9 MiB; together over the 16 MiB list page) and a small one, which restore puts back byte
// for byte.
func TestDumpReadsADocumentOverTheListPageCeiling(t *testing.T) {
	t.Run("stub", func(t *testing.T) {
		stub := largeDocsStub(t)
		outPath := filepath.Join(t.TempDir(), "large.hoarddump")
		code, stdout, stderr := runStubDump(t, stub, "--out", outPath)
		if code != ExitOK {
			t.Fatalf("dump: exit %d, want 0\nstdout: %s\nstderr: %s", code, stdout, stderr)
		}
		docs := dumpDocsOf(readDumpRecords(t, outPath), "app", "Docs")
		if len(docs) != 3 {
			t.Fatalf("the file holds %d documents, want 3", len(docs))
		}
		for _, doc := range docs {
			if got := doc.F.Lookup("Name").StringValue(); got != "name-"+doc.ID {
				t.Errorf("document %s holds Name %q", doc.ID, got)
			}
		}
		calls := stub.callCounts()
		if len(calls.documentGets) != 3 {
			t.Errorf("the dump read %d documents by key, want 3: %v", len(calls.documentGets), calls.documentGets)
		}
		for index, fields := range calls.documentFields {
			if index == 0 && len(fields) == 1 && fields[0] == "_id_" {
				t.Errorf("the first request already projected the id; the full page is asked for first")
			}
		}
		// The projected page keeps the cursor: the second page is asked for with the first's.
		if len(calls.documentAfters) < 4 || calls.documentAfters[len(calls.documentAfters)-1] == nil {
			t.Errorf("the projected pages did not follow the cursor: %v", calls.documentAfters)
		}
	})

	t.Run("real server", func(t *testing.T) {
		if testing.Short() {
			t.Skip("moves 30 MiB of documents through two servers")
		}
		sourceAddr, source := newRingTestHost(t)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
		defer cancel()
		if _, err := source.CreateDatabase(ctx, "app", 1); err != nil {
			t.Fatal(err)
		}
		if _, err := source.CreateBucket(ctx, "app", "Docs", []ringclient.FieldDecl{{Name: "Text", Type: "string"}}); err != nil {
			t.Fatal(err)
		}
		sizes := map[string]int{"big15a": 15 << 20, "big15b": 15 << 20, "small": 10}
		for id, size := range sizes {
			if _, err := source.Bucket("app", "Docs").Insert(ctx, id, ringclient.Doc{"Text": strings.Repeat("y", size)}); err != nil {
				t.Fatalf("storing %s of %d bytes: %v", id, size, err)
			}
		}
		outPath := filepath.Join(t.TempDir(), "real.hoarddump")
		if code, stdout, stderr := dumpOnHost(t, sourceAddr, "--out", outPath); code != ExitOK {
			t.Fatalf("dump: exit %d, want 0\nstdout: %s\nstderr: %s", code, stdout, stderr)
		}
		if got := len(dumpDocsOf(readDumpRecords(t, outPath), "app", "Docs")); got != 3 {
			t.Fatalf("the file holds %d documents, want 3", got)
		}
		targetAddr, target := newRingTestHost(t)
		if code, stdout, stderr := restoreOnHost(t, targetAddr, outPath); code != ExitOK {
			t.Fatalf("restore: exit %d, want 0\nstdout: %s\nstderr: %s", code, stdout, stderr)
		}
		for id := range sizes {
			want, err := source.Bucket("app", "Docs").Get(ctx, id)
			if err != nil {
				t.Fatalf("reading %s on the source: %v", id, err)
			}
			got, err := target.Bucket("app", "Docs").Get(ctx, id)
			if err != nil {
				t.Fatalf("reading %s on the target: %v", id, err)
			}
			if string(got) != string(want) {
				t.Errorf("document %s differs after dump and restore (%d bytes, was %d)", id, len(got), len(want))
			}
		}
	})
}

// TestRingRefusesA17MiBWriteAndTheDumpIsUnaffected: a write over the ring's bound (about 15.9
// MiB) is refused with INVALID_ARGUMENT that names the limit and says nothing was written, so no
// document of that size reaches a dump; a dump of the bucket afterwards holds exactly what was
// stored before the refusal.
func TestRingRefusesA17MiBWriteAndTheDumpIsUnaffected(t *testing.T) {
	if testing.Short() {
		t.Skip("moves a 17 MiB write through a server")
	}
	sourceAddr, source := newRingTestHost(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	if _, err := source.CreateDatabase(ctx, "app", 1); err != nil {
		t.Fatal(err)
	}
	if _, err := source.CreateBucket(ctx, "app", "Docs", []ringclient.FieldDecl{{Name: "Text", Type: "string"}}); err != nil {
		t.Fatal(err)
	}
	docs := source.Bucket("app", "Docs")
	for _, id := range []string{"one", "two"} {
		if _, err := docs.Insert(ctx, id, ringclient.Doc{"Text": "kept-" + id}); err != nil {
			t.Fatalf("storing %s: %v", id, err)
		}
	}
	_, err := docs.Insert(ctx, "huge", ringclient.Doc{"Text": strings.Repeat("y", 17<<20)})
	var refusal *ringclient.Error
	if !errors.As(err, &refusal) {
		t.Fatalf("a 17 MiB insert answered %v, want an INVALID_ARGUMENT refusal", err)
	}
	if refusal.Code != cluster.CodeInvalidArgument {
		t.Errorf("the refusal has code %v, want %v", refusal.Code, cluster.CodeInvalidArgument)
	}
	for _, want := range []string{"largest document", "15.94 MiB", "Nothing was written"} {
		if !strings.Contains(refusal.Message, want) {
			t.Errorf("the refusal does not say %q:\n%s", want, refusal.Message)
		}
	}
	if _, err := docs.Get(ctx, "huge"); err == nil {
		t.Errorf("the refused document can be read back")
	}
	outPath := filepath.Join(t.TempDir(), "refused-write.hoarddump")
	if code, stdout, stderr := dumpOnHost(t, sourceAddr, "--out", outPath); code != ExitOK {
		t.Fatalf("dump: exit %d, want 0\nstdout: %s\nstderr: %s", code, stdout, stderr)
	}
	held := map[string]string{}
	for _, doc := range dumpDocsOf(readDumpRecords(t, outPath), "app", "Docs") {
		held[doc.ID] = doc.F.Lookup("Text").StringValue()
	}
	if len(held) != 2 || held["one"] != "kept-one" || held["two"] != "kept-two" {
		t.Errorf("the dump holds %v, want the two documents stored before the refusal", held)
	}
}

// TestDumpRefusesADocumentNoFrameCanCarry: a document whose get is itself refused as too
// large cannot be in the file, so the run stops by name and writes nothing (spec 4.2 step 4).
func TestDumpRefusesADocumentNoFrameCanCarry(t *testing.T) {
	stub := largeDocsStub(t)
	stub.failures = map[string]error{"GetDocument app/Docs/b": tooLargeGet()}
	outPath := filepath.Join(t.TempDir(), "refused.hoarddump")
	code, stdout, stderr := runStubDump(t, stub, "--out", outPath)
	if code != ExitRefused {
		t.Fatalf("dump: exit %d, want %d\nstdout: %s\nstderr: %s", code, ExitRefused, stdout, stderr)
	}
	for _, want := range []string{`Document "b" of app.Docs`, "cannot be read in one frame", "Shrink or delete that document"} {
		if !strings.Contains(stderr, want) {
			t.Errorf("the refusal does not say %q:\n%s", want, stderr)
		}
	}
	requireNoDumpFile(t, outPath)
}

// TestDumpInterruptedMidEntityLeavesNoFile is T5: Ctrl-C while the fallback reads a document
// by key leaves no final file and no .partial, and exits 4.
func TestDumpInterruptedMidEntityLeavesNoFile(t *testing.T) {
	stub := largeDocsStub(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stub.beforeGetDocument = func(key string) {
		if key == "app/Docs/b" {
			cancel()
		}
	}
	outPath := filepath.Join(t.TempDir(), "cut.hoarddump")
	var stdout, stderr strings.Builder
	code := runRingDumpWithSource(ctx, []string{"--out", outPath}, ringDumpEnv{stdout: &stdout, stderr: &stderr}, stub, "root")
	if code != ExitInterrupted {
		t.Fatalf("dump: exit %d, want %d\nstderr: %s", code, ExitInterrupted, stderr.String())
	}
	requireNoDumpFile(t, outPath)
}

// upsertDocumentOverTheForwardLimit stores a document of size bytes through client under the
// first of prefix-0, prefix-1, ... that the write is not refused. A member forwards a write to
// the document's owner over a link that cannot carry a frame of 16 MiB or more (measured: 7 of
// 12 writes of 16 MiB through one member of three were refused UNAVAILABLE, none of 15 MiB), so
// such a document can be written only through the member that owns it, and the test picks ids
// that member owns. The limit is the server's and outside the dump (build report, finding).
func upsertDocumentOverTheForwardLimit(ctx context.Context, t *testing.T, bucket *ringclient.Bucket, prefix string, size int) string {
	t.Helper()
	text := strings.Repeat("q", size)
	for attempt := range 40 {
		id := fmt.Sprintf("%s-%d", prefix, attempt)
		if _, err := bucket.Upsert(ctx, id, ringclient.Doc{"Text": text}); err == nil {
			return id
		}
	}
	t.Fatalf("no id of %s-0 to %s-39 is owned by the member written through", prefix, prefix)
	return ""
}

// TestDumpReadsOversizeDocumentsThroughEveryMember is T12's cluster leg: the by-key fallback
// lists the projected page through the member set, with the fan-out cursor. Read through the
// entry member alone it would hold that member's share only, and every single-node test passes.
func TestDumpReadsOversizeDocumentsThroughEveryMember(t *testing.T) {
	if testing.Short() {
		t.Skip("moves 45 MiB of documents through three in-process members")
	}
	nodes := startDumpCluster(t, dumpClusterOptions{advertise: true})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	writer := ringUsersDial(t, nodes[0].driver, "root", dumpClusterPassword, 30*time.Second)
	if _, err := writer.CreateDatabase(ctx, "app", 1); err != nil {
		t.Fatal(err)
	}
	if err := retrySeedWrite(func() error {
		_, err := writer.CreateBucket(ctx, "app", "Docs", []ringclient.FieldDecl{{Name: "Text", Type: "string"}})
		return err
	}); err != nil {
		t.Fatal(err)
	}
	docs := writer.Bucket("app", "Docs")
	want := map[string]int{}
	for index := range 30 {
		want[fmt.Sprintf("small%02d", index)] = 10
	}
	for index := range 3 {
		want[upsertDocumentOverTheForwardLimit(ctx, t, docs, fmt.Sprintf("big%d", index), 15<<20)] = 15 << 20
	}
	for id, size := range want {
		if size > 1<<20 {
			continue
		}
		if err := retrySeedWrite(func() error {
			_, err := docs.Upsert(ctx, id, ringclient.Doc{"Text": strings.Repeat("z", size)})
			return err
		}); err != nil {
			t.Fatalf("storing %s: %v", id, err)
		}
	}
	for _, node := range nodes {
		outPath := filepath.Join(t.TempDir(), node.id+".hoarddump")
		if code, stdout, stderr := dumpThroughMember(t, node.driver, "--out", outPath); code != ExitOK {
			t.Fatalf("dump through %s: exit %d\nstdout: %s\nstderr: %s", node.id, code, stdout, stderr)
		}
		held := map[string]int{}
		for _, doc := range dumpDocsOf(readDumpRecords(t, outPath), "app", "Docs") {
			held[doc.ID] = len(doc.F.Lookup("Text").StringValue())
		}
		if len(held) != len(want) {
			t.Errorf("the dump through %s holds %d documents, want %d", node.id, len(held), len(want))
		}
		for id, size := range want {
			if held[id] != size {
				t.Errorf("the dump through %s holds %s with %d bytes of text, want %d", node.id, id, held[id], size)
			}
		}
	}
}
