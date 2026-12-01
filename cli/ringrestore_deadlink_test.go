package cli

import (
	"bytes"
	"context"
	"path/filepath"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/ringclient"
)

// deadLinkStub is database app with three buckets: Room links to User (held), to Gone (not in
// the ring any more) and to something the session may not name (<unavailable>).
func deadLinkStub(t *testing.T) *dumpStub {
	t.Helper()
	body, err := bson.Marshal(bson.D{{Key: dumpBucketIDField, Value: "r1"}})
	if err != nil {
		t.Fatal(err)
	}
	entries := []ringclient.Entry{{ID: "r1", Body: bson.Raw(body)}}
	return &dumpStub{
		databasePages: dumpStubDatabasePages([]ringclient.DatabaseSummary{{Name: "app", RF: 1}}, 500),
		bucketPages: map[string][]ringclient.BucketPage{
			"app": dumpStubBucketPages([]ringclient.BucketSummary{{Name: "Room", State: "active"}, {Name: "User", State: "active"}}, 500),
		},
		descriptions: map[string]ringclient.DatabaseDescription{"app": {Name: "app", RF: 1, Storage: "disk"}},
		declarations: map[string]ringclient.BucketInfo{
			"app/Room": {Database: "app", Name: "Room", State: "active", Fields: []ringclient.FieldInfo{
				{Name: dumpBucketIDField, Type: "string"},
				{Name: "Members", Type: "hashStore", Of: "<unavailable>"},
				{Name: "Staff", Type: "hashStore", Of: "User"},
				{Name: "Old", Type: "hashStore", Of: "Gone"},
			}},
			"app/User": {Database: "app", Name: "User", State: "active", Fields: []ringclient.FieldInfo{
				{Name: dumpBucketIDField, Type: "string"}, {Name: "Name", Type: "string"},
			}},
		},
		documentPages: map[string][]ringclient.EntryPage{"app/Room": dumpStubDocumentPages(entries, 100)},
	}
}

// TestDumpReportsALinkWhoseTargetWasDropped is T13: a field whose of is <unavailable>, or
// names a bucket of the dump's scope that the file does not hold, is named under dead-link
// with the end line; a link to a bucket the file does hold is not. Exit stays 0.
func TestDumpReportsALinkWhoseTargetWasDropped(t *testing.T) {
	stub := deadLinkStub(t)
	outPath := filepath.Join(t.TempDir(), "dead.hoarddump")
	code, stdout, stderr := runStubDump(t, stub, "--out", outPath)
	if code != ExitOK {
		t.Fatalf("dump: exit %d, want 0\nstdout: %s\nstderr: %s", code, stdout, stderr)
	}
	entry := leftOutEntryNamed(t, outPath, leftOutDeadLink)
	if entry == nil {
		t.Fatalf("the file has no dead-link entry:\n%s", stderr)
	}
	want := []string{"app.Room.Members", "app.Room.Old"}
	if strings.Join(entry.Where, ",") != strings.Join(want, ",") {
		t.Errorf("dead-link names %v, want %v (Staff links to a bucket the file holds)", entry.Where, want)
	}
	if !strings.Contains(stderr, leftOutDeadLink+": ") {
		t.Errorf("the end of the run does not print dead-link:\n%s", stderr)
	}
}

// deadLinkFile dumps deadLinkStub and returns the file.
func deadLinkFile(t *testing.T) string {
	t.Helper()
	outPath := filepath.Join(t.TempDir(), "dead.hoarddump")
	if code, stdout, stderr := runStubDump(t, deadLinkStub(t), "--out", outPath); code != ExitOK {
		t.Fatalf("dump: exit %d\nstdout: %s\nstderr: %s", code, stdout, stderr)
	}
	return outPath
}

// verifiableLinkDump is linkDump with the counters of its two buckets, so that it passes the
// checks verify runs before the link check.
func verifiableLinkDump(t *testing.T, mutate func(user, post *dumpBucket)) string {
	t.Helper()
	records := dumpVerifyTestRecords(t, "hashStore")
	user := records[2].(*dumpBucket)
	post := &dumpBucket{T: dumpKindBucket, DB: user.DB, Name: "Post", Fields: []dumpField{{Name: "Title", Type: "string"}}, Aggregates: []dumpAggregate{}, Unsupported: []string{}}
	mutate(user, post)
	records = append(records[:3], append([]any{post}, records[3:]...)...)
	counts := dumpVerifyTestCounts
	counts.Buckets = 2
	return writeVerifyTestDump(t, records, counts)
}

// TestVerifyRefusesALinkToABucketNotInTheFile is T13: verify runs restore's link check with no
// server. A target the file neither holds nor reports as dead fails it (on 1.1 it printed
// Verified); a field the file reports dead, or an <unavailable> one, passes.
func TestVerifyRefusesALinkToABucketNotInTheFile(t *testing.T) {
	missing := verifiableLinkDump(t, func(_, post *dumpBucket) {
		post.Fields = append(post.Fields, dumpField{Name: "Author", Type: "string", Of: "Missing"})
	})
	var stdout, stderr bytes.Buffer
	if code := runRestoreVerify([]string{"--verify", missing}, &stdout, &stderr); code != ExitUsage {
		t.Errorf("verify of a link to a bucket not in the file: exit %d, want %d\nstdout: %s", code, ExitUsage, stdout.String())
	}
	for _, want := range []string{`Bucket "Post" field "Author"`, `"app.Missing"`, "not in this dump"} {
		if !strings.Contains(stderr.String(), want) {
			t.Errorf("the refusal does not say %q:\n%s", want, stderr.String())
		}
	}

	unavailable := verifiableLinkDump(t, func(_, post *dumpBucket) {
		post.Fields = append(post.Fields, dumpField{Name: "Author", Type: "string", Of: "<unavailable>"})
	})
	stdout.Reset()
	stderr.Reset()
	if code := runRestoreVerify([]string{"--verify", unavailable}, &stdout, &stderr); code != ExitOK {
		t.Errorf("verify of an <unavailable> link: exit %d, want 0\nstderr: %s", code, stderr.String())
	}

	stdout.Reset()
	stderr.Reset()
	if code := runRestoreVerify([]string{"--verify", deadLinkFile(t)}, &stdout, &stderr); code != ExitOK {
		t.Errorf("verify of a file that reports its dead links: exit %d, want 0\nstderr: %s", code, stderr.String())
	}
}

// TestRestorePassTwoReadsTheDeadLinksBeforeAnyCreate: the dead-link entry is at the end of the
// file, so pass 2 must have it before the first create; the plan then names the fields to
// create without their links, and a link the file does not report is still refused.
func TestRestorePassTwoReadsTheDeadLinksBeforeAnyCreate(t *testing.T) {
	path := deadLinkFile(t)
	plan, err := planRestoreTargets(context.Background(), &ringRestoreFlags{file: path}, &stubRestoreTarget{}, path)
	if err != nil {
		t.Fatalf("pass 2 refused a file that reports its dead links: %v", err)
	}
	room := &dumpBucket{DB: "app", Name: "Room", Fields: []dumpField{{Name: "Members"}, {Name: "Staff"}, {Name: "Old"}}}
	if got := plan.deadFields(room); strings.Join(got, ",") != "Members,Old" {
		t.Errorf("the plan drops the links of fields %v, want Members and Old", got)
	}
}

// TestRestoreCreatesADeadLinkedFieldWithoutItsLink is T13, on real servers: Room.Members is of
// User, User is dropped, the dump says so, and the restore makes Members a hashStore with no
// link and every element back, prints one line for it and exits 0.
func TestRestoreCreatesADeadLinkedFieldWithoutItsLink(t *testing.T) {
	sourceAddr, source := newRingTestHost(t)
	targetAddr, target := newRingTestHost(t)
	ctx := restoreTestContext(t)
	if _, err := source.CreateDatabase(ctx, "lnk", 1); err != nil {
		t.Fatal(err)
	}
	if _, err := source.CreateBucket(ctx, "lnk", "User", []ringclient.FieldDecl{{Name: "Name", Type: "string"}}); err != nil {
		t.Fatal(err)
	}
	if _, err := source.CreateBucket(ctx, "lnk", "Room", []ringclient.FieldDecl{
		{Name: "Title", Type: "string"}, {Name: "Members", Type: "hashStore", Of: "User"},
	}); err != nil {
		t.Fatal(err)
	}
	room := source.Bucket("lnk", "Room")
	if _, err := room.Insert(ctx, "r1", ringclient.Doc{"Title": "lobby"}); err != nil {
		t.Fatal(err)
	}
	written(t)(room.Put(ctx, "r1", "Members", "ada", bson.D{{Key: "Name", Value: "ada"}}))
	written(t)(room.Put(ctx, "r1", "Members", "grace", bson.D{{Key: "Name", Value: "grace"}}))
	if err := source.DropBucket(ctx, "lnk", "User"); err != nil {
		t.Fatalf("dropping the link's target: %v", err)
	}

	path := filepath.Join(t.TempDir(), "lnk.hoarddump")
	if code, stdout, stderr := dumpOnHost(t, sourceAddr, "--out", path); code != ExitOK {
		t.Fatalf("dump: exit %d\nstdout: %s\nstderr: %s", code, stdout, stderr)
	}
	if entry := leftOutEntryNamed(t, path, leftOutDeadLink); entry == nil || len(entry.Where) != 1 || entry.Where[0] != "lnk.Room.Members" {
		t.Fatalf("the dump's dead-link entry is %+v, want lnk.Room.Members", entry)
	}
	code, stdout, stderr := restoreOnHost(t, targetAddr, path, "--json")
	if code != ExitOK {
		t.Fatalf("restore: exit %d, want 0\nstdout: %s\nstderr: %s", code, stdout, stderr)
	}
	line := `Bucket "Room" field "Members" of database "lnk" was created without its link`
	if strings.Count(stderr, line) != 1 {
		t.Errorf("the restore does not print the dropped link once:\n%s", stderr)
	}
	if !strings.Contains(stdout, `"links_dropped":1`) {
		t.Errorf("--json does not count the dropped link:\n%s", stdout)
	}
	info, err := target.DescribeBucket(ctx, "lnk", "Room")
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, field := range info.Fields {
		if field.Name == "Members" {
			found = true
			if field.Type != "hashStore" || field.Of != "" {
				t.Errorf("Members is %s of %q on the target, want a hashStore with no link", field.Type, field.Of)
			}
		}
	}
	if !found {
		t.Fatal("the target's Room has no Members field")
	}
	page, err := target.Bucket("lnk", "Room").StoreList(ctx, "r1", "Members", 100, nil)
	if err != nil || len(page.Elements) != 2 {
		t.Errorf("Members holds %d elements on the target (%v), want both", len(page.Elements), err)
	}
	if _, err := target.DescribeBucket(ctx, "lnk", "User"); err == nil {
		t.Errorf("the restore created the dropped bucket User")
	} else if !strings.Contains(err.Error(), cluster.CodeNotFound.String()) {
		t.Logf("describing the absent User: %v", err)
	}
}
