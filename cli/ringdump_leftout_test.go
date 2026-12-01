package cli

import (
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/ringclient"
)

// TestLeftOutPlacesAreCapped is T11: an entry names at most leftOutPlaceCap places and counts
// the rest, so the list is O(kinds x 100) whatever the bucket count (rule 11).
func TestLeftOutPlacesAreCapped(t *testing.T) {
	var list leftOutList
	for index := range 1500 {
		list.add(leftOutQueueMessages, dumpQueueLeftOutWhy, dumpQueueLeftOutFix, fmt.Sprintf("app.B%d", index))
	}
	entries := list.list()
	if len(entries) != 1 {
		t.Fatalf("1,500 places of one what gave %d entries, want 1", len(entries))
	}
	if got := len(entries[0].Where); got != 100 {
		t.Errorf("the entry names %d places, want 100", got)
	}
	if got := entries[0].WhereMore; got != 1400 {
		t.Errorf("the entry counts %d places beyond its list, want 1,400", got)
	}
	if entries[0].Where[0] != "app.B0" || entries[0].Where[99] != "app.B99" {
		t.Errorf("the places are not the first 100 in the order met: %q ... %q", entries[0].Where[0], entries[0].Where[99])
	}
	if got := leftOutPlacesText(entries[0]); got != "app.B0, app.B1, app.B2, app.B3, app.B4, and 1,495 more" {
		t.Errorf("the printed places are %q", got)
	}
}

// leftOutStub is a ring of one database with the buckets each A2 test needs: a queue bucket,
// a hash bucket, a bucket that is being dropped, and a blob field beside a queue.
func leftOutStub(t *testing.T) *dumpStub {
	t.Helper()
	body, err := bson.Marshal(bson.D{{Key: dumpBucketIDField, Value: "u1"}, {Key: "Name", Value: "Ada"}})
	if err != nil {
		t.Fatal(err)
	}
	element, err := bson.Marshal(bson.D{{Key: "Product", Value: "tea"}})
	if err != nil {
		t.Fatal(err)
	}
	entries := []ringclient.Entry{{ID: "u1", Body: bson.Raw(body)}}
	return &dumpStub{
		servers:       []dumpServer{{ID: "node-a", Version: "1.1.0"}, {ID: "node-b", Version: "1.1.0"}, {ID: "node-c", Version: "1.1.1"}},
		databasePages: dumpStubDatabasePages([]ringclient.DatabaseSummary{{Name: "app", RF: 1}}, 500),
		bucketPages: map[string][]ringclient.BucketPage{
			"app": dumpStubBucketPages([]ringclient.BucketSummary{
				{Name: "Files", State: "active"}, {Name: "Old", State: "dropping"},
				{Name: "Orders", State: "active"}, {Name: "Users", State: "active"},
			}, 500),
		},
		descriptions: map[string]ringclient.DatabaseDescription{"app": {Name: "app", RF: 1, Storage: "disk"}},
		declarations: map[string]ringclient.BucketInfo{
			"app/Files": {Database: "app", Name: "Files", State: "active", Fields: []ringclient.FieldInfo{
				{Name: dumpBucketIDField, Type: "string"}, {Name: "Name", Type: "string"}, {Name: "Data", Type: "blobStore"},
			}},
			"app/Orders": {Database: "app", Name: "Orders", State: "active", Fields: []ringclient.FieldInfo{
				{Name: dumpBucketIDField, Type: "string"}, {Name: "Name", Type: "string"}, {Name: "Lines", Type: "fifoStore"},
			}},
			"app/Users": {Database: "app", Name: "Users", State: "active", Fields: []ringclient.FieldInfo{
				{Name: dumpBucketIDField, Type: "string"}, {Name: "Name", Type: "string"}, {Name: "Friends", Type: "hashStore"},
			}},
		},
		documentPages: map[string][]ringclient.EntryPage{
			"app/Files":  dumpStubDocumentPages(entries, ringDumpListPageSize),
			"app/Orders": dumpStubDocumentPages(entries, ringDumpListPageSize),
			"app/Users":  dumpStubDocumentPages(entries, ringDumpListPageSize),
		},
		elementPages: map[string][]ringclient.ElementPage{
			"app/Orders/u1/Lines": dumpStubElementPages(ringclient.ElementPage{Elements: []bson.Raw{bson.Raw(element)}}, 1000),
		},
	}
}

// TestDumpWritesFormatTwoWithSourceAndTotals: the header says version 2, the source record is
// second and names every member read in member id order, the totals record is the last
// before the summary, and the summary's record count includes both new records.
func TestDumpWritesFormatTwoWithSourceAndTotals(t *testing.T) {
	stub := leftOutStub(t)
	outPath := filepath.Join(t.TempDir(), "two.hoarddump")
	code, stdout, stderr := runStubDump(t, stub, "--out", outPath)
	if code != ExitOK {
		t.Fatalf("dump: exit %d\nstdout: %s\nstderr: %s", code, stdout, stderr)
	}
	records := readDumpRecords(t, outPath)
	header, isHeader := records[0].(*dumpHeader)
	if !isHeader || header.V != 2 {
		t.Fatalf("the first record is %#v, want a header of version 2", records[0])
	}
	source, isSource := records[1].(*dumpSource)
	if !isSource {
		t.Fatalf("the second record is %T, want the source record", records[1])
	}
	if want := stub.servers; fmt.Sprint(source.Servers) != fmt.Sprint(want) {
		t.Errorf("source.servers is %v, want every member read, in member id order: %v", source.Servers, want)
	}
	if !source.Whole || source.Settled || source.Users != dumpUsersNotAsked {
		t.Errorf("source is %+v, want whole, not settled, users %q", source, dumpUsersNotAsked)
	}
	summaryAt := len(records) - 2
	summary, isSummary := records[summaryAt].(*dumpSummaryRecord)
	if !isSummary {
		t.Fatalf("the record before the footer is %T, want the summary", records[summaryAt])
	}
	if _, isTotals := records[summaryAt-1].(*dumpTotals); !isTotals {
		t.Errorf("the record before the summary is %T, want totals", records[summaryAt-1])
	}
	if summary.Records != int64(summaryAt) {
		t.Errorf("the summary counts %d records, and %d stand before it (source and totals included)", summary.Records, summaryAt)
	}
	verification, err := verifyDump(outPath)
	if err != nil {
		t.Fatalf("restore --verify's check refuses the format 2 file: %v", err)
	}
	if verification.Records != int64(summaryAt) {
		t.Errorf("the verification counts %d records, want %d", verification.Records, summaryAt)
	}
}

// TestDumpListsWhatItLeftOut: a queue bucket and a dropping bucket give two entries in the
// totals record, the list at the end of the run and the --json left_out, and a whole dump
// says its accounts are not in it.
func TestDumpListsWhatItLeftOut(t *testing.T) {
	stub := leftOutStub(t)
	outPath := filepath.Join(t.TempDir(), "left.hoarddump")
	code, stdout, stderr := runStubDump(t, stub, "--out", outPath, "--json")
	if code != ExitOK {
		t.Fatalf("dump: exit %d\nstdout: %s\nstderr: %s", code, stdout, stderr)
	}
	var totals *dumpTotals
	for _, record := range readDumpRecords(t, outPath) {
		if found, isTotals := record.(*dumpTotals); isTotals {
			totals = found
		}
	}
	if totals == nil {
		t.Fatal("the file holds no totals record")
	}
	places := map[string][]string{}
	for _, entry := range totals.LeftOut {
		places[entry.What] = entry.Where
	}
	if fmt.Sprint(places[leftOutQueueMessages]) != "[app.Orders]" {
		t.Errorf("the queue-messages entry names %v, want [app.Orders]", places[leftOutQueueMessages])
	}
	if fmt.Sprint(places[leftOutDroppedBucket]) != "[app.Old]" {
		t.Errorf("the dropped-bucket entry names %v, want [app.Old]", places[leftOutDroppedBucket])
	}
	if _, users := places[leftOutUsers]; !users {
		t.Errorf("a whole dump has no users entry: %+v", totals.LeftOut)
	}
	if len(totals.LeftOut) != 3 {
		t.Errorf("the totals record holds %d entries, want 3 (queue-messages, dropped-bucket, users): %+v", len(totals.LeftOut), totals.LeftOut)
	}
	end := stderr[strings.Index(stderr, "Done: "):]
	for _, want := range []string{leftOutHeading, "  queue-messages: " + dumpQueueLeftOutLine + " (app.Orders)", "  dropped-bucket: ", "(app.Old)", "  users: " + leftOutUsersWhy} {
		if !strings.Contains(end, want) {
			t.Errorf("the end of the run does not say %q:\n%s", want, end)
		}
	}
	if strings.Contains(stderr, leftOutNothingLine) {
		t.Errorf("the run says nothing was left out, and it left three things out:\n%s", stderr)
	}
	var object struct {
		Users   ringDumpJSONUsers `json:"users"`
		LeftOut []dumpLeftOut     `json:"left_out"`
		Queue   bool              `json:"queue_messages_left_out"`
	}
	if err := json.Unmarshal([]byte(stdout), &object); err != nil {
		t.Fatalf("the --json object does not parse: %v\n%s", err, stdout)
	}
	if len(object.LeftOut) != 3 || object.Users.Word != dumpUsersNotAsked || !object.Queue {
		t.Errorf("--json says users %+v, left_out %+v, queue_messages_left_out %v", object.Users, object.LeftOut, object.Queue)
	}
}

// TestDumpSaysNothingWasLeftOut: a scoped dump of buckets without a queue field leaves
// nothing out, writes an empty list and says so.
func TestDumpSaysNothingWasLeftOut(t *testing.T) {
	stub := leftOutStub(t)
	outPath := filepath.Join(t.TempDir(), "users.hoarddump")
	code, stdout, stderr := runStubDump(t, stub, "--db", "app", "--bucket", "Users", "--out", outPath, "--json")
	if code != ExitOK {
		t.Fatalf("dump: exit %d\nstdout: %s\nstderr: %s", code, stdout, stderr)
	}
	if !strings.Contains(stderr, leftOutNothingLine) || strings.Contains(stderr, leftOutHeading) {
		t.Errorf("a dump that left nothing out does not say so:\n%s", stderr)
	}
	for _, record := range readDumpRecords(t, outPath) {
		if totals, isTotals := record.(*dumpTotals); isTotals && len(totals.LeftOut) != 0 {
			t.Errorf("the totals record lists %+v, want nothing", totals.LeftOut)
		}
		if source, isSource := record.(*dumpSource); isSource && source.Whole {
			t.Errorf("a --bucket dump says it is whole")
		}
	}
	if !strings.Contains(stdout, `"left_out":[]`) {
		t.Errorf("--json does not carry an empty left_out list:\n%s", stdout)
	}
}

// TestDumpPrintsNoBlobLine inverts 1.1's blob warning: no ring request writes a blob payload
// (T8), so nothing of a blob field is left out, no line says otherwise, the bucket record's
// unsupported list is empty and the field is never listed.
func TestDumpPrintsNoBlobLine(t *testing.T) {
	stub := leftOutStub(t)
	outPath := filepath.Join(t.TempDir(), "files.hoarddump")
	code, stdout, stderr := runStubDump(t, stub, "--db", "app", "--bucket", "Files", "--out", outPath)
	if code != ExitOK {
		t.Fatalf("dump: exit %d\nstdout: %s\nstderr: %s", code, stdout, stderr)
	}
	if strings.Contains(stderr, "blob") {
		t.Errorf("the run speaks of blobs, and no blob payload can exist on the ring:\n%s", stderr)
	}
	for _, record := range readDumpRecords(t, outPath) {
		if bucket, isBucket := record.(*dumpBucket); isBucket && len(bucket.Unsupported) != 0 {
			t.Errorf("the bucket record's unsupported is %v, want empty", bucket.Unsupported)
		}
	}
	for _, asked := range stub.callCounts().storeListFields {
		if strings.HasSuffix(asked, "/Data") {
			t.Errorf("StoreList was asked for the blob field %s", asked)
		}
	}
}

// TestAVersionTwoFileHoldsItsSourceAndTotals: the reader refuses as damage a version 2 file
// without its source record second or without its totals record, because a restore of it
// could not repeat what the dump left out; and a version 1 file that holds a version 2 kind.
func TestAVersionTwoFileHoldsItsSourceAndTotals(t *testing.T) {
	versionTwo := dumpTestHeader()
	versionTwo.V = 2
	source := &dumpSource{T: dumpKindSource, Servers: []dumpServer{stubDumpServer}, Users: dumpUsersNotAsked}
	totals := &dumpTotals{T: dumpKindTotals, LeftOut: []dumpLeftOut{}}
	body := dumpVerifyTestRecords(t, "hashStore")[1:]
	cases := []struct {
		name    string
		records []any
		damaged bool
	}{
		{"source and totals", append(append([]any{versionTwo, source}, body...), totals), false},
		{"no source", append(append([]any{versionTwo}, body...), totals), true},
		{"no totals", append([]any{versionTwo, source}, body...), true},
		{"totals before the content", append([]any{versionTwo, source, totals}, body...), true},
		{"version 1 with a source", append(append([]any{dumpTestHeader(), source}, body...), totals), true},
	}
	for _, testCase := range cases {
		path := writeVerifyTestDump(t, testCase.records, dumpVerifyTestCounts)
		_, err := verifyDump(path)
		if testCase.damaged && !errors.Is(err, errDumpDamaged) {
			t.Errorf("%s: verify gave %v, want damage", testCase.name, err)
		}
		if !testCase.damaged && err != nil {
			t.Errorf("%s: verify gave %v, want a verified file", testCase.name, err)
		}
	}
}
