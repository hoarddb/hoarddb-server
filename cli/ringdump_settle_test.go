package cli

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/ringclient"
)

// settleStub is one bucket with one queue entity, whose queue count the test scripts.
func settleStub(t *testing.T, counts []int64) *dumpStub {
	t.Helper()
	body, err := bson.Marshal(bson.D{{Key: dumpBucketIDField, Value: "j1"}, {Key: "Name", Value: "first"}})
	if err != nil {
		t.Fatal(err)
	}
	entries := []ringclient.Entry{{ID: "j1", Body: bson.Raw(body)}}
	return &dumpStub{
		databasePages: dumpStubDatabasePages([]ringclient.DatabaseSummary{{Name: "app", RF: 1}}, 500),
		bucketPages: map[string][]ringclient.BucketPage{
			"app": dumpStubBucketPages([]ringclient.BucketSummary{{Name: "Jobs", State: "active"}}, 500),
		},
		descriptions: map[string]ringclient.DatabaseDescription{"app": {Name: "app", RF: 1, Storage: "disk"}},
		declarations: map[string]ringclient.BucketInfo{
			"app/Jobs": {Database: "app", Name: "Jobs", State: "active", Fields: []ringclient.FieldInfo{
				{Name: dumpBucketIDField, Type: "string"}, {Name: "Name", Type: "string"}, {Name: "Queue", Type: "fifoStore"},
			}},
		},
		documentPages: map[string][]ringclient.EntryPage{"app/Jobs": dumpStubDocumentPages(entries, ringDumpListPageSize)},
		storeCounts:   map[string][]int64{"app/Jobs/j1/Queue": counts},
	}
}

// leftOutEntryNamed is the entry of one what in the totals record, or nil.
func leftOutEntryNamed(t *testing.T, outPath, what string) *dumpLeftOut {
	t.Helper()
	records := readDumpRecords(t, outPath)
	for _, record := range records {
		if totals, isTotals := record.(*dumpTotals); isTotals {
			for index := range totals.LeftOut {
				if totals.LeftOut[index].What == what {
					return &totals.LeftOut[index]
				}
			}
		}
	}
	return nil
}

// TestSettleStopsWhenTheCountFalls is T2b: a count that falls between two acks means a
// consumer or a writer is running, or elements expired. The loop stops at once and the field
// is named under queue-changed, with its entity.
func TestSettleStopsWhenTheCountFalls(t *testing.T) {
	stub := settleStub(t, []int64{3, 2})
	outPath := filepath.Join(t.TempDir(), "falls.hoarddump")
	code, stdout, stderr := runStubDump(t, stub, "--out", outPath, "--settle-queues")
	if code != ExitOK {
		t.Fatalf("dump --settle-queues: exit %d\nstdout: %s\nstderr: %s", code, stdout, stderr)
	}
	if got := stub.callCounts().acksFor("app/Jobs/j1/Queue"); got != 1 {
		t.Errorf("the loop sent %d acks after the count fell from 3 to 2, want 1", got)
	}
	entry := leftOutEntryNamed(t, outPath, leftOutQueueChanged)
	if entry == nil || len(entry.Where) != 1 || entry.Where[0] != `app.Jobs["j1"].Queue` {
		t.Errorf("the queue-changed entry is %+v, want one place app.Jobs[\"j1\"].Queue", entry)
	}
	if !strings.Contains(stderr, leftOutQueueChanged) {
		t.Errorf("the run's list does not print queue-changed:\n%s", stderr)
	}
}

// TestSettleStopsAtTheCap is T2c: a count that rises for ever (a writer is running) is cut
// at 1,000 acks, and the field is named under queue-changed.
func TestSettleStopsAtTheCap(t *testing.T) {
	stub := settleStub(t, nil)
	var asked int64
	// Past 5,000 reads the count falls, so a loop with no cap of its own still ends and fails
	// the assertion below instead of hanging the test.
	stub.storeCountFn = func(string) int64 {
		asked++
		if asked > 5000 {
			return 0
		}
		return asked
	}
	outPath := filepath.Join(t.TempDir(), "cap.hoarddump")
	code, stdout, stderr := runStubDump(t, stub, "--out", outPath, "--settle-queues")
	if code != ExitOK {
		t.Fatalf("dump --settle-queues: exit %d\nstdout: %s\nstderr: %s", code, stdout, stderr)
	}
	if got := stub.callCounts().acksFor("app/Jobs/j1/Queue"); got != 1000 {
		t.Errorf("a count that always rises got %d acks, want the cap of 1,000", got)
	}
	if entry := leftOutEntryNamed(t, outPath, leftOutQueueChanged); entry == nil || len(entry.Where) != 1 {
		t.Errorf("the queue-changed entry is %+v, want the field at the cap", entry)
	}
}

// TestSettleStopsWhenTheCountHolds: the normal end. Two rounds return leases and the third
// finds nothing more to return, so the field is settled and not named under queue-changed.
func TestSettleStopsWhenTheCountHolds(t *testing.T) {
	stub := settleStub(t, []int64{0, 2, 4, 4})
	outPath := filepath.Join(t.TempDir(), "holds.hoarddump")
	code, stdout, stderr := runStubDump(t, stub, "--out", outPath, "--settle-queues")
	if code != ExitOK {
		t.Fatalf("dump --settle-queues: exit %d\nstdout: %s\nstderr: %s", code, stdout, stderr)
	}
	if got := stub.callCounts().acksFor("app/Jobs/j1/Queue"); got != 3 {
		t.Errorf("the loop sent %d acks over counts 0, 2, 4, 4, want 3", got)
	}
	if entry := leftOutEntryNamed(t, outPath, leftOutQueueChanged); entry != nil {
		t.Errorf("a field that settled is named under queue-changed: %+v", entry)
	}
	source, isSource := readDumpRecords(t, outPath)[1].(*dumpSource)
	if !isSource || !source.Settled {
		t.Errorf("source is %+v, want settled true", source)
	}
}

// TestDumpWithoutTheFlagNeverAcks: the dump stays read-only unless it is asked to settle.
func TestDumpWithoutTheFlagNeverAcks(t *testing.T) {
	stub := settleStub(t, []int64{1})
	code, stdout, stderr := runStubDump(t, stub, "--out", filepath.Join(t.TempDir(), "plain.hoarddump"))
	if code != ExitOK {
		t.Fatalf("dump: exit %d\nstdout: %s\nstderr: %s", code, stdout, stderr)
	}
	if calls := stub.callCounts(); len(calls.acks) != 0 || calls.storeCounts != 0 {
		t.Errorf("a dump without --settle-queues made %d acks and %d count reads, want none", len(calls.acks), calls.storeCounts)
	}
}

// TestSettleNeedsTheWriterRole: an ack needs the writer role on the database. A reader is
// refused by name with exit 2 and no file.
func TestSettleNeedsTheWriterRole(t *testing.T) {
	stub := settleStub(t, []int64{0})
	stub.failures = map[string]error{"AckLease app/Jobs/j1/Queue": &ringclient.Error{Code: cluster.CodePermissionDenied, Message: "user may not write"}}
	outPath := filepath.Join(t.TempDir(), "reader.hoarddump")
	code, stdout, stderr := runStubDump(t, stub, "--out", outPath, "--settle-queues")
	if code != ExitRefused {
		t.Fatalf("dump --settle-queues as a reader: exit %d, want %d\nstdout: %s\nstderr: %s", code, ExitRefused, stdout, stderr)
	}
	for _, want := range []string{`--settle-queues needs the writer role on database "app"`, `user "root" may not write there`, "leave out --settle-queues"} {
		if !strings.Contains(stderr, want) {
			t.Errorf("the refusal does not say %q:\n%s", want, stderr)
		}
	}
	requireNoDumpFile(t, outPath)
}

// settleElement is one queue element of about 1 MiB: six of them are over the return step's
// 2.4 MiB budget, so one ack cannot give them all back.
func settleElement(t *testing.T, number int) bson.Raw {
	t.Helper()
	raw, err := bson.Marshal(bson.D{{Key: "n", Value: int32(number)}, {Key: "pad", Value: strings.Repeat("x", 1_048_000-64)}})
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

// TestSettleQueuesReturnsEveryAbandonedLease is T2, on the real server: six leases of one
// 1,048,000-byte element each, abandoned and run out. A one-ack settle returns two of them
// (the budget), so only six elements in their positions prove the loop.
func TestSettleQueuesReturnsEveryAbandonedLease(t *testing.T) {
	addr, client := newRingTestHost(t)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	if _, err := client.CreateDatabase(ctx, "app", 1); err != nil {
		t.Fatal(err)
	}
	if _, err := client.CreateBucket(ctx, "app", "Jobs", []ringclient.FieldDecl{{Name: "Name", Type: "string"}, {Name: "Queue", Type: "fifoStore"}}); err != nil {
		t.Fatal(err)
	}
	jobs := client.Bucket("app", "Jobs")
	if _, err := jobs.Upsert(ctx, "j1", ringclient.Doc{"Name": "first"}); err != nil {
		t.Fatal(err)
	}
	for number := range 6 {
		if _, err := jobs.Push(ctx, "j1", "Queue", settleElement(t, number)); err != nil {
			t.Fatalf("push %d: %v", number, err)
		}
	}
	for range 6 {
		lease, err := jobs.Claim(ctx, "j1", "Queue", 1)
		if err != nil || len(lease.Elements) != 1 {
			t.Fatalf("claim: %v, %d elements", err, len(lease.Elements))
		}
		if _, err := jobs.Extend(ctx, "j1", "Queue", lease.ID, 1000); err != nil {
			t.Fatalf("shortening the lease to the minimum: %v", err)
		}
	}
	// The leases are abandoned. The server's clock is this host's, so wait past the longest
	// deadline plus a margin; a fixed shorter sleep would leave one still live.
	time.Sleep(2500 * time.Millisecond)
	if count, err := jobs.StoreCount(ctx, "j1", "Queue"); err != nil || count != 0 {
		t.Fatalf("the queue holds %d elements before the dump (%v), want 0: every message is under a lease", count, err)
	}

	plain := filepath.Join(t.TempDir(), "plain.hoarddump")
	if code, stdout, stderr := dumpOnHost(t, addr, "--out", plain); code != ExitOK {
		t.Fatalf("dump: exit %d\nstdout: %s\nstderr: %s", code, stdout, stderr)
	}
	if got := len(queueElementsOf(t, plain)); got != 0 {
		t.Errorf("a dump without the flag holds %d queue elements, want 0", got)
	}
	if leftOutEntryNamed(t, plain, leftOutQueueMessages) == nil {
		t.Errorf("a dump without the flag does not say queue messages may be left out")
	}

	settled := filepath.Join(t.TempDir(), "settled.hoarddump")
	if code, stdout, stderr := dumpOnHost(t, addr, "--out", settled, "--settle-queues"); code != ExitOK {
		t.Fatalf("dump --settle-queues: exit %d\nstdout: %s\nstderr: %s", code, stdout, stderr)
	}
	elements := queueElementsOf(t, settled)
	if len(elements) != 6 {
		t.Fatalf("the settled dump holds %d queue elements, want all 6 (a one-ack settle returns 2)", len(elements))
	}
	for position, element := range elements {
		if got := element.Lookup("n").Int32(); got != int32(position) {
			t.Errorf("element at position %d is number %d, want it back in its own position", position, got)
		}
	}
	if source, isSource := readDumpRecords(t, settled)[1].(*dumpSource); !isSource || !source.Settled {
		t.Errorf("source is %+v, want settled true", source)
	}
	if entry := leftOutEntryNamed(t, settled, leftOutQueueChanged); entry != nil {
		t.Errorf("a quiet ring's settle is named under queue-changed: %+v", entry)
	}
	if got := fmt.Sprint(len(elements)); got != "6" {
		t.Fatal(got)
	}
}

// queueElementsOf is every element of every elems record of a file, in file order.
func queueElementsOf(t *testing.T, path string) []bson.Raw {
	t.Helper()
	var elements []bson.Raw
	for _, record := range readDumpRecords(t, path) {
		if chunk, isElems := record.(*dumpElems); isElems {
			elements = append(elements, chunk.Els...)
		}
	}
	return elements
}
