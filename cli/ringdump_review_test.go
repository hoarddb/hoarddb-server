package cli

import (
	"bytes"
	"context"
	"fmt"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/internal/repofile"
	"github.com/hoarddb/hoarddb-server/ringclient"
)

// manyDeadLinksStub is database app with count buckets that each link to "Gone", a bucket the
// ring no longer holds.
func manyDeadLinksStub(count int) *dumpStub {
	var summaries []ringclient.BucketSummary
	declarations := map[string]ringclient.BucketInfo{}
	for index := range count {
		name := fmt.Sprintf("B%03d", index)
		summaries = append(summaries, ringclient.BucketSummary{Name: name, State: "active"})
		declarations["app/"+name] = ringclient.BucketInfo{Database: "app", Name: name, State: "active", Fields: []ringclient.FieldInfo{
			{Name: dumpBucketIDField, Type: "string"}, {Name: "L", Type: "hashStore", Of: "Gone"},
		}}
	}
	return &dumpStub{
		databasePages: dumpStubDatabasePages([]ringclient.DatabaseSummary{{Name: "app", RF: 1}}, 500),
		bucketPages:   map[string][]ringclient.BucketPage{"app": dumpStubBucketPages(summaries, 500)},
		descriptions:  map[string]ringclient.DatabaseDescription{"app": {Name: "app", RF: 1, Storage: "disk"}},
		declarations:  declarations,
	}
}

// TestEveryDeadLinkIsCarriedPastTheCap (F1): the printed list names five places and the file's
// entry for the other kinds keeps 100, but restore and verify read the dead-link entry as the whole
// set, so 101 dead links must all be in it, or a file the dump called whole is refused.
func TestEveryDeadLinkIsCarriedPastTheCap(t *testing.T) {
	outPath := filepath.Join(t.TempDir(), "many.hoarddump")
	if code, stdout, stderr := runStubDump(t, manyDeadLinksStub(101), "--out", outPath); code != ExitOK {
		t.Fatalf("dump: exit %d\nstdout: %s\nstderr: %s", code, stdout, stderr)
	}
	entry := leftOutEntryNamed(t, outPath, leftOutDeadLink)
	if entry == nil || len(entry.Where)+int(entry.WhereMore) != 101 || entry.WhereMore != 0 {
		t.Fatalf("the dead-link entry is %+v, want all 101 places and none counted beyond", entry)
	}
	var stdout, stderr bytes.Buffer
	if code := runRestoreVerify([]string{"--verify", outPath}, &stdout, &stderr); code != ExitOK {
		t.Errorf("verify refused a file with 101 dead links: exit %d\n%s", code, stderr.String())
	}
	if _, err := planRestoreTargets(context.Background(), &ringRestoreFlags{file: outPath}, &stubRestoreTarget{}, outPath); err != nil {
		t.Errorf("pass 2 refused a file with 101 dead links: %v", err)
	}
}

// TestALinkToABucketTheFileHoldsIsNotDeadWhenItIsDroppedLater (F2): User is written first, Room
// links to it, and the ring drops User before the dump ends. The file holds User, so the link is
// not dead and restore must keep it.
func TestALinkToABucketTheFileHoldsIsNotDeadWhenItIsDroppedLater(t *testing.T) {
	stub := deadLinkStub(t)
	stub.bucketPages["app"] = dumpStubBucketPages([]ringclient.BucketSummary{{Name: "User", State: "active"}, {Name: "Room", State: "active"}}, 500)
	stub.describeHook = func(_, bucket string, call int) (ringclient.BucketInfo, error, bool) {
		if bucket == "User" && call > 1 {
			return ringclient.BucketInfo{}, &ringclient.Error{Code: cluster.CodeNotFound, Message: "dropped"}, true
		}
		return ringclient.BucketInfo{}, nil, false
	}
	outPath := filepath.Join(t.TempDir(), "later.hoarddump")
	if code, stdout, stderr := runStubDump(t, stub, "--out", outPath); code != ExitOK {
		t.Fatalf("dump: exit %d\nstdout: %s\nstderr: %s", code, stdout, stderr)
	}
	for _, place := range leftOutPlaces(t, outPath, leftOutDeadLink) {
		if place == "app.Room.Staff" {
			t.Errorf("Room.Staff is reported dead, but its target User is in the file")
		}
	}
}

// leftOutPlaces is the places of one entry, or nil.
func leftOutPlaces(t *testing.T, outPath, what string) []string {
	t.Helper()
	if entry := leftOutEntryNamed(t, outPath, what); entry != nil {
		return entry.Where
	}
	return nil
}

// TestADeadLinkTargetTheSessionMayNotDescribeOrIsDroppingIsDead: a target the ring answers
// PERMISSION_DENIED for is hidden from the dumping session, and one that is dropping is leaving;
// both are dead links. The two cases are two guards in the decision.
func TestADeadLinkTargetTheSessionMayNotDescribeOrIsDroppingIsDead(t *testing.T) {
	for name, answer := range map[string]func() (ringclient.BucketInfo, error){
		"permission denied": func() (ringclient.BucketInfo, error) {
			return ringclient.BucketInfo{}, &ringclient.Error{Code: cluster.CodePermissionDenied, Message: "may not describe"}
		},
		"dropping": func() (ringclient.BucketInfo, error) {
			return ringclient.BucketInfo{Database: "app", Name: "Gone", State: dumpBucketDroppingState}, nil
		},
	} {
		t.Run(name, func(t *testing.T) {
			stub := deadLinkStub(t)
			stub.describeHook = func(_, bucket string, _ int) (ringclient.BucketInfo, error, bool) {
				if bucket == "Gone" {
					info, err := answer()
					return info, err, true
				}
				return ringclient.BucketInfo{}, nil, false
			}
			outPath := filepath.Join(t.TempDir(), "hidden.hoarddump")
			if code, stdout, stderr := runStubDump(t, stub, "--out", outPath); code != ExitOK {
				t.Fatalf("dump: exit %d\nstdout: %s\nstderr: %s", code, stdout, stderr)
			}
			if got := strings.Join(leftOutPlaces(t, outPath, leftOutDeadLink), ","); got != "app.Room.Members,app.Room.Old" {
				t.Errorf("dead-link names %q, want Members and Old", got)
			}
		})
	}
}

// TestADumpOfOneBucketSaysWhenItsLinkTargetIsLeftOut (F8): Room links to User, and --bucket Room
// leaves User out of the file. Restore and verify refuse such a file, so the dump says so, naming
// the field and the fix, instead of saying nothing was left out.
func TestADumpOfOneBucketSaysWhenItsLinkTargetIsLeftOut(t *testing.T) {
	stub := deadLinkStub(t)
	outPath := filepath.Join(t.TempDir(), "room.hoarddump")
	code, stdout, stderr := runStubDump(t, stub, "--db", "app", "--bucket", "Room", "--out", outPath)
	if code != ExitOK {
		t.Fatalf("dump: exit %d\nstdout: %s\nstderr: %s", code, stdout, stderr)
	}
	for _, want := range []string{`Bucket "Room" field "Staff" of database "app" links to bucket "User"`, "not in this file", "hoarddb dump --db app"} {
		if !strings.Contains(stderr, want) {
			t.Errorf("the dump does not say %q:\n%s", want, stderr)
		}
	}
	if places := leftOutPlaces(t, outPath, leftOutDeadLink); strings.Contains(strings.Join(places, ","), "Staff") {
		t.Errorf("a link to a bucket that exists is reported dead: %v", places)
	}
}

// TestNoteLinksKeepsOneEntryPerTarget (F3): a million buckets linking to one shared bucket keep
// one entry, not a place string each.
func TestNoteLinksKeepsOneEntryPerTarget(t *testing.T) {
	run := &ringDumpRun{flags: &ringDumpFlags{}}
	for index := range 20000 {
		run.noteLinks("app", fmt.Sprintf("B%d", index), ringclient.BucketInfo{Fields: []ringclient.FieldInfo{{Name: "L", Type: "string", Of: "Shared"}}})
	}
	if len(run.linkTargets) != 1 {
		t.Errorf("the run keeps %d link targets for one shared bucket, want 1", len(run.linkTargets))
	}
	if size := reflect.TypeOf(run.linkTargets).Elem().Size(); size != 0 {
		t.Errorf("each link target carries %d bytes of per-field data, want none: the places are read back from the file", size)
	}
}

// TestSettleSurvivesADocumentDeletedAtAnyOfItsThreeCalls (F5): the first count, the ack and the
// count after the ack each answer NOT_FOUND for a document deleted behind the dump, which is
// not a failure of the run.
func TestSettleSurvivesADocumentDeletedAtAnyOfItsThreeCalls(t *testing.T) {
	gone := &ringclient.Error{Code: cluster.CodeNotFound, Message: "no such document"}
	for name, script := range map[string]func(*dumpStub){
		"first count": func(s *dumpStub) {
			s.storeCountFailAt, s.storeCountErr = map[string]int{"app/Jobs/j1/Queue": 1}, gone
		},
		"ack": func(s *dumpStub) { s.failures = map[string]error{"AckLease app/Jobs/j1/Queue": gone} },
		"count after the ack": func(s *dumpStub) {
			s.storeCountFailAt, s.storeCountErr = map[string]int{"app/Jobs/j1/Queue": 2}, gone
		},
	} {
		t.Run(name, func(t *testing.T) {
			stub := settleStub(t, []int64{1})
			script(stub)
			code, stdout, stderr := runStubDump(t, stub, "--out", filepath.Join(t.TempDir(), "gone.hoarddump"), "--settle-queues")
			if code != ExitOK {
				t.Fatalf("a document deleted at its %s aborted the dump: exit %d\nstdout: %s\nstderr: %s", name, code, stdout, stderr)
			}
		})
	}
}

// TestADocumentDeletedBeforeItsByKeyReadIsSkipped (spec 4.2 step 2): the id was listed, then the
// document was deleted, so its get answers NOT_FOUND and the dump goes on without it.
func TestADocumentDeletedBeforeItsByKeyReadIsSkipped(t *testing.T) {
	stub := largeDocsStub(t)
	delete(stub.documents, "app/Docs/b")
	outPath := filepath.Join(t.TempDir(), "skip.hoarddump")
	code, stdout, stderr := runStubDump(t, stub, "--out", outPath)
	if code != ExitOK {
		t.Fatalf("dump: exit %d\nstdout: %s\nstderr: %s", code, stdout, stderr)
	}
	if got := len(dumpDocsOf(readDumpRecords(t, outPath), "app", "Docs")); got != 2 {
		t.Errorf("the file holds %d documents, want the 2 that were not deleted", got)
	}
}

// TestASettledDumpAdmitsMessagesMayBeMissing (F4): the settle can stop early (spec 4.1), so the
// queue-messages entry of a settled dump never says the given-back messages are in the file
// without saying some may be missing, and the page and the limits page say the same.
func TestASettledDumpAdmitsMessagesMayBeMissing(t *testing.T) {
	outPath := filepath.Join(t.TempDir(), "settled.hoarddump")
	if code, stdout, stderr := runStubDump(t, settleStub(t, []int64{0}), "--out", outPath, "--settle-queues"); code != ExitOK {
		t.Fatalf("dump: exit %d\nstdout: %s\nstderr: %s", code, stdout, stderr)
	}
	entry := leftOutEntryNamed(t, outPath, leftOutQueueMessages)
	if entry == nil || !strings.Contains(entry.Why, "may be missing") {
		t.Errorf("the settled queue-messages entry is %+v, want it to say some may be missing", entry)
	}
	for _, page := range []string{"backup-restore.md", "limitations.md"} {
		text := repofile.Read(t, "docs/user/"+page)
		if !strings.Contains(string(text), "may be missing") && !strings.Contains(string(text), "may still\n  be missing") {
			t.Errorf("docs/user/%s does not say settled messages may be missing", page)
		}
	}
}
