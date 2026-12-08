package cli

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"
	"github.com/hoarddb/hoarddb-go/hoarddbwire/trust"
	"github.com/hoarddb/hoarddb-go/ring"
	ringwire "github.com/hoarddb/hoarddb-wire"
)

// These tests are C2's acceptance on the dev host: the dump reads the ring through
// github.com/hoarddb/hoarddb-go/ring, so every place it decides what a refusal means reads a
// *ring.Error and a ringwire.Code instead of ringclient's, the retry set covers a stale view,
// the run is bracketed on the committed view's ownership inputs and never the state sequence, and every client of the
// run shares one Login. Each test injects the driver's error where the old client's was, and
// states the user-visible behaviour the code must keep. They fail on the build before C2, where
// every classifier matches *ring.Error and a driver refusal is treated as an error the
// ring did not answer.
//
// The names all start with TestC2 so the fast gate is one command (section 4 of the note):
//
//	go test ./cli -count=1 -run '^(TestC2|TestOnlyListedFilesImportRingclient)'

// TestC2TheDumpNamesADriverRefusal is the seam the other refusal tests stand on: one function
// reads the code out of a driver refusal, through whatever the driver wrapped it in, and an
// error that is no refusal is not read as one.
func TestC2TheDumpNamesADriverRefusal(t *testing.T) {
	t.Run("a refusal the server sent", func(t *testing.T) {
		code, isRefusal := ringRefusalCodeOf(&ring.Error{Code: ringwire.CodeNotFound, Message: "no such document"})
		if !isRefusal {
			t.Fatalf("a driver refusal was not read as one (the dump decides from the code, never from the text)")
		}
		if code != ringwire.CodeNotFound {
			t.Errorf("the refusal reads as %v, want %v", code, ringwire.CodeNotFound)
		}
	})

	// Every admin call the dump makes is answered by ring/admin.go:Client.adminWithID, which
	// wraps the refusal ("describe_bucket: BUCKET_DROPPING: ..."). A classifier that asserts the
	// type on the error itself reads that as "the ring did not answer" (M7).
	t.Run("a refusal the driver wrapped", func(t *testing.T) {
		wrapped := fmt.Errorf("describe_bucket: %w", &ring.Error{Code: ringwire.CodeBucketDropping,
			Message: "bucket 7 in database 2 is being dropped or was dropped: retry in a moment"})
		code, isRefusal := ringRefusalCodeOf(wrapped)
		if !isRefusal {
			t.Fatalf("a refusal the driver wrapped was not read as one: admin calls always wrap it (ring/admin.go:Client.adminWithID)")
		}
		if code != ringwire.CodeBucketDropping {
			t.Errorf("the wrapped refusal reads as %v, want %v", code, ringwire.CodeBucketDropping)
		}
	})

	t.Run("an error the ring did not answer", func(t *testing.T) {
		code, isRefusal := ringRefusalCodeOf(errors.New("the disk filled while writing the elements"))
		if isRefusal {
			t.Errorf("an error the ring did not answer was read as a refusal (%v)", code)
		}
		if code != 0 {
			t.Errorf("a non-refusal carries code %v, want 0: no registered code stands for it", code)
		}
	})
}

// TestC2APageRefusedNotOwnerOrStaleEpochIsRetried: since the driver sends a keyed read to the
// owner from its own view, a view one refresh behind answers NOT_OWNER or STALE_EPOCH where
// ringclient let the server forward. Either refusal passes by itself, so the page is asked for
// again with the same cursor and the run completes (ringdump_retry.go:ringDumpRun.retryMovedPage
// and ringDumpPageRefusal).
func TestC2APageRefusedNotOwnerOrStaleEpochIsRetried(t *testing.T) {
	for _, refusal := range []struct {
		name string
		code ringwire.Code
	}{
		{name: "NOT_OWNER", code: ringwire.CodeNotOwner},
		{name: "STALE_EPOCH", code: ringwire.CodeStaleEpoch},
	} {
		t.Run(refusal.name, func(t *testing.T) {
			dumpShortRetryWait(t)
			stub := dumpRetryStub(t)
			stub.failuresFirst = map[string]failFirst{
				"StoreList app/Jobs/job-1/Queue": {skip: 1, count: 1, err: &ring.Error{Code: refusal.code,
					Message: "the client's view of the slot's owner is behind the cluster's. Refresh it and send the read again"}},
			}
			outPath := filepath.Join(t.TempDir(), "retried.hoarddump")

			code, stdout, stderr := runStubDump(t, stub, "--db", "app", "--parallel", "1", "--out", outPath)
			if code != ExitOK {
				t.Fatalf("a page refused %s and then answered: exit %d, want %d\nstdout: %s\nstderr: %s",
					refusal.name, code, ExitOK, stdout, stderr)
			}
			calls := stub.callCounts()
			if got := calls.storeListCallsFor("app/Jobs/job-1/Queue"); got != 3 {
				t.Errorf("the two-page queue was asked for %d times, want 3: the refusal passes by itself", got)
			}
			// The chain is the first page (no cursor), the refused second page, and its retry: a
			// retry of the same page passes the cursor of the call it repeats, not the first one.
			cursors := dumpRetryCursorsFor(calls, "app/Jobs/job-1/Queue")
			if len(cursors) != 3 {
				t.Fatalf("the stub logged %d cursors for the queue, want 3: %v", len(cursors), cursors)
			}
			if !bytes.Equal(cursors[1], cursors[2]) {
				t.Errorf("the second queue page was retried with cursor %v after it was refused with cursor %v; a retry passes the same cursor",
					cursors[2], cursors[1])
			}
			if len(cursors[1]) == 0 {
				t.Errorf("the refused second queue page was asked for with an empty cursor, so the fixture no longer pins that a retry repeats a cursor")
			}
			// One elems record holding both elements: the queue's second page is not full, so a
			// correct run writes one record, not one per element.
			held := dumpElemsOf(readDumpRecords(t, outPath), "app", "Jobs", "job-1", "Queue")
			if len(held) != 1 || len(held[0].Els) != 2 {
				t.Errorf("the file holds %d elems records of the queue, want 1 record of 2 elements", len(held))
			}
		})
	}
}

// TestC2ADocumentDeletedAfterItsListPageIsStillIn: a NOT_FOUND on a store page is the document
// deleted after its List entry, not a bucket that left. The doc record it already had stays in
// the file, its store is not read, and the run completes (ringdump_stores.go:documentIsGone).
func TestC2ADocumentDeletedAfterItsListPageIsStillIn(t *testing.T) {
	body := func(t *testing.T, id string) bson.Raw {
		t.Helper()
		raw, err := bson.Marshal(bson.D{{Key: dumpBucketIDField, Value: id}, {Key: "Name", Value: id}})
		if err != nil {
			t.Fatal(err)
		}
		return bson.Raw(raw)
	}
	stub := &dumpStub{
		databasePages: dumpStubDatabasePages([]ring.DatabaseSummary{{Name: "app", RF: 1}}, 500),
		bucketPages: map[string][]ring.BucketPage{
			"app": dumpStubBucketPages([]ring.BucketSummary{{Name: "User", State: "active"}}, 500),
		},
		descriptions: map[string]ring.DatabaseDescription{"app": {Name: "app", RF: 1, Storage: "disk"}},
		declarations: map[string]ring.BucketInfo{
			"app/User": {Database: "app", Name: "User", State: "active", Fields: []ring.FieldInfo{
				{Name: dumpBucketIDField, Type: "string"},
				{Name: "Feed", Type: "fifoStore"},
			}},
		},
		documentPages: map[string][]ring.EntryPage{
			"app/User": dumpStubDocumentPages([]ring.Entry{
				{ID: "u1", Body: body(t, "u1")},
				{ID: "u2", Body: body(t, "u2")},
			}, ringDumpListPageSize),
		},
		elementPages: map[string][]ring.ElementPage{
			"app/User/u1/Feed": {{Elements: []bson.Raw{dumpTestElement(t, "hello")}}},
		},
		failures: map[string]error{
			"StoreList app/User/u2/Feed": &ring.Error{Code: ringwire.CodeNotFound,
				Message: `document "u2" is not in app.User. Run 'db.User.list({limit: 10})' to see what exists`},
		},
	}
	outPath := filepath.Join(t.TempDir(), "deleted.hoarddump")

	code, stdout, stderr := runStubDump(t, stub, "--db", "app", "--out", outPath)
	if code != ExitOK {
		t.Fatalf("dumping with u2 deleted after its list entry: exit %d, want %d\nstdout: %s\nstderr: %s", code, ExitOK, stdout, stderr)
	}
	if strings.Contains(stderr, "u2") {
		t.Errorf("the dump warned about the deleted entity, and it does not warn per entity:\n%s", stderr)
	}
	records := readDumpRecords(t, outPath)
	docs := 0
	for _, record := range records {
		if doc, isDoc := record.(*dumpDoc); isDoc && (doc.ID == "u1" || doc.ID == "u2") {
			docs++
		}
	}
	if docs != 2 {
		t.Errorf("the dump holds %d of the two doc records, want both: a document deleted after it was listed is still in", docs)
	}
	if got := len(dumpElemsOf(records, "app", "User", "u1", "Feed")); got != 1 {
		t.Errorf("u1 has %d elems records, want 1", got)
	}
	if got := len(dumpElemsOf(records, "app", "User", "u2", "Feed")); got != 0 {
		t.Errorf("u2 has %d elems records, want none: its store was gone", got)
	}
	if _, err := verifyDump(outPath); err != nil {
		t.Errorf("the dump does not verify: %v", err)
	}
}

// TestC2ADocumentTooLargeForOneFrameIsRefusedWithItsFix: a RESULT_TOO_LARGE on the read by key
// (after a list too large for one frame) is a document the dump cannot carry, and the run says
// so with the server's own size sentence and the fix, and writes no file
// (ringdump_docs.go:isResultTooLarge and ringDumpRun.dumpPageByKey, which reads the message off
// the refusal as well as the code).
func TestC2ADocumentTooLargeForOneFrameIsRefusedWithItsFix(t *testing.T) {
	stub := &dumpStub{
		databasePages: dumpStubDatabasePages([]ring.DatabaseSummary{{Name: "app", RF: 1}}, 500),
		bucketPages: map[string][]ring.BucketPage{
			"app": dumpStubBucketPages([]ring.BucketSummary{{Name: "Docs", State: "active"}}, 500),
		},
		descriptions: map[string]ring.DatabaseDescription{"app": {Name: "app", RF: 1, Storage: "disk"}},
		declarations: map[string]ring.BucketInfo{
			"app/Docs": {Database: "app", Name: "Docs", State: "active", Fields: []ring.FieldInfo{
				{Name: dumpBucketIDField, Type: "string"},
				{Name: "Body", Type: "blobStore"},
			}},
		},
		documentPages: map[string][]ring.EntryPage{
			"app/Docs": {{Entries: []ring.Entry{{ID: "d1", Body: dumpTestBody(t, "d1", "one")}}}},
		},
		unprojectedTooLarge: map[string]error{
			"app/Docs": &ring.Error{Code: ringwire.CodeResultTooLarge,
				Message: "list app.Docs: the first document alone is 17825792 bytes"},
		},
		failures: map[string]error{
			"GetDocument app/Docs/d1": &ring.Error{Code: ringwire.CodeResultTooLarge,
				Message: "document app.Docs[d1] is 17825792 bytes, and one frame holds less"},
		},
	}
	outPath := filepath.Join(t.TempDir(), "toolarge.hoarddump")

	code, stdout, stderr := runStubDump(t, stub, "--db", "app", "--out", outPath)
	if code != ExitRefused {
		t.Fatalf("dumping a document too large for one frame: exit %d, want %d\nstdout: %s\nstderr: %s", code, ExitRefused, stdout, stderr)
	}
	for _, want := range []string{
		`Document "d1" of app.Docs cannot be read in one frame`,
		// The get's refusal does not carry the size structurally, so the line quotes the
		// server's message: a build that leaves this site on the old type loses it (M8).
		"The server said: document app.Docs[d1] is 17825792 bytes, and one frame holds less.",
		"Shrink or delete that document, then dump again",
	} {
		if !strings.Contains(stderr, want) {
			t.Errorf("the refusal does not say %q:\nstderr: %s", want, stderr)
		}
	}
	requireNoDumpFile(t, outPath)
}

// TestC2ASettleAckTheUserMayNotWriteIsRefusedWithTheWriterText: an ack needs the writer role. A
// driver PERMISSION_DENIED on the ack names the role, the user and the flag, and writes no file
// (ringdump_settle.go:ringDumpRun.settleField).
func TestC2ASettleAckTheUserMayNotWriteIsRefusedWithTheWriterText(t *testing.T) {
	stub := settleStub(t, []int64{0})
	stub.failures = map[string]error{
		"AckLease app/Jobs/j1/Queue": &ring.Error{Code: ringwire.CodePermissionDenied, Message: "user may not write"},
	}
	outPath := filepath.Join(t.TempDir(), "reader.hoarddump")

	code, stdout, stderr := runStubDump(t, stub, "--out", outPath, "--settle-queues")
	if code != ExitRefused {
		t.Fatalf("dump --settle-queues as a reader: exit %d, want %d\nstdout: %s\nstderr: %s", code, ExitRefused, stdout, stderr)
	}
	for _, want := range []string{`--settle-queues needs the writer role on database "app"`, `user "root" may not write there`, "leave out --settle-queues"} {
		if !strings.Contains(stderr, want) {
			t.Errorf("the refusal does not say %q:\nstderr: %s", want, stderr)
		}
	}
	requireNoDumpFile(t, outPath)
}

// TestC2ABucketDroppedDuringTheRunIsLeftOut: a BUCKET_DROPPING refusal while a listed bucket's
// declaration is read means the bucket left under the dump. The run keeps what it read, warns
// by name, leaves the bucket out of the file and still verifies
// (ringdump_enumerate.go:bucketLeftDuringTheDump). The refusal is wrapped the way
// ring/admin.go:Client.adminWithID wraps every describe, and its message carries none of the
// phrase the text fallback looks for, so only the code can classify it.
func TestC2ABucketDroppedDuringTheRunIsLeftOut(t *testing.T) {
	declaration := func(name string) ring.BucketInfo {
		return ring.BucketInfo{Database: "app", Name: name, State: "active", Fields: []ring.FieldInfo{
			{Name: dumpBucketIDField, Type: "string"},
			{Name: "Name", Type: "string"},
		}}
	}
	stub := &dumpStub{
		databasePages: dumpStubDatabasePages([]ring.DatabaseSummary{{Name: "app", RF: 1}}, 1),
		bucketPages: map[string][]ring.BucketPage{
			"app": dumpStubBucketPages([]ring.BucketSummary{
				{Name: "Gone", State: "active"},
				{Name: "Kept", State: "active"},
			}, 2),
		},
		descriptions: map[string]ring.DatabaseDescription{"app": {Name: "app", RF: 1, Storage: "disk"}},
		declarations: map[string]ring.BucketInfo{
			"app/Gone": declaration("Gone"),
			"app/Kept": declaration("Kept"),
		},
		documentPages: map[string][]ring.EntryPage{
			"app/Gone": {{Entries: []ring.Entry{{ID: "g1", Body: dumpTestBody(t, "g1", "gone")}}}},
			"app/Kept": {{Entries: []ring.Entry{{ID: "k1", Body: dumpTestBody(t, "k1", "kept")}}}},
		},
		failures: map[string]error{
			"DescribeBucket app/Gone": fmt.Errorf("describe_bucket: %w", &ring.Error{Code: ringwire.CodeBucketDropping,
				Message: "bucket 7 in database 2 is leaving: retry in a moment"}),
		},
	}
	outPath := filepath.Join(t.TempDir(), "gone.hoarddump")

	code, stdout, stderr := runStubDump(t, stub, "--db", "app", "--out", outPath)
	if code != ExitOK {
		t.Fatalf("dumping a database whose listed bucket is dropping: exit %d, want %d\nstdout: %s\nstderr: %s", code, ExitOK, stdout, stderr)
	}
	const warning = "Bucket app.Gone was dropped before the dump could read it, so it is not in this file."
	if got := strings.Count(stderr, warning); got != 1 {
		t.Errorf("the by-name warning appears %d times, want exactly once:\nstderr: %s", got, stderr)
	}
	verification, err := verifyDump(outPath)
	if err != nil {
		t.Fatalf("the dump %s does not pass the check restore --verify runs: %v", outPath, err)
	}
	if verification.Buckets != 1 || verification.Entities != 1 {
		t.Errorf("the verification reads %d buckets and %d entities, want 1 and 1 (the bucket that was kept)", verification.Buckets, verification.Entities)
	}
	if buckets := dumpBucketsOf(readDumpRecords(t, outPath), "app"); len(buckets) != 1 || buckets[0].Name != "Kept" {
		t.Errorf("the file's bucket records are %v, want only Kept: a bucket that vanished is not in the file", buckets)
	}
}

// TestC2AWrappedAdminRefusalIsReadAsOne is M7's guard at the two admin describe sites that no
// other C2 test reaches: --bucket names a bucket the server no longer holds, and resolveLinks
// reads a link target the session may not describe. ring/admin.go:Client.adminWithID wraps both
// refusals, so a classifier that type-asserts the error itself reads them as "the ring did not
// answer" and ends the run instead of naming the fix (or leaving the dead link out).
func TestC2AWrappedAdminRefusalIsReadAsOne(t *testing.T) {
	t.Run("a named bucket that is not there", func(t *testing.T) {
		stub := &dumpStub{
			databasePages: dumpStubDatabasePages([]ring.DatabaseSummary{{Name: "app", RF: 1}}, 500),
			descriptions:  map[string]ring.DatabaseDescription{"app": {Name: "app", RF: 1, Storage: "disk"}},
			failures: map[string]error{
				"DescribeBucket app/nope": fmt.Errorf("describe_bucket: %w", &ring.Error{Code: ringwire.CodeNotFound,
					Message: `bucket "nope" is not in database "app"`}),
			},
		}
		outPath := filepath.Join(t.TempDir(), "nope.hoarddump")

		code, stdout, stderr := runStubDump(t, stub, "--db", "app", "--bucket", "nope", "--out", outPath)
		if code != ExitRefused {
			t.Fatalf("dumping a missing bucket: exit %d, want %d\nstdout: %s\nstderr: %s", code, ExitRefused, stdout, stderr)
		}
		const want = `dump: Bucket "nope" not found in database "app". Run 'show buckets in app' to list what exists.`
		if !strings.Contains(stderr, want) {
			t.Errorf("the refusal does not say %q:\nstderr: %s", want, stderr)
		}
		requireNoDumpFile(t, outPath)
	})

	t.Run("a link target the session may not describe", func(t *testing.T) {
		stub := deadLinkStub(t)
		stub.describeHook = func(_, bucket string, _ int) (ring.BucketInfo, error, bool) {
			if bucket == "Gone" {
				return ring.BucketInfo{}, fmt.Errorf("describe_bucket: %w", &ring.Error{Code: ringwire.CodePermissionDenied,
					Message: "may not describe"}), true
			}
			return ring.BucketInfo{}, nil, false
		}
		outPath := filepath.Join(t.TempDir(), "hidden.hoarddump")

		code, stdout, stderr := runStubDump(t, stub, "--out", outPath)
		if code != ExitOK {
			t.Fatalf("dump with a link target the session may not describe: exit %d, want %d\nstdout: %s\nstderr: %s", code, ExitOK, stdout, stderr)
		}
		if got := strings.Join(leftOutPlaces(t, outPath, leftOutDeadLink), ","); got != "app.Room.Members,app.Room.Old" {
			t.Errorf("the dead-link names are %q, want Members and Old: a hidden target is dead, not a failed run", got)
		}
	})
}

// TestC2AMemberTheDumpCannotReachIsWordedForTheCLI: ringmembers.go:memberDialRefusal words the
// member a run could not reach or log in to. Through the driver the cause is a driver text ("ring:
// connecting to …") with Go-API advice, which must not reach a dump's stderr: the driver's
// prefixes are stripped, driverConnectText words a pin mismatch, and driverAdviceText names the
// flag (AGENTS.md: an error names the fix).
func TestC2AMemberTheDumpCannotReachIsWordedForTheCLI(t *testing.T) {
	dial := ringMemberDial{options: ring.Options{Insecure: true}, notice: io.Discard, verb: "dump"}

	t.Run("a dial that never landed", func(t *testing.T) {
		err := memberDialRefusal(dial, "node-b", "192.0.2.9:7433", errors.New(
			"ring: connecting to 192.0.2.9:7433: dial tcp 192.0.2.9:7433: connect: connection refused. "+
				"Check that hoarddb-server is running there and, with Fingerprint, that it matches the one the server printed"))
		failed := ringFailure(err)
		if failed.Exit != ExitConnect {
			t.Errorf("the member dial answers exit %d, want %d (a connection failure)", failed.Exit, ExitConnect)
		}
		for _, want := range []string{"cannot reach member node-b at 192.0.2.9:7433", "Check that node-b is running", "--member node-b=<host:port>", "with -fingerprint, that it matches"} {
			if !strings.Contains(failed.Message, want) {
				t.Errorf("the member text does not say %q:\n%s", want, failed.Message)
			}
		}
		requireNoDriverText(t, failed.Message)
	})

	t.Run("a login the member refused", func(t *testing.T) {
		err := memberDialRefusal(dial, "node-b", "192.0.2.9:7433", errors.New(
			`ring: 192.0.2.9:7433: the server refused the scram-argon2id login for "root" (CREDENTIALS): invalid username or password`))
		failed := ringFailure(err)
		if failed.Exit != ExitAuth {
			t.Errorf("a refused login answers exit %d, want %d\n%s", failed.Exit, ExitAuth, failed.Message)
		}
		if !strings.Contains(failed.Message, "refused the login") {
			t.Errorf("the member text does not say the member refused the login:\n%s", failed.Message)
		}
		requireNoDriverText(t, failed.Message)
	})

	t.Run("a pin the member does not match", func(t *testing.T) {
		// The driver's mismatch text is not the older client's: it says "presented X but Y is
		// pinned" (hoarddbwire/trust.MismatchError), which carries neither "is not pinned" nor
		// "does not match", so the pin branch must find the type.
		pinned := "SHA256:7d3c1a94b26be85f5b0b7c2ee2b0a11c53c1dcd3c0a30b8e7dd1a4b6a8f0c9d2"
		presented := "SHA256:9a0b1c2d3e4f5061728394a5b6c7d8e9f0a1b2c3d4e5f60718293a4b5c6d7e8f"
		mismatch := &trust.MismatchError{Address: "192.0.2.9:7433", Pinned: pinned, Pins: []string{pinned}, Presented: presented}
		pinnedDial := ringMemberDial{options: ring.Options{}, notice: io.Discard, verb: "dump"}
		err := memberDialRefusal(pinnedDial, "node-b", "192.0.2.9:7433",
			fmt.Errorf("ring: connecting to 192.0.2.9:7433: %w", mismatch))
		failed := ringFailure(err)
		if failed.Exit != ExitConnect {
			t.Errorf("a member whose certificate no pin matches answers exit %d, want %d", failed.Exit, ExitConnect)
		}
		for _, want := range []string{"presented a certificate that matches no -fingerprint given", "it presented " + presented} {
			if !strings.Contains(failed.Message, want) {
				t.Errorf("the pin text does not say %q:\n%s", want, failed.Message)
			}
		}
		requireNoDriverText(t, failed.Message)
	})
}

// requireNoDriverText fails when a message a dump prints still carries the driver's own prefix
// or Go-API advice, which a command line user cannot act on.
func requireNoDriverText(t *testing.T, message string) {
	t.Helper()
	for _, banned := range []string{"ring: ", "Options.", "WithRequestID"} {
		if strings.Contains(message, banned) {
			t.Errorf("the dump's text carries the driver's own %q:\n%s", banned, message)
		}
	}
}

// TestC2ThePageRetryWaitOutlastsTheDriversViewRefresh pins the retry schedule the design chose for
// NOT_OWNER and STALE_EPOCH against the driver's own refresh throttle: the driver never resends
// those refusals, it only asks its watcher to refresh, and the watcher takes a refresh at most
// once per ring/watch.go:deadRedialEvery (5 s at v0.2.1). A retry inside that window can be
// refused again off the same old view, so the dump waits longer than the throttle.
func TestC2ThePageRetryWaitOutlastsTheDriversViewRefresh(t *testing.T) {
	const driverViewRefreshThrottle = 5 * time.Second
	if ringDumpPageTries < 2 {
		t.Errorf("a refused page is attempted %d time(s), so NOT_OWNER and STALE_EPOCH are never retried", ringDumpPageTries)
	}
	if ringDumpPageRetryWait <= driverViewRefreshThrottle {
		t.Errorf("the dump waits %s between two attempts at a refused page, inside the driver's %s refresh throttle (ring/watch.go:deadRedialEvery at v0.2.1): every retry of a stale-view refusal can see the same old view",
			ringDumpPageRetryWait, driverViewRefreshThrottle)
	}
	if got, want := ringDumpPageWaitText(), "6 seconds"; got != want {
		t.Errorf("the refusal says the attempts are %q apart, want %q: the schedule is 5 tries, 6 s apart", got, want)
	}
}

// TestC2TheEndOfRunCheckComparesTheOwnershipInputs is M6's fix, as the owner corrected it on
// 2026-12-05: the end-of-run check compares the inputs a slot's owner is a function of, and
// never the state sequence. cluster/table.go:SlotTable.Owner reads the ranking of the member
// ids at their states (a down name keeps its rank and is skipped; active and leaving names are
// candidates) and the database's replication factor, and nothing else;
// cluster/fsm.go:ringProjection moves the epoch exactly when that ranking changes. The state
// sequence moves on every committed command, so bracketing it aborts a dump over a bucket
// created while it ran, and a member state the topology published without an epoch move would
// not be caught by the epoch alone. Each subtest feeds two committed views to the seam.
func TestC2TheEndOfRunCheckComparesTheOwnershipInputs(t *testing.T) {
	quiet := func() *ring.Topology {
		return &ring.Topology{
			Epoch:    4,
			StateSeq: 7,
			Members: []ring.Member{
				{ID: "node-a", State: "active"},
				{ID: "node-b", State: "active"},
				{ID: "node-c", State: "leaving"},
			},
			Databases: []ring.TopologyDatabase{{Name: "app", ID: 1, RF: 1}},
		}
	}
	opened := ringDumpOwnershipOf(quiet())

	t.Run("a quiet view", func(t *testing.T) {
		if err := ringDumpOwnershipMoved("dump", nil, opened, ringDumpOwnershipOf(quiet())); err != nil {
			t.Fatalf("the end-of-run check refused a cluster whose ownership inputs did not move: %v", err)
		}
	})

	// The review's M6 case: a state the topology says changed while the epoch did not. A server
	// that moved a slot's owner this way would leave the run able to read one slot twice or not
	// at all; the check must refuse it whatever the state sequence did.
	t.Run("a member state moved inside one epoch", func(t *testing.T) {
		moved := quiet()
		moved.Members[1].State = "down"
		err := ringDumpOwnershipMoved("dump", nil, opened, ringDumpOwnershipOf(moved))
		requireOwnershipRefusal(t, err, "node-b", "active", "down")
	})

	t.Run("a member state moved with the state sequence", func(t *testing.T) {
		moved := quiet()
		moved.StateSeq = 8
		moved.Members[1].State = "down"
		err := ringDumpOwnershipMoved("dump", nil, opened, ringDumpOwnershipOf(moved))
		requireOwnershipRefusal(t, err, "node-b", "active", "down")
	})

	t.Run("a member disappeared from the ranking inside one epoch", func(t *testing.T) {
		moved := quiet()
		moved.Members = moved.Members[:2]
		err := ringDumpOwnershipMoved("dump", nil, opened, ringDumpOwnershipOf(moved))
		requireOwnershipRefusal(t, err, "node-c")
	})

	// The owner's correction: every committed command moves the state sequence, including a
	// bucket create, a user change and a join, and none of them moves an owner. A run whose only
	// moved number is the state sequence must complete.
	t.Run("only the state sequence moved", func(t *testing.T) {
		moved := quiet()
		moved.StateSeq = 8
		if err := ringDumpOwnershipMoved("dump", nil, opened, ringDumpOwnershipOf(moved)); err != nil {
			t.Fatalf("the end-of-run check refused a run in which only the state sequence moved (bucket create, user change or join): %v", err)
		}
	})

	t.Run("the epoch moved", func(t *testing.T) {
		moved := quiet()
		moved.Epoch = 5
		err := ringDumpOwnershipMoved("dump", nil, opened, ringDumpOwnershipOf(moved))
		requireOwnershipRefusal(t, err, "4", "5")
	})

	t.Run("a database's copies moved", func(t *testing.T) {
		moved := quiet()
		moved.Databases[0].RF = 3
		err := ringDumpOwnershipMoved("dump", nil, opened, ringDumpOwnershipOf(moved))
		requireOwnershipRefusal(t, err, "app", "copies")
	})

	// The --db filter: a database outside the run's scope cannot place a
	// document the run reads, so its factor moving is not an ownership change for this run.
	// The same pair of views with no scope refuses and names it, so a build that drops the
	// filter from the seam fails here rather than refusing a plain `dump --db app` for an
	// unrelated database's alteration.
	t.Run("a database outside the scope moved", func(t *testing.T) {
		widened := func() *ring.Topology {
			view := quiet()
			view.Databases = append(view.Databases, ring.TopologyDatabase{Name: "other", ID: 2, RF: 1})
			return view
		}
		scopedOpened := ringDumpOwnershipOf(widened())
		moved := widened()
		moved.Databases[1].RF = 3
		if err := ringDumpOwnershipMoved("dump", []string{"app"}, scopedOpened, ringDumpOwnershipOf(moved)); err != nil {
			t.Fatalf("the end-of-run check refused a database outside --db whose copies moved (app was untouched): %v", err)
		}
		err := ringDumpOwnershipMoved("dump", nil, scopedOpened, ringDumpOwnershipOf(moved))
		requireOwnershipRefusal(t, err, "other", "copies")
	})

	// The one state change the ranking shows as no move: active to leaving keeps the member a
	// candidate at the same rank. It is compared anyway, on purpose: the member is draining and
	// about to stop being an owner, so the run refuses and the message says to run it again.
	t.Run("a member started leaving", func(t *testing.T) {
		moved := quiet()
		moved.Members[0].State = "leaving"
		err := ringDumpOwnershipMoved("dump", nil, opened, ringDumpOwnershipOf(moved))
		requireOwnershipRefusal(t, err, "node-a", "leaving")
	})
}

// requireOwnershipRefusal is the shared assertion of the end-of-run refusals: exit 8, the
// membership-changed sentence, the inputs that moved, and the command that fixes it.
func requireOwnershipRefusal(t *testing.T, err error, wants ...string) {
	t.Helper()
	if err == nil {
		t.Fatalf("the end-of-run check passed after an ownership input moved; a document whose owner moved could be read twice or not at all")
	}
	failed := ringFailure(err)
	if failed.Exit != ExitUnavailable {
		t.Errorf("the check answers exit %d, want %d (the ring is unavailable for the run)", failed.Exit, ExitUnavailable)
	}
	for _, want := range append([]string{"membership changed while the dump ran", "Run the dump again"}, wants...) {
		if !strings.Contains(failed.Message, want) {
			t.Errorf("the refusal does not say %q:\n%s", want, failed.Message)
		}
	}
}

// TestC2EveryClientOfTheDumpSharesOneLogin: the driver derives its argon2id key once per
// ring.Login, and one derivation is 64 MiB in three passes (ring/login.go:NewLogin). A dump opens
// one client per member, so a per-member User/Password copy would derive the key once per member
// where ringclient shared one Login, and the entry client must pin PoolSize to 1.
func TestC2EveryClientOfTheDumpSharesOneLogin(t *testing.T) {
	login := ring.NewLogin("root", "live-test-password")
	entry := ring.Options{Addr: "entry.example:7433", Login: login, Insecure: true, PoolSize: 4}

	member := ringDumpMemberOptions(entry, "member.example:7433")
	if member.Addr != "member.example:7433" {
		t.Errorf("the member's options dial %q, want %q", member.Addr, "member.example:7433")
	}
	if member.Login != login {
		t.Errorf("the member's options carry a different Login; one Login per run derives the argon2id key once, and a copy derives it once per member (64 MiB, 3 passes each)")
	}
	if member.PoolSize != 1 {
		t.Errorf("the member's PoolSize is %d, want 1: a dump keeps one connection per member address", member.PoolSize)
	}
	if !member.Insecure || member.Addr == entry.Addr {
		t.Errorf("the member's options lose the entry's trust or keep the entry's address: %+v", member)
	}
	if entry.PoolSize != 4 || entry.Addr != "entry.example:7433" {
		t.Errorf("the entry's options were changed by deriving a member's: %+v", entry)
	}
}
