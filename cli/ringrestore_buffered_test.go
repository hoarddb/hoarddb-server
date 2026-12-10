package cli

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-go/ring"
	ringwire "github.com/hoarddb/hoarddb-wire"
)

// bufferedCreates records which create and which confirmation a restore sends, and fails the
// confirmation when syncErr is set.
type bufferedCreates struct {
	restoreCreateSource
	calls   []string
	syncErr error
	// failOnly, when set, limits syncErr to that database.
	failOnly string
}

func (b *bufferedCreates) confirmErr(name string) error {
	if b.failOnly != "" && b.failOnly != name {
		return nil
	}
	return b.syncErr
}

func (b *bufferedCreates) CreateDatabaseWithStorage(_ context.Context, name string, rf int32, _ string) (ring.DatabaseInfo, error) {
	b.calls = append(b.calls, fmt.Sprintf("create %s rf=%d", name, rf))
	return ring.DatabaseInfo{RF: rf}, nil
}

func (b *bufferedCreates) CreateDatabaseBuffered(_ context.Context, name string, rf int32, _ string) (ring.DatabaseInfo, error) {
	b.calls = append(b.calls, fmt.Sprintf("create buffered %s rf=%d", name, rf))
	return ring.DatabaseInfo{RF: rf, Durability: "buffered"}, nil
}

func (b *bufferedCreates) SyncDatabase(_ context.Context, name string) (ring.DatabaseSync, error) {
	b.calls = append(b.calls, "sync "+name)
	return ring.DatabaseSync{SyncedNodes: 3}, b.confirmErr(name)
}

func (b *bufferedCreates) AlterDatabaseDurable(_ context.Context, name string) (ring.DatabaseSync, error) {
	b.calls = append(b.calls, "alter durable "+name)
	return ring.DatabaseSync{SyncedNodes: 3}, b.confirmErr(name)
}

// TestRestoreBufferedCreatesBufferedAndEndsWithTheAlter is T10a for the create and the end: with
// --buffered the target is created buffered with one copy, and the run ends by making it durable,
// which is what confirms the writes it answered early. Without the flag a database created now is
// durable and nothing is confirmed.
// Against: a create that sends a durable database, an end that never confirms.
func TestRestoreBufferedCreatesBufferedAndEndsWithTheAlter(t *testing.T) {
	var stderr strings.Builder
	creates := &bufferedCreates{}
	run := &ringRestoreRun{ctx: context.Background(), stderr: &stderr, buffered: true, creates: creates}
	if err := run.createDatabase(&dumpDB{Name: "src", RF: 1, Storage: "disk"}, "dst"); err != nil {
		t.Fatal(err)
	}
	if err := run.confirmDurability(); err != nil {
		t.Fatal(err)
	}
	if got, want := strings.Join(creates.calls, "; "), "create buffered dst rf=1; alter durable dst"; got != want {
		t.Fatalf("sent %q, want %q", got, want)
	}
	if want := "durable: confirmed on 3 nodes; database dst is now durable\n"; stderr.String() != want {
		t.Fatalf("printed %q, want %q", stderr.String(), want)
	}

	plain := &bufferedCreates{}
	stderr.Reset()
	run = &ringRestoreRun{ctx: context.Background(), stderr: &stderr, creates: plain}
	if err := run.createDatabase(&dumpDB{Name: "src", RF: 1, Storage: "disk"}, "dst"); err != nil {
		t.Fatal(err)
	}
	if err := run.confirmDurability(); err != nil {
		t.Fatal(err)
	}
	if got, want := strings.Join(plain.calls, "; "), "create dst rf=1"; got != want || stderr.Len() != 0 {
		t.Fatalf("without the flag sent %q and printed %q, want %q and nothing", got, stderr.String(), want)
	}
}

// TestRestoreBufferedFailedConfirmationSaysNotConfirmed: a sync or an alter that the cluster
// answers UNAVAILABLE ends the run with the line that says the writes are not confirmed, followed
// by the server's own text, and the error is the one the exit code is read from.
// Against: a failed confirmation that prints nothing or reads as success.
func TestRestoreBufferedFailedConfirmationSaysNotConfirmed(t *testing.T) {
	var stderr strings.Builder
	refusal := &ring.Error{Code: ringwire.CodeUnavailable, Message: "sync_database dst: node-b did not confirm that its log is on disk. Run 'nodes' to see whether node-b is up"}
	creates := &bufferedCreates{syncErr: refusal}
	run := &ringRestoreRun{ctx: context.Background(), stderr: &stderr, buffered: true, creates: creates}
	if err := run.createDatabase(&dumpDB{Name: "src", RF: 1, Storage: "disk"}, "dst"); err != nil {
		t.Fatal(err)
	}
	err := run.confirmDurability()
	if !errors.Is(err, refusal) {
		t.Fatalf("confirmDurability = %v, want the cluster's refusal", err)
	}
	if want := "durable: NOT confirmed: "; !strings.HasPrefix(stderr.String(), want) || !strings.Contains(stderr.String(), "node-b did not confirm") {
		t.Fatalf("printed %q, want it to start with %q and carry the server's text", stderr.String(), want)
	}
}

// TestRestoreIntoABufferedTargetWithoutTheFlagSyncsAndStaysBuffered: a resumed run that finds the
// empty database buffered keeps it buffered and ends with the sync, so what it wrote is confirmed.
// Against: an end that alters a database the developer left buffered on purpose.
func TestRestoreIntoABufferedTargetWithoutTheFlagSyncsAndStaysBuffered(t *testing.T) {
	var stderr strings.Builder
	creates := &bufferedCreates{}
	run := &ringRestoreRun{ctx: context.Background(), stderr: &stderr, creates: creates}
	run.noteBufferedTarget("dst")
	if err := run.confirmDurability(); err != nil {
		t.Fatal(err)
	}
	if got, want := strings.Join(creates.calls, "; "), "sync dst"; got != want {
		t.Fatalf("sent %q, want %q", got, want)
	}
	if !strings.Contains(stderr.String(), "durable: confirmed on 3 nodes") || !strings.Contains(stderr.String(), "stays buffered") ||
		!strings.Contains(stderr.String(), "'alter database dst { durability: durable }'") {
		t.Fatalf("printed %q", stderr.String())
	}
}

// TestRestoreBufferedRefusesBeforeAnyWrite is the pass-2 half of T10a: a database of the dump with
// more than one copy (R12) and a target that exists and is durable (R13) are refused with the
// command that works, before anything is created.
// Against: a --buffered restore that makes a replicated database lose copies, or adopts a durable
// database as if it were buffered.
func TestRestoreBufferedRefusesBeforeAnyWrite(t *testing.T) {
	records := dumpVerifyTestRecords(t, "hashStore")
	records[1] = &dumpDB{T: dumpKindDB, Name: "app", RF: 2, Storage: "disk"}
	replicated := writeVerifyTestDump(t, records, dumpVerifyTestCounts)
	flags := &ringRestoreFlags{buffered: true, file: replicated}
	text := restoreRefusalText(t, checkRestoreTargets(context.Background(), flags, &stubRestoreTarget{}, replicated))
	want := `--buffered keeps one copy of each database in this release, and database "app" in the dump has replication_factor 2. ` +
		"Nothing was written. Restore it with 2 copies, durable from the first write: hoarddb restore " + replicated + " --db app"
	if text != want {
		t.Errorf("R12 = %q, want %q", text, want)
	}

	small := writeVerifyTestDump(t, dumpVerifyTestRecords(t, "hashStore"), dumpVerifyTestCounts)
	flags = &ringRestoreFlags{buffered: true, file: small}
	durable := &stubRestoreTarget{exists: true, rf: 1, storage: "disk"}
	text = restoreRefusalText(t, checkRestoreTargets(context.Background(), flags, durable, small))
	want = `--buffered: database "app" already exists and is durable, so this restore cannot make it buffered. Nothing was written. ` +
		"Restore under a new name: hoarddb restore " + small + " --db app --as app_restored --buffered"
	if text != want {
		t.Errorf("R13 = %q, want %q", text, want)
	}

	buffered := &stubRestoreTarget{exists: true, rf: 1, storage: "disk", durability: "buffered"}
	if err := checkRestoreTargets(context.Background(), flags, buffered, small); err != nil {
		t.Errorf("an existing empty buffered target is a repeat and must be accepted: %v", err)
	}
}

// TestRestoreBufferedOnALiveRing runs the verb: --buffered restores a dumped database under a new
// name, ends by making it durable and says so, and the database then describes as durable. A
// database a developer created buffered and empty is accepted as the repeat, and without the flag
// it ends with the sync and stays buffered.
// Against: a verb that does not know --buffered.
func TestRestoreBufferedOnALiveRing(t *testing.T) {
	addr, client := newRingDriverHost(t)
	dumpTestDatabase(t, client, "app")
	path := filepath.Join(t.TempDir(), "buffered.hoarddump")
	if code, stdout, stderr := dumpOnHost(t, addr, "--out", path); code != ExitOK {
		t.Fatalf("dump: exit %d\n%s\n%s", code, stdout, stderr)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	code, stdout, stderr := restoreOnHost(t, addr, path, "--db", "app", "--as", "app_b", "--buffered")
	if code != ExitOK {
		t.Fatalf("restore --buffered: exit %d\n%s\n%s", code, stdout, stderr)
	}
	if want := "durable: confirmed on 1 nodes; database app_b is now durable"; !strings.Contains(stderr, want) {
		t.Errorf("stderr lacks %q:\n%s", want, stderr)
	}
	if described, err := client.DescribeDatabase(ctx, "app_b", ring.PageRequest{Limit: 1}); err != nil || described.Durability != "" {
		t.Errorf("app_b describes as %+v (%v), want durable", described, err)
	}

	if _, err := client.CreateDatabaseBuffered(ctx, "app_c", 1, ""); err != nil {
		t.Fatal(err)
	}
	if code, stdout, stderr = restoreOnHost(t, addr, path, "--db", "app", "--as", "app_c"); code != ExitOK {
		t.Fatalf("restore into a buffered target: exit %d\n%s\n%s", code, stdout, stderr)
	}
	if !strings.Contains(stderr, "durable: confirmed on 1 nodes") || !strings.Contains(stderr, "stays buffered") {
		t.Errorf("a restore into a buffered target without the flag must sync and say it stays buffered:\n%s", stderr)
	}
	if described, err := client.DescribeDatabase(ctx, "app_c", ring.PageRequest{Limit: 1}); err != nil || described.Durability != "buffered" {
		t.Errorf("app_c describes as %+v (%v), want buffered", described, err)
	}

	if _, err := client.CreateDatabase(ctx, "app_d", 1); err != nil {
		t.Fatal(err)
	}
	code, _, stderr = restoreOnHost(t, addr, path, "--db", "app", "--as", "app_d", "--buffered")
	if code != ExitRefused || !strings.Contains(stderr, `database "app_d" already exists and is durable`) {
		t.Errorf("restore --buffered into a durable target: exit %d, want %d with R13:\n%s", code, ExitRefused, stderr)
	}
}

// TestRestoreBufferedAttemptsEveryDatabaseAndNamesEachUnconfirmed: the first database's alter
// fails, the second is still attempted, both failures print, every unconfirmed database is
// listed with the statement that finishes it, and the error the exit is read from is the first.
// Against: a confirmation that stops at the first failure and leaves the rest unnamed.
func TestRestoreBufferedAttemptsEveryDatabaseAndNamesEachUnconfirmed(t *testing.T) {
	var stderr strings.Builder
	refusal := &ring.Error{Code: ringwire.CodeUnavailable, Message: "node-b did not confirm"}
	creates := &bufferedCreates{syncErr: refusal, failOnly: "one"}
	run := &ringRestoreRun{ctx: context.Background(), stderr: &stderr, buffered: true, creates: creates, bufferedTargets: []string{"one", "two"}}
	err := run.confirmDurability()
	if !errors.Is(err, refusal) {
		t.Fatalf("confirmDurability = %v, want the first refusal", err)
	}
	if got, want := strings.Join(creates.calls, "; "), "alter durable one; alter durable two"; got != want {
		t.Fatalf("sent %q, want %q", got, want)
	}
	for _, want := range []string{"durable: NOT confirmed: ", "durable: confirmed on 3 nodes; database two is now durable",
		"'alter database one { durability: durable }'"} {
		if !strings.Contains(stderr.String(), want) {
			t.Errorf("stderr lacks %q:\n%s", want, stderr.String())
		}
	}
	if len(run.unconfirmed) != 1 || run.unconfirmed[0] != "one" {
		t.Errorf("unconfirmed = %v, want [one]", run.unconfirmed)
	}

	creates = &bufferedCreates{syncErr: refusal}
	stderr.Reset()
	run = &ringRestoreRun{ctx: context.Background(), stderr: &stderr, buffered: true, creates: creates, bufferedTargets: []string{"one", "two"}}
	_ = run.confirmDurability()
	for _, want := range []string{"'alter database one { durability: durable }'", "'alter database two { durability: durable }'"} {
		if !strings.Contains(stderr.String(), want) {
			t.Errorf("both failed: stderr lacks %q:\n%s", want, stderr.String())
		}
	}
}

// TestRestoreBufferedFinishExitsEightAndSaysWhy is F5 for restore: a failed confirmation ends a
// finished run with exit 8, the NOT confirmed line, and durable_error and unconfirmed in the JSON.
// Against: an exit 0 for a load whose writes are not confirmed.
func TestRestoreBufferedFinishExitsEightAndSaysWhy(t *testing.T) {
	var stderr, stdout strings.Builder
	refusal := &ring.Error{Code: ringwire.CodeUnavailable, Message: "node-b did not confirm"}
	run := &ringRestoreRun{ctx: context.Background(), stderr: &stderr, stdout: &stdout, buffered: true, started: time.Now(),
		flags: &ringRestoreFlags{file: "app.hoarddump", jsonOut: true}, creates: &bufferedCreates{syncErr: refusal}, bufferedTargets: []string{"one"}}
	if code := run.finish(&restoreApplier{}); code != ExitUnavailable {
		t.Fatalf("exit %d, want %d", code, ExitUnavailable)
	}
	if !strings.Contains(stderr.String(), "durable: NOT confirmed: ") {
		t.Errorf("stderr lacks the NOT confirmed line:\n%s", stderr.String())
	}
	var object map[string]any
	if err := json.Unmarshal([]byte(stdout.String()), &object); err != nil {
		t.Fatalf("the JSON does not parse: %v\n%s", err, stdout.String())
	}
	if text, _ := object["durable_error"].(string); !strings.Contains(text, "node-b did not confirm") {
		t.Errorf("durable_error = %v", object["durable_error"])
	}
	if names, _ := object["unconfirmed"].([]any); len(names) != 1 || names[0] != "one" {
		t.Errorf("unconfirmed = %v, want [one]", object["unconfirmed"])
	}
}

// TestFailedBufferedRestoreSaysWhichDatabasesAreStillBuffered is F1: a restore --buffered that
// stops after its first database was written leaves that database buffered, so the failure report
// names it, says it is written and not confirmed on disk, gives the alter statement and keeps
// --buffered in the retry command; the JSON carries the same names.
// Against: a report that says "written in full" for a database whose writes are not on disk.
func TestFailedBufferedRestoreSaysWhichDatabasesAreStillBuffered(t *testing.T) {
	sourceAddr, source := newRingDriverHost(t)
	dumpTestDatabase(t, source, "a")
	dumpTestDatabase(t, source, "b")
	path := filepath.Join(t.TempDir(), "two.hoarddump")
	if code, stdout, stderr := dumpOnHost(t, sourceAddr, "--out", path); code != ExitOK {
		t.Fatalf("dump: exit %d\n%s\n%s", code, stdout, stderr)
	}
	targetAddr, target := newRingDriverHost(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	// Another writer takes the second database between pass 2 and its create, so the run stops
	// after the first was written.
	restoreAfterPassTwo = func() {
		if _, err := target.CreateDatabase(ctx, "b", 1); err != nil {
			t.Error(err)
			return
		}
		if _, err := target.CreateBucket(ctx, "b", "Taken", []ring.FieldDecl{{Name: "Name", Type: "string"}}); err != nil {
			t.Error(err)
		}
	}
	defer func() { restoreAfterPassTwo = nil }()

	code, stdout, stderr := restoreOnHost(t, targetAddr, path, "--buffered", "--json")
	if code == ExitOK {
		t.Fatalf("the restore succeeded, want it to stop on database b:\n%s", stderr)
	}
	for _, want := range []string{`Database a is still buffered: writes answered to it are not confirmed on disk. Run 'alter database a { durability: durable }'`,
		"written, not yet confirmed on disk", " --buffered"} {
		if !strings.Contains(stderr, want) {
			t.Errorf("stderr lacks %q:\n%s", want, stderr)
		}
	}
	if strings.Contains(stderr, "written in full") {
		t.Errorf("stderr says written in full for a buffered database:\n%s", stderr)
	}
	var object map[string]any
	if err := json.Unmarshal([]byte(stdout), &object); err != nil {
		t.Fatalf("the JSON does not parse: %v\n%s", err, stdout)
	}
	if names, _ := object["unconfirmed"].([]any); len(names) != 1 || names[0] != "a" {
		t.Errorf("unconfirmed = %v, want [a]", object["unconfirmed"])
	}
}
