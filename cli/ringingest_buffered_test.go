package cli

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"
	"github.com/hoarddb/hoarddb-go/ring"
	ringwire "github.com/hoarddb/hoarddb-wire"
)

// bufferedStubTarget is stubRingTarget with the buffered reads and the sync a run ends with.
type bufferedStubTarget struct {
	*stubRingTarget
	buffered       map[string]bool
	createdBuffer  []string
	syncs          []string
	syncErr        error
	syncedNodeList int32
}

func newBufferedStubTarget() *bufferedStubTarget {
	return &bufferedStubTarget{stubRingTarget: newStubRingTarget(), buffered: map[string]bool{}, syncedNodeList: 3}
}

func (b *bufferedStubTarget) DatabaseIsBuffered(_ context.Context, database string) (bool, error) {
	return b.buffered[database], nil
}

func (b *bufferedStubTarget) CreateBufferedDatabase(_ context.Context, database string) error {
	b.createdBuffer = append(b.createdBuffer, database)
	b.databases[database] = map[string][]ring.FieldDecl{}
	b.buffered[database] = true
	return nil
}

func (b *bufferedStubTarget) SyncDatabase(_ context.Context, database string) (int32, error) {
	b.syncs = append(b.syncs, database)
	return b.syncedNodeList, b.syncErr
}

// TestIngestBufferedCreatesLoadsAndSyncs is T10b's target half: --buffered creates a missing
// database buffered with one copy, accepts an existing buffered one whatever it holds (a second
// file), and refuses a durable one before anything is written, with the commands that work.
// Against: a create that makes a durable database, a durable target adopted as buffered.
func TestIngestBufferedCreatesLoadsAndSyncs(t *testing.T) {
	scan := scanOf(t, bson.D{{Key: "_id", Value: "a"}, {Key: "name", Value: "Ann"}})
	params := usersParams()
	params.Buffered = true

	target := newBufferedStubTarget()
	prepared, err := prepareTarget(context.Background(), target, params, scan)
	if err != nil {
		t.Fatal(err)
	}
	if len(target.createdBuffer) != 1 || len(target.createdDatabases) != 0 || !prepared.CreatedDatabase || !prepared.CreatedBuffered || !prepared.Buffered {
		t.Errorf("created buffered %v, durable %v, prepared %+v; want one buffered create", target.createdBuffer, target.createdDatabases, prepared)
	}

	again, err := prepareTarget(context.Background(), target, params, scanOf(t, bson.D{{Key: "_id", Value: "b"}, {Key: "name", Value: "Bo"}}))
	if err != nil || !again.Buffered || again.CreatedBuffered || again.CreatedDatabase {
		t.Errorf("a second run into the buffered database: %+v, %v; want it accepted and not created", again, err)
	}

	durable := newBufferedStubTarget()
	durable.withBucket("app", "other")
	_, err = prepareTarget(context.Background(), durable, params, scan)
	want := `--buffered: database "app" already exists and is durable, so this ingest cannot make it buffered. Nothing was written. ` +
		"Load it durable: hoarddb ingest users.bson --into app.users, or load into a new database: hoarddb ingest users.bson --into app_buffered.users --buffered"
	if text := refusalText(t, err); text != want {
		t.Errorf("R15 = %q, want %q", text, want)
	}
	if len(durable.createdBuckets) != 0 {
		t.Errorf("the run created %v before refusing", durable.createdBuckets)
	}
}

// TestIngestIntoABufferedDatabaseEndsWithTheSync is T10c: whatever the flag, a run whose target
// is buffered ends with the sync and says the database stays buffered; a durable target is not
// synced, and a failed sync is reported as not confirmed with the server's text.
// Against: a load that leaves answered writes unconfirmed.
func TestIngestIntoABufferedDatabaseEndsWithTheSync(t *testing.T) {
	var out strings.Builder
	run := &ringIngestRun{out: &out, database: "app", bucket: "users"}
	target := newBufferedStubTarget()
	var outcome ringIngestOutcome
	run.confirmBuffered(context.Background(), target, preparedTarget{Buffered: true}, &outcome)
	if len(target.syncs) != 1 || outcome.syncedNodes != 3 || outcome.syncFailed != "" {
		t.Fatalf("syncs %v, outcome %+v; want one sync that confirmed 3 nodes", target.syncs, outcome)
	}

	outcome = ringIngestOutcome{}
	run.confirmBuffered(context.Background(), target, preparedTarget{}, &outcome)
	if len(target.syncs) != 1 {
		t.Errorf("a durable target was synced: %v", target.syncs)
	}

	refusal := &ring.Error{Code: ringwire.CodeUnavailable, Message: "sync_database app: node-b did not confirm that its log is on disk. Run 'nodes' to see whether node-b is up"}
	target.syncErr = refusal
	outcome = ringIngestOutcome{}
	run.confirmBuffered(context.Background(), target, preparedTarget{Buffered: true}, &outcome)
	if !strings.Contains(outcome.syncFailed, "node-b did not confirm") {
		t.Errorf("syncFailed = %q, want the server's text", outcome.syncFailed)
	}
}

// TestIngestBufferedOnALiveRing runs the verb: a missing database is created buffered, the run
// ends with the sync and says the database stays buffered, the report carries durability,
// synced_nodes and created_buffered, a second file loads into it, and a durable database is
// refused with exit 2 before anything is written.
// Against: a verb that does not know --buffered.
func TestIngestBufferedOnALiveRing(t *testing.T) {
	addr, client := newRingDriverHost(t)
	first := writeBSONFile(t, "first.bson", bson.D{{Key: "_id", Value: "a"}, {Key: "name", Value: "Ann"}})
	code, stdout, stderr := ingestOnHost(t, addr, first, "--into", "app.users", "--buffered", "--json")
	if code != ExitOK {
		t.Fatalf("ingest --buffered: exit %d\n%s", code, stderr)
	}
	for _, want := range []string{"durable: confirmed on 1 node (database app stays buffered: when the last file is loaded run 'alter database app { durability: durable }')"} {
		if !strings.Contains(stderr, want) {
			t.Errorf("stderr lacks %q:\n%s", want, stderr)
		}
	}
	var report map[string]any
	if err := json.Unmarshal([]byte(stdout), &report); err != nil {
		t.Fatalf("the report is not JSON: %v\n%s", err, stdout)
	}
	if report["durability"] != "buffered" || report["synced_nodes"] != float64(1) || report["created_buffered"] != true {
		t.Errorf("report durability %v, synced_nodes %v, created_buffered %v; want buffered, 1, true", report["durability"], report["synced_nodes"], report["created_buffered"])
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	if described, err := client.DescribeDatabase(ctx, "app", ring.PageRequest{Limit: 1}); err != nil || described.Durability != "buffered" {
		t.Fatalf("app describes as %+v (%v), want buffered", described, err)
	}

	second := writeBSONFile(t, "second.bson", bson.D{{Key: "_id", Value: "b"}, {Key: "name", Value: "Bo"}})
	code, stdout, stderr = ingestOnHost(t, addr, second, "--into", "app.users", "--buffered", "--json")
	if code != ExitOK || !strings.Contains(stdout, `"created_buffered":false`) {
		t.Fatalf("a second file into the buffered database: exit %d\n%s\n%s", code, stdout, stderr)
	}

	if _, err := client.CreateDatabase(ctx, "plain", 1); err != nil {
		t.Fatal(err)
	}
	code, _, stderr = ingestOnHost(t, addr, second, "--into", "plain.users", "--buffered")
	if code != ExitRefused || !strings.Contains(stderr, `database "plain" already exists and is durable`) {
		t.Errorf("--buffered into a durable database: exit %d, want %d with R15:\n%s", code, ExitRefused, stderr)
	}
	if _, err := client.DescribeBucket(ctx, "plain", "users"); err == nil {
		t.Error("the refused run created a bucket")
	}

	// Without the flag a buffered target still ends with the sync.
	third := writeBSONFile(t, "third.bson", bson.D{{Key: "_id", Value: "c"}, {Key: "name", Value: "Cy"}})
	code, _, stderr = ingestOnHost(t, addr, third, "--into", "app.users")
	if code != ExitOK || !strings.Contains(stderr, "durable: confirmed on 1 node") {
		t.Errorf("no flag, buffered target: exit %d, want the sync line:\n%s", code, stderr)
	}
	// A durable database prints no durability line and the report leaves the members out.
	code, stdout, stderr = ingestOnHost(t, addr, second, "--into", "plain.users", "--json")
	if code != ExitOK || strings.Contains(stderr, "durable:") || strings.Contains(stdout, `"durability"`) {
		t.Errorf("a durable target: exit %d, stdout %s, stderr %s; want no durability members and no line", code, stdout, stderr)
	}
}

// TestIngestBufferedRacedCreateIsRefusedWhenTheWinnerIsDurable: a create that finds the database
// already there, made durable by another writer between the existence check and the create, must
// not proceed as if it had created a buffered one.
// Against: a CONFLICT swallowed like the durable create's.
func TestIngestBufferedRacedCreateIsRefusedWhenTheWinnerIsDurable(t *testing.T) {
	_, client := newRingDriverHost(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	if _, err := client.CreateDatabase(ctx, "app", 1); err != nil {
		t.Fatal(err)
	}
	err := (ringClientTarget{client}).CreateBufferedDatabase(ctx, "app")
	if !errors.Is(err, errTargetDatabaseDurable) {
		t.Fatalf("CreateBufferedDatabase on a durable database = %v, want errTargetDatabaseDurable", err)
	}
	if _, err := client.CreateDatabaseBuffered(ctx, "fast", 1, ""); err != nil {
		t.Fatal(err)
	}
	if err := (ringClientTarget{client}).CreateBufferedDatabase(ctx, "fast"); err != nil {
		t.Errorf("CreateBufferedDatabase on a buffered database = %v, want nil", err)
	}
}

// finishBufferedIngest runs the summary of a buffered ingest with the outcome given and returns
// the exit code, stderr and the --json object.
func finishBufferedIngest(t *testing.T, outcome ringIngestOutcome) (code int, stderr string, report map[string]any) {
	t.Helper()
	var out, stdout strings.Builder
	run := &ringIngestRun{env: ringIngestEnv{stdout: &stdout, stderr: &out}, out: &out, database: "app", bucket: "users", started: time.Now(),
		flags: &ringIngestFlags{jsonOut: true}, input: &ringIngestInput{name: "f.bson", format: formatBSON}}
	code = run.finish(scanResult{Documents: 1}, preparedTarget{Buffered: true}, outcome)
	if err := json.Unmarshal([]byte(stdout.String()), &report); err != nil {
		t.Fatalf("the report is not JSON: %v\n%s", err, stdout.String())
	}
	return code, out.String(), report
}

// TestIngestFailedSyncExitsEightWhateverElseHappened is F3 and F5 for ingest: a sync that fails
// exits 8 with the NOT confirmed line, whether the run finished, skipped documents or stopped on a
// refusal; the report says ok:false with durable_error and leaves synced_nodes out, while a sync
// that confirmed zero nodes writes synced_nodes:0.
// Against: an exit 0, 3 or 2 for a load whose writes are not confirmed, and a report with no cause.
func TestIngestFailedSyncExitsEightWhateverElseHappened(t *testing.T) {
	for name, outcome := range map[string]ringIngestOutcome{
		"finished": {read: 1, syncFailed: "node-b did not confirm"},
		"skipped":  {read: 2, skipped: 1, syncFailed: "node-b did not confirm"},
		"stopped":  {read: 2, stopped: "document 2 refused", stopExit: ExitRefused, syncFailed: "node-b did not confirm"},
	} {
		t.Run(name, func(t *testing.T) {
			code, stderr, report := finishBufferedIngest(t, outcome)
			if code != ExitUnavailable {
				t.Errorf("exit %d, want %d", code, ExitUnavailable)
			}
			if !strings.Contains(stderr, "durable: NOT confirmed: node-b did not confirm") {
				t.Errorf("stderr lacks the NOT confirmed line:\n%s", stderr)
			}
			if report["ok"] != false || report["durable_error"] != "node-b did not confirm" {
				t.Errorf("report ok %v, durable_error %v", report["ok"], report["durable_error"])
			}
			if _, present := report["synced_nodes"]; present {
				t.Errorf("synced_nodes is present for an unconfirmed run: %v", report["synced_nodes"])
			}
		})
	}
	code, _, report := finishBufferedIngest(t, ringIngestOutcome{read: 1})
	if value, present := report["synced_nodes"]; code != ExitOK || !present || value != float64(0) {
		t.Errorf("a sync that confirmed zero nodes: exit %d, synced_nodes %v present %v; want 0 and present", code, value, present)
	}
}

// TestInterruptedBufferedIngestSaysItIsNotConfirmed is F6: an interrupted run is not synced, and
// its report says so with the two ways out.
// Against: an interrupted load into a buffered database that says nothing about its state.
func TestInterruptedBufferedIngestSaysItIsNotConfirmed(t *testing.T) {
	code, stderr, _ := finishBufferedIngest(t, ringIngestOutcome{read: 1, interrupted: true})
	want := "durable: NOT confirmed: the run was interrupted before its closing sync; run the same command again, or run 'alter database app { durability: durable }'"
	if code != ExitInterrupted || !strings.Contains(stderr, want) {
		t.Errorf("exit %d, stderr:\n%s\nwant exit %d and %q", code, stderr, ExitInterrupted, want)
	}
}

// TestSyncedNodesTextAgreesWithTheCount (BUG-1185): one node is "1 node", every other count
// takes the plural, in the ingest and the restore summaries alike.
func TestSyncedNodesTextAgreesWithTheCount(t *testing.T) {
	for count, want := range map[int32]string{0: "0 nodes", 1: "1 node", 2: "2 nodes", 3: "3 nodes"} {
		if got := syncedNodesText(count); got != want {
			t.Errorf("syncedNodesText(%d) = %q, want %q", count, got, want)
		}
	}
}
