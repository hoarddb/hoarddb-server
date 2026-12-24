package cli

import (
	"bytes"
	"context"
	"errors"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-go/ring"
)

// These tests run the dump's snapshot against real nodes.

// hookedDumpSource runs a hook once, after the snapshot opened and before the first read through it, or
// before the first store read through it.
type hookedDumpSource struct {
	ringDumpSource
	beforeList, beforeStore *sync.Once
	onList, onStore         func()
}

func (s hookedDumpSource) Through(id [16]byte) ringDumpSource {
	s.ringDumpSource = s.ringDumpSource.Through(id)
	s.beforeList, s.beforeStore = &sync.Once{}, &sync.Once{}
	return s
}

func (s hookedDumpSource) ListDocuments(ctx context.Context, database, bucket string, page ring.PageRequest) (ring.EntryPage, error) {
	if s.beforeList != nil && s.onList != nil {
		s.beforeList.Do(s.onList)
	}
	return s.ringDumpSource.ListDocuments(ctx, database, bucket, page)
}

func (s hookedDumpSource) StoreList(ctx context.Context, database, bucket, id, field string, limit int, after []byte) (ring.ElementPage, error) {
	if s.beforeStore != nil && s.onStore != nil {
		s.beforeStore.Do(s.onStore)
	}
	return s.ringDumpSource.StoreList(ctx, database, bucket, id, field, limit, after)
}

// runHookedDump dumps through source and returns the exit and stderr.
func runHookedDump(t *testing.T, source ringDumpSource, args ...string) (code int, stderr string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	var out, errOut bytes.Buffer
	code = runRingDumpWithSource(ctx, args, ringDumpEnv{stdout: &out, stderr: &errOut}, source, "root")
	return code, errOut.String()
}

// snapshotHost is one node with app.Jobs holding document j1, whose queue has one message.
func snapshotHost(t *testing.T) (*ring.Client, *ring.Bucket, context.Context) {
	t.Helper()
	_, client := newRingDriverHost(t)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	t.Cleanup(cancel)
	if _, err := client.CreateDatabase(ctx, "app", 1); err != nil {
		t.Fatal(err)
	}
	createJobs(ctx, t, client)
	jobs := client.Bucket("app", "Jobs")
	if _, err := jobs.Upsert(ctx, "j1", ring.Doc{"Name": "before"}); err != nil {
		t.Fatal(err)
	}
	if _, err := jobs.Push(ctx, "j1", "Queue", bson.D{{Key: "n", Value: int32(1)}}); err != nil {
		t.Fatal(err)
	}
	return client, jobs, ctx
}

func createJobs(ctx context.Context, t *testing.T, client *ring.Client) {
	t.Helper()
	if _, err := client.CreateBucket(ctx, "app", "Jobs", []ring.FieldDecl{{Name: "Name", Type: "string"}, {Name: "Queue", Type: "fifoStore"}}); err != nil {
		t.Error(err)
	}
}

// TestDumpHoldsTheMomentOfItsSnapshot: writes after the snapshot, one between a document and its store,
// are not in the file, so the entity is whole.
func TestDumpHoldsTheMomentOfItsSnapshot(t *testing.T) {
	client, jobs, ctx := snapshotHost(t)
	write := func(name string) func() {
		return func() {
			if _, err := jobs.Upsert(ctx, "j1", ring.Doc{"Name": name}); err != nil {
				t.Error(err)
			}
			if _, err := jobs.Push(ctx, "j1", "Queue", bson.D{{Key: "n", Value: int32(2)}}); err != nil {
				t.Error(err)
			}
			if _, err := jobs.Upsert(ctx, "late-"+name, ring.Doc{"Name": name}); err != nil {
				t.Error(err)
			}
		}
	}
	outPath := filepath.Join(t.TempDir(), "moment.hoarddump")
	source := hookedDumpSource{ringDumpSource: ringClientSource{client: client}, onList: write("first"), onStore: write("second")}
	if code, stderr := runHookedDump(t, source, "--out", outPath, "--db", "app"); code != ExitOK {
		t.Fatalf("dump: exit %d\n%s", code, stderr)
	}
	var documents []string
	for _, record := range readDumpRecords(t, outPath) {
		if doc, isDoc := record.(*dumpDoc); isDoc {
			documents = append(documents, doc.ID+"="+doc.F.Lookup("Name").StringValue())
		}
	}
	if !slices.Equal(documents, []string{"j1=before"}) {
		t.Errorf("the file holds documents %q, want only j1 as it was", documents)
	}
	if got := len(queueElementsOf(t, outPath)); got != 1 {
		t.Errorf("the file holds %d messages, want the 1 of the snapshot", got)
	}
	if verification, err := verifyDump(outPath); err != nil || verification.Consistency != dumpSnapshotConsistencyWord {
		t.Errorf("the file verifies with %v, consistency %q", err, verification.Consistency)
	}
}

// TestDumpNamesABucketRecreatedWhileItRuns: at the CLI, a bucket dropped and made again under the dump
// is named in the file and never passes for an empty one.
func TestDumpNamesABucketRecreatedWhileItRuns(t *testing.T) {
	for _, moment := range []string{"before the list", "before the store"} {
		t.Run(moment, func(t *testing.T) {
			client, _, ctx := snapshotHost(t)
			recreate := func() {
				if err := client.DropBucket(ctx, "app", "Jobs", "Jobs"); err != nil {
					t.Error(err)
				}
				// The name is free once the drop has finished on every node.
				for {
					_, err := client.DescribeBucket(ctx, "app", "Jobs")
					if errors.Is(err, ring.ErrNotFound) {
						break
					}
					if ctx.Err() != nil {
						t.Error("the dropped bucket never left")
						return
					}
					time.Sleep(50 * time.Millisecond)
				}
				createJobs(ctx, t, client)
			}
			source := hookedDumpSource{ringDumpSource: ringClientSource{client: client}, onList: recreate}
			if moment == "before the store" {
				source.onList, source.onStore = nil, recreate
			}
			outPath := filepath.Join(t.TempDir(), "recreated.hoarddump")
			code, stderr := runHookedDump(t, source, "--out", outPath)
			if code != ExitOK {
				t.Fatalf("dump: exit %d\n%s", code, stderr)
			}
			inSnapshot, dropped := leftOutEntryNamed(t, outPath, leftOutNotInSnapshot), leftOutEntryNamed(t, outPath, leftOutDroppedBucket)
			if inSnapshot == nil && dropped == nil {
				t.Errorf("the file does not say app.Jobs is incomplete:\n%s", stderr)
			}
		})
	}
}

// TestDumpGoesOnPastADatabaseMadeWhileItRuns: a database created after the snapshot is not in it.
func TestDumpGoesOnPastADatabaseMadeWhileItRuns(t *testing.T) {
	client, _, ctx := snapshotHost(t)
	// A database after app makes the first page of one say that more follow.
	if _, err := client.CreateDatabase(ctx, "middle", 1); err != nil {
		t.Fatal(err)
	}
	source := hookedDumpSource{ringDumpSource: ringClientSource{client: client}}
	source.onList = func() {
		if _, err := client.CreateDatabase(ctx, "zzz", 1); err != nil {
			t.Error(err)
		}
		if _, err := client.CreateBucket(ctx, "zzz", "New", []ring.FieldDecl{{Name: "Name", Type: "string"}}); err != nil {
			t.Error(err)
		}
	}
	// One database a page, so the listing reaches the new ones after they were made.
	outPath := filepath.Join(t.TempDir(), "new.hoarddump")
	code, stderr := runHookedDump(t, onePageDatabases{source}, "--out", outPath)
	if code != ExitOK {
		t.Fatalf("dump: exit %d\n%s", code, stderr)
	}
	if entry := leftOutEntryNamed(t, outPath, leftOutNotInSnapshot); entry == nil || !slices.Contains(entry.Where, "zzz.New") {
		t.Errorf("the %s entry is %+v, want zzz.New\n%s", leftOutNotInSnapshot, entry, stderr)
	}
}

// onePageDatabases asks for one database a page.
type onePageDatabases struct{ ringDumpSource }

func (s onePageDatabases) ShowDatabases(ctx context.Context, page ring.PageRequest) (ring.DatabasePage, error) {
	page.Limit = 1
	return s.ringDumpSource.ShowDatabases(ctx, page)
}

func (s onePageDatabases) Through(id [16]byte) ringDumpSource {
	return onePageDatabases{s.ringDumpSource.Through(id)}
}

// TestDumpStopsWhenItsSnapshotIsClosedUnderIt: the server's own SNAPSHOT_ENDED reaches the operator with
// its reason, exit 2 and no file.
func TestDumpStopsWhenItsSnapshotIsClosedUnderIt(t *testing.T) {
	client, _, ctx := snapshotHost(t)
	closing := &closingDumpSource{ringDumpSource: ringClientSource{client: client}, ctx: ctx}
	outPath := filepath.Join(t.TempDir(), "closed.hoarddump")
	code, stderr := runHookedDump(t, closing, "--out", outPath)
	if code != ExitRefused {
		t.Errorf("exit %d, want %d", code, ExitRefused)
	}
	for _, want := range []string{"its snapshot ended", "is no longer held by node", "it was closed", "Run the dump again", "No dump file was written."} {
		if !strings.Contains(stderr, want) {
			t.Errorf("the refusal does not say %q:\n%s", want, stderr)
		}
	}
	requireNoDumpFile(t, outPath)
}

// closingDumpSource closes the session as soon as the dump begins to read through it.
type closingDumpSource struct {
	ringDumpSource
	ctx context.Context
}

func (s *closingDumpSource) Through(id [16]byte) ringDumpSource {
	_ = s.CloseSnapshot(s.ctx, id)
	return s.ringDumpSource.Through(id)
}

// TestDumpLeavesNoSnapshotOpen: a node holds four sessions at most by default, so dumps in a row pass only
// when each closes its own.
func TestDumpLeavesNoSnapshotOpen(t *testing.T) {
	client, _, _ := snapshotHost(t)
	for run := range 6 {
		if code, stderr := runHookedDump(t, ringClientSource{client: client}, "--out", filepath.Join(t.TempDir(), "again.hoarddump")); code != ExitOK {
			t.Fatalf("dump %d: exit %d\n%s", run, code, stderr)
		}
	}
}

// belowSnapshotSource is a real node that reports the last cluster version without dump snapshots. It
// runs onStore once, before the first store read, and fails the test if the dump opens a snapshot.
type belowSnapshotSource struct {
	ringDumpSource
	t       *testing.T
	once    *sync.Once
	onStore func()
}

func (s belowSnapshotSource) DescribeServers(ctx context.Context) ([]dumpServer, int32, error) {
	servers, _, err := s.ringDumpSource.DescribeServers(ctx)
	return servers, belowDumpSnapshotVersion, err
}

func (s belowSnapshotSource) OpenSnapshot(ctx context.Context, databases []string) (dumpSnapshot, error) {
	s.t.Error("the dump opened a snapshot on a cluster below the version that has them")
	return s.ringDumpSource.OpenSnapshot(ctx, databases)
}

func (s belowSnapshotSource) StoreList(ctx context.Context, database, bucket, id, field string, limit int, after []byte) (ring.ElementPage, error) {
	s.once.Do(s.onStore)
	return s.ringDumpSource.StoreList(ctx, database, bucket, id, field, limit, after)
}

// TestDumpBelowTheSnapshotVersionGoesOnPastADeletedDocument: below version 8 the driver's reads are of
// the current data, so a document deleted between its list page and its store stays in the file without
// its messages, and the bucket is not reported as left out.
func TestDumpBelowTheSnapshotVersionGoesOnPastADeletedDocument(t *testing.T) {
	client, jobs, ctx := snapshotHost(t)
	if _, err := jobs.Upsert(ctx, "j2", ring.Doc{"Name": "stays"}); err != nil {
		t.Fatal(err)
	}
	source := belowSnapshotSource{ringDumpSource: ringClientSource{client: client}, t: t, once: &sync.Once{}, onStore: func() {
		if _, err := jobs.Delete(ctx, "j1"); err != nil {
			t.Error(err)
		}
	}}
	outPath := filepath.Join(t.TempDir(), "deleted.hoarddump")
	// One worker: with more, the read of j1's store can start before the delete.
	code, stderr := runHookedDump(t, source, "--out", outPath, "--db", "app", "--parallel", "1")
	if code != ExitOK {
		t.Fatalf("dump: exit %d\n%s", code, stderr)
	}
	var documents []string
	for _, doc := range dumpDocsOf(readDumpRecords(t, outPath), "app", "Jobs") {
		documents = append(documents, doc.ID)
	}
	slices.Sort(documents)
	if !slices.Equal(documents, []string{"j1", "j2"}) {
		t.Errorf("the file holds documents %q, want j1 and j2", documents)
	}
	if got := len(queueElementsOf(t, outPath)); got != 0 {
		t.Errorf("the file holds %d messages, want none: j1 was gone before its queue was read", got)
	}
	if entry := leftOutEntryNamed(t, outPath, leftOutNotInSnapshot); entry != nil {
		t.Errorf("the file says a snapshot lacks %q, and there was none", entry.Where)
	}
	if verification, err := verifyDump(outPath); err != nil || verification.Consistency != dumpConsistencyWord {
		t.Errorf("the file verifies with %v, consistency %q, want %q", err, verification.Consistency, dumpConsistencyWord)
	}
}
