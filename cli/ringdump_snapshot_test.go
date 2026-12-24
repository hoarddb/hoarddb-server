package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	ringwire "github.com/hoarddb/hoarddb-wire"

	"github.com/hoarddb/hoarddb-go/ring"
	"github.com/hoarddb/hoarddb-server/cluster"
)

// The dump reads through a snapshot of every node:
// it settles queues, opens the session, reads every document and store through it, keeps it alive and
// closes it, and it never goes on without it.

// snapshotStub is settleStub's bucket on a source that serves a snapshot.
func snapshotStub(t *testing.T) *dumpStub {
	t.Helper()
	stub := settleStub(t, []int64{1})
	stub.snapshot = &dumpStubSnapshot{idle: time.Minute}
	return stub
}

// endedRefusal is a node's refusal of a read whose snapshot reached its maximum age.
func endedRefusal() *ring.Error {
	return &ring.Error{Code: ringwire.Code(cluster.CodeSnapshotEnded), Message: "dump snapshot 9f2c51e0 is no longer held by node n2: it reached its maximum age of 1800 s (query.dump_snapshot_max_age_seconds). Nothing was read. Run the dump again; if the dump needs longer, raise query.dump_snapshot_max_age_seconds on every node."}
}

func TestDumpReadsThroughOneSnapshot(t *testing.T) {
	for _, parallel := range []string{"1", "4"} {
		stub := snapshotStub(t)
		outPath := filepath.Join(t.TempDir(), "pinned.hoarddump")
		code, stdout, stderr := runStubDump(t, stub, "--out", outPath, "--db", "app", "--db", "app", "--parallel", parallel, "--json")
		if code != ExitOK {
			t.Fatalf("dump: exit %d\nstdout: %s\nstderr: %s", code, stdout, stderr)
		}
		seen := stub.snapshot.log()
		if want := []string{"open app", "list app/Jobs", "store list app/Jobs/j1/Queue", "close"}; !slices.Equal(seen, want) {
			t.Errorf("--parallel %s: the dump's session calls are %q, want %q (each --db once)", parallel, seen, want)
		}
		if unpinned := stub.snapshot.unpinned.Load(); unpinned != 0 {
			t.Errorf("--parallel %s: the dump made %d document or store reads outside its snapshot", parallel, unpinned)
		}
		header, isHeader := readDumpRecords(t, outPath)[0].(*dumpHeader)
		if !isHeader || header.Consistency != dumpSnapshotConsistencyWord {
			t.Errorf("the header is %+v, want consistency %q", header, dumpSnapshotConsistencyWord)
		}
		if !strings.Contains(stderr, dumpSnapshotStartStatement) || strings.Contains(stderr, "not a point-in-time copy") {
			t.Errorf("the run does not print the snapshot's statement alone:\n%s", stderr)
		}
		var object ringDumpJSON
		if err := json.Unmarshal([]byte(stdout), &object); err != nil {
			t.Fatal(err)
		}
		if object.Consistency.Word != dumpSnapshotConsistencyWord || object.Consistency.Statement != dumpSnapshotStartStatement {
			t.Errorf("--json says consistency %+v", object.Consistency)
		}
	}
}

// TestDumpWithoutDatabasesOpensEveryDatabase: a dump of the ring names no database, so the server
// scopes the session to all the user can read.
func TestDumpWithoutDatabasesOpensEveryDatabase(t *testing.T) {
	stub := snapshotStub(t)
	if code, _, stderr := runStubDump(t, stub, "--out", filepath.Join(t.TempDir(), "all.hoarddump")); code != ExitOK {
		t.Fatalf("dump: exit %d\n%s", code, stderr)
	}
	if seen := stub.snapshot.log(); seen[0] != "open every database" {
		t.Errorf("the session opened with %q, want every database", seen[0])
	}
}

// TestDumpSettlesBeforeItsSnapshot: messages given back after the snapshot would not be in it.
func TestDumpSettlesBeforeItsSnapshot(t *testing.T) {
	stub := snapshotStub(t)
	stub.storeCounts["app/Jobs/j1/Queue"] = []int64{0, 2, 2}
	if code, _, stderr := runStubDump(t, stub, "--out", filepath.Join(t.TempDir(), "settled.hoarddump"), "--settle-queues"); code != ExitOK {
		t.Fatalf("dump --settle-queues: exit %d\n%s", code, stderr)
	}
	if got := stub.callCounts().acksFor("app/Jobs/j1/Queue"); got != 2 {
		t.Errorf("the settle sent %d acks, want 2", got)
	}
	if late := stub.snapshot.acksAfterOpen.Load(); late != 0 {
		t.Errorf("%d acks came after the snapshot was opened, want every one before it", late)
	}
}

func TestDumpFailsWhenItsSnapshotEnds(t *testing.T) {
	for _, key := range []string{"ListDocuments app/Jobs", "StoreList app/Jobs/j1/Queue"} {
		stub := snapshotStub(t)
		stub.snapshot.failures = map[string]error{key: endedRefusal()}
		outPath := filepath.Join(t.TempDir(), "ended.hoarddump")
		code, stdout, stderr := runStubDump(t, stub, "--out", outPath)
		if code != ExitRefused {
			t.Errorf("%s: exit %d, want %d\nstdout: %s\nstderr: %s", key, code, ExitRefused, stdout, stderr)
		}
		for _, want := range []string{"its snapshot ended", "query.dump_snapshot_max_age_seconds", "Run the dump again", "No dump file was written."} {
			if !strings.Contains(stderr, want) {
				t.Errorf("%s: the refusal does not say %q:\n%s", key, want, stderr)
			}
		}
		if strings.Contains(stderr, "Nothing was read") {
			t.Errorf("%s: the refusal says nothing was read, and the dump read a part:\n%s", key, stderr)
		}
		if unpinned := stub.snapshot.unpinned.Load(); unpinned != 0 {
			t.Errorf("%s: the dump went on with %d reads outside its snapshot", key, unpinned)
		}
		requireNoDumpFile(t, outPath)
	}
}

// TestDumpKeepsItsSnapshotAlive: a read that takes longer than the idle time does not lose the
// snapshots of the nodes it is not reading, and no keepalive follows the close.
func TestDumpKeepsItsSnapshotAlive(t *testing.T) {
	stub := snapshotStub(t)
	stub.snapshot.idle = 30 * time.Millisecond
	kept := make(chan struct{}, 100)
	stub.snapshot.onKeep = func() error { kept <- struct{}{}; return nil }
	stub.beforeStoreList = func(string, string, string, string) {
		for range 3 {
			select {
			case <-kept:
			case <-time.After(10 * time.Second):
				t.Error("no keepalive came while a read was running")
				return
			}
		}
	}
	if code, _, stderr := runStubDump(t, stub, "--out", filepath.Join(t.TempDir(), "kept.hoarddump")); code != ExitOK {
		t.Fatalf("dump: exit %d\n%s", code, stderr)
	}
	if seen := stub.snapshot.log(); seen[len(seen)-1] != "close" {
		t.Errorf("the last session call is %q, want close", seen[len(seen)-1])
	}
}

// TestDumpStopsWhenAKeepaliveFindsTheSnapshotEnded: the dump stops at its next page, not when it
// reaches the node whose snapshot is gone.
func TestDumpStopsWhenAKeepaliveFindsTheSnapshotEnded(t *testing.T) {
	stub := snapshotStub(t)
	stub.snapshot.idle = 30 * time.Millisecond
	// The store ends by itself after far more pages than one idle time, so a dump that ignores the
	// keepalive's answer fails here instead of reading until the test times out.
	var pages atomic.Int64
	stub.elementPageSource = func(string, []byte) (ring.ElementPage, error) {
		if pages.Add(1) > 1000 {
			return ring.ElementPage{}, nil
		}
		time.Sleep(5 * time.Millisecond)
		return ring.ElementPage{More: true, Cursor: []byte{1}}, nil
	}
	stub.snapshot.onKeep = func() error { return endedRefusal() }
	outPath := filepath.Join(t.TempDir(), "kept.hoarddump")
	code, _, stderr := runStubDump(t, stub, "--out", outPath)
	if code != ExitRefused || !strings.Contains(stderr, "query.dump_snapshot_max_age_seconds") {
		t.Errorf("exit %d, want %d with the server's reason:\n%s", code, ExitRefused, stderr)
	}
	requireNoDumpFile(t, outPath)
}

// TestDumpClosesItsSnapshotOnEveryExit: a failed run and an interrupted one both close the session,
// so the next dump does not find the node's table full.
func TestDumpClosesItsSnapshotOnEveryExit(t *testing.T) {
	failed := snapshotStub(t)
	failed.snapshot.failures = map[string]error{"StoreList app/Jobs/j1/Queue": &ring.Error{Code: ringwire.CodePermissionDenied, Message: "no read role"}}
	if code, _, stderr := runStubDump(t, failed, "--out", filepath.Join(t.TempDir(), "failed.hoarddump")); code == ExitOK {
		t.Errorf("a failed read exits 0:\n%s", stderr)
	}
	interrupted := snapshotStub(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	interrupted.beforeStoreList = func(string, string, string, string) { cancel() }
	var out, errOut bytes.Buffer
	args := []string{"--out", filepath.Join(t.TempDir(), "interrupted.hoarddump")}
	if code := runRingDumpWithSource(ctx, args, ringDumpEnv{stdout: &out, stderr: &errOut}, interrupted, "root"); code != ExitInterrupted {
		t.Errorf("an interrupted run exits %d, want %d:\n%s", code, ExitInterrupted, errOut.String())
	}
	for name, stub := range map[string]*dumpStub{"failed": failed, "interrupted": interrupted} {
		if seen := stub.snapshot.log(); seen[len(seen)-1] != "close" {
			t.Errorf("the %s run's session calls are %q, want a close at the end", name, seen)
		}
	}
}

// TestDumpNamesABucketItsSnapshotLacks: a bucket made after the snapshot, or dropped and made again,
// has no documents in it. The dump goes on, says so and records it, and never leaves it out silently.
func TestDumpNamesABucketItsSnapshotLacks(t *testing.T) {
	notFound := &ring.Error{Code: ringwire.CodeNotFound, Message: `bucket "Jobs" of database "app" is not in dump snapshot 9f2c51e0`}
	outOfScope := &ring.Error{Code: ringwire.CodeInvalidArgument, Message: `dump snapshot 9f2c51e0 was opened for databases other, not "app", so it holds no checked moment of it.`}
	for name, failure := range map[string]struct {
		key string
		err error
	}{
		"list":            {"ListDocuments app/Jobs", notFound},
		"database":        {"ListDocuments app/Jobs", outOfScope},
		"store":           {"StoreList app/Jobs/j1/Queue", notFound},
		"document by key": {"GetDocument app/Jobs/j1", notFound},
	} {
		stub := snapshotStub(t)
		stub.snapshot.failures = map[string]error{failure.key: failure.err}
		if name == "document by key" {
			stub.unprojectedTooLarge = map[string]error{"app/Jobs": &ring.Error{Code: ringwire.CodeResultTooLarge, Message: "too large"}}
		}
		outPath := filepath.Join(t.TempDir(), "lacks.hoarddump")
		code, _, stderr := runStubDump(t, stub, "--out", outPath)
		if code != ExitOK {
			t.Errorf("%s: exit %d, want 0\n%s", name, code, stderr)
			continue
		}
		if entry := leftOutEntryNamed(t, outPath, leftOutNotInSnapshot); entry == nil || !slices.Equal(entry.Where, []string{"app.Jobs"}) {
			t.Errorf("%s: the %s entry is %+v, want app.Jobs", name, leftOutNotInSnapshot, entry)
		}
		if !strings.Contains(stderr, "Bucket app.Jobs is not in the dump's snapshot") {
			t.Errorf("%s: the run does not warn by name:\n%s", name, stderr)
		}
	}
}

// versionGateRefusal is what a node below cluster version 8 answers dump_open.
func versionGateRefusal() error {
	return &ring.Error{Code: ringwire.CodeInvalidArgument, Message: cluster.RequireFeature(cluster.FeatureDumpSnapshot.Level-1, cluster.FeatureDumpSnapshot).Error()}
}

// TestDumpBelowTheSnapshotVersionReadsWithoutOne: a cluster that is not finalized yet cannot open a
// snapshot, and the dump taken before the finalize is a way back from it, so the dump runs without one
// and says so.
func TestDumpBelowTheSnapshotVersionReadsWithoutOne(t *testing.T) {
	stub := snapshotStub(t)
	stub.clusterVersion = belowDumpSnapshotVersion
	stub.snapshot.openErr = versionGateRefusal()
	outPath := filepath.Join(t.TempDir(), "unfinalized.hoarddump")
	code, stdout, stderr := runStubDump(t, stub, "--out", outPath, "--json")
	if code != ExitOK {
		t.Fatalf("dump at cluster version 7: exit %d, want 0\nstdout: %s\nstderr: %s", code, stdout, stderr)
	}
	for _, want := range []string{"This cluster runs cluster version 7", "without a snapshot", "'status upgrade'", "'finalize to 8'", dumpStartStatement} {
		if !strings.Contains(stderr, want) {
			t.Errorf("the run does not say %q:\n%s", want, stderr)
		}
	}
	if strings.Contains(stderr, dumpSnapshotStartStatement) {
		t.Errorf("the run claims a snapshot it did not read through:\n%s", stderr)
	}
	header, isHeader := readDumpRecords(t, outPath)[0].(*dumpHeader)
	if !isHeader || header.Consistency != dumpConsistencyWord {
		t.Errorf("the header is %+v, want consistency %q", header, dumpConsistencyWord)
	}
	var object ringDumpJSON
	if err := json.Unmarshal([]byte(stdout), &object); err != nil {
		t.Fatal(err)
	}
	if object.Consistency.Word != dumpConsistencyWord || object.Consistency.Statement != dumpStartStatement {
		t.Errorf("--json says consistency %+v", object.Consistency)
	}
	if verification, err := verifyDump(outPath); err != nil || verification.Entities != 1 {
		t.Errorf("the file verifies with %v and holds %d entities, want 1", err, verification.Entities)
	}
	if seen := stub.snapshot.log(); len(seen) != 0 {
		t.Errorf("the dump made the session calls %q on a cluster that has none", seen)
	}
}

// TestDumpAtTheSnapshotVersionIsNeverWithoutOne: from version 8 every refusal of the open ends the run,
// the version gate of a member that has not applied the finalize yet included.
func TestDumpAtTheSnapshotVersionIsNeverWithoutOne(t *testing.T) {
	stub := snapshotStub(t)
	stub.clusterVersion = int32(cluster.FeatureDumpSnapshot.Level)
	stub.snapshot.openErr = versionGateRefusal()
	outPath := filepath.Join(t.TempDir(), "finalized.hoarddump")
	if code, _, stderr := runStubDump(t, stub, "--out", outPath); code != ExitRefused {
		t.Errorf("exit %d, want %d:\n%s", code, ExitRefused, stderr)
	}
	if calls := stub.callCounts(); calls.ListDocuments != 0 {
		t.Errorf("the dump listed documents %d times without a snapshot", calls.ListDocuments)
	}
	requireNoDumpFile(t, outPath)
}

// TestDumpRefusedWhenTheSnapshotCannotOpen: the server's refusal names the fix, and there is no dump
// without a snapshot.
func TestDumpRefusedWhenTheSnapshotCannotOpen(t *testing.T) {
	stub := snapshotStub(t)
	stub.snapshot.openErr = &ring.Error{Code: ringwire.CodeInvalidArgument, Message: "node n2 already holds 4 dump snapshots (query.dump_snapshots_max), so no snapshot was opened on any node. Wait for a running dump to finish."}
	outPath := filepath.Join(t.TempDir(), "full.hoarddump")
	code, _, stderr := runStubDump(t, stub, "--out", outPath)
	if code != ExitRefused || !strings.Contains(stderr, "Wait for a running dump to finish") {
		t.Errorf("exit %d, want %d with the server's fix:\n%s", code, ExitRefused, stderr)
	}
	if calls := stub.callCounts(); calls.ListDocuments != 0 {
		t.Errorf("the dump listed documents %d times without a snapshot", calls.ListDocuments)
	}
	requireNoDumpFile(t, outPath)
}

// dumpStubSnapshot is the snapshot a dumpStub serves: what the session calls answer, and what was asked.
type dumpStubSnapshot struct {
	idle    time.Duration
	openErr error
	// onKeep answers a keepalive; nil answers without an error.
	onKeep func() error
	// failures answer a read through the snapshot, by the key dumpStub.failures uses.
	failures map[string]error
	calls    dumpStubLog
	opened   atomic.Bool
	// unpinned counts the document and store reads made outside the open snapshot, and
	// acksAfterOpen the settle's writes after it was opened.
	unpinned, acksAfterOpen atomic.Int64
}

func (s *dumpStubSnapshot) log() []string { return s.calls.copy() }
