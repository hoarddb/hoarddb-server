package wire

import (
	"context"
	"fmt"
	"testing"
	"time"
)

// reopenNode closes node and opens the data directory it ran in again, as a restart does.
func reopenNode(t *testing.T, node *Node) *Node {
	t.Helper()
	dir := node.cfg.Dir
	if err := node.Close(); err != nil {
		t.Fatalf("closing before the restart: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	reopened, err := OpenNode(ctx, vouchedTestConfig(t, NodeConfig{Dir: dir}))
	if err != nil {
		t.Fatalf("reopening %s: %v", dir, err)
	}
	t.Cleanup(func() {
		if err := reopened.Close(); err != nil {
			t.Errorf("closing the restarted node: %v", err)
		}
	})
	return reopened
}

// TestMemoryDatabaseDeclarationIsDurable: [GUARD route _buckets to the volatile store: after a restart
// the bucket is NOT_FOUND].
func TestMemoryDatabaseDeclarationIsDurable(t *testing.T) {
	node := openMemoryNode(t, 0)
	insertSessions(t, node, 3)
	reopened := reopenNode(t, node)
	if _, err := reopened.bucket(context.Background(), "cache", "Session"); err != nil {
		t.Fatalf("the declaration of a memory database's bucket did not survive a restart: %v", err)
	}
}

// TestMemoryDatabaseRestartsEmpty: the documents are gone, the restart line says so, and the pair starts
// over: the first insert after the restart is accepted. [GUARD keep the store across a restart, or fail
// to restart positions].
func TestMemoryDatabaseRestartsEmpty(t *testing.T) {
	node := openMemoryNode(t, 0)
	insertSessions(t, node, 5)
	reopened := reopenNode(t, node)
	ctx := context.Background()
	if got, err := reopened.Count(ctx, CountRequest{Database: "cache", Bucket: "Session"}); err != nil || got != 0 {
		t.Fatalf("Count after the restart = %d, %v, want 0: the data is volatile", got, err)
	}
	lines := reopened.MemoryRestarts(ctx)
	if len(lines) != 1 || lines[0].Line() != "database cache (storage: memory) restarted empty: 1 bucket, 0 documents" {
		t.Fatalf("restart lines = %+v, want the one line for cache", lines)
	}
	if _, err := reopened.Insert(ctx, "cache", "Session", sessionDoc("again", "ada")); err != nil {
		t.Fatalf("the first insert after a restart: %v", err)
	}
	if got, err := reopened.Count(ctx, CountRequest{Database: "cache", Bucket: "Session"}); err != nil || got != 1 {
		t.Fatalf("Count after the new insert = %d, %v, want 1", got, err)
	}
}

// TestMemoryDatabaseRestartLineNamesEveryMemoryDatabase: [GUARD skip a database, or print a disk database].
func TestMemoryDatabaseRestartLineNamesEveryMemoryDatabase(t *testing.T) {
	node := openMemoryNode(t, 0) // cache, one bucket
	ctx := context.Background()
	if _, err := node.CreateDatabaseWithStorage(ctx, "alpha", 1, "memory"); err != nil {
		t.Fatal(err)
	}
	if _, err := node.CreateDatabaseRF(ctx, "plain", 1); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"One", "Two"} {
		if _, err := node.CreateBucket(ctx, "alpha", name, Field{Name: "Note", Type: "string"}); err != nil {
			t.Fatal(err)
		}
	}
	var got []string
	for _, restart := range node.MemoryRestarts(ctx) {
		got = append(got, restart.Line())
	}
	want := []string{
		"database alpha (storage: memory) restarted empty: 2 buckets, 0 documents",
		"database cache (storage: memory) restarted empty: 1 bucket, 0 documents",
	}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("lines = %q, want %q", got, want)
	}
}

// TestMemoryRestartLineIsBoundedAtTenThousand: [GUARD count unbounded: a node with 10^6 buckets walks them
// all at boot].
func TestMemoryRestartLineIsBoundedAtTenThousand(t *testing.T) {
	if memoryRestartBucketCap != 10000 {
		t.Fatalf("memoryRestartBucketCap = %d, want 10000", memoryRestartBucketCap)
	}
	node := openMemoryNode(t, 0) // Session
	ctx := context.Background()
	for _, name := range []string{"B", "C", "D"} {
		if _, err := node.CreateBucket(ctx, "cache", name, Field{Name: "Note", Type: "string"}); err != nil {
			t.Fatal(err)
		}
	}
	count, capped, err := node.countDeclaredBuckets(ctx, "cache", 3)
	if err != nil || count != 3 || !capped {
		t.Fatalf("countDeclaredBuckets(max 3) over four buckets = %d, capped %v, %v, want 3, true", count, capped, err)
	}
	count, capped, err = node.countDeclaredBuckets(ctx, "cache", 10)
	if err != nil || count != 4 || capped {
		t.Fatalf("countDeclaredBuckets(max 10) over four buckets = %d, capped %v, %v, want 4, false", count, capped, err)
	}
	if line := (MemoryRestart{Database: "cache", Buckets: 10000, Capped: true}).Line(); line != "database cache (storage: memory) restarted empty: 10000+ buckets, 0 documents" {
		t.Fatalf("capped line = %q", line)
	}
	if line := (MemoryRestart{Database: "cache", Buckets: -1}).Line(); line != "database cache (storage: memory) restarted empty: buckets not counted, 0 documents" {
		t.Fatalf("uncounted line = %q", line)
	}
}

// TestMemoryRestartLineCountsWhatShowBucketsLists: [GUARD the two walkers drift].
func TestMemoryRestartLineCountsWhatShowBucketsLists(t *testing.T) {
	env := u66Start(t)
	c := env.login(t)
	ctx := context.Background()
	// Created on the node, not over the admin wire: the wire accepts the word only once the create lift lands.
	if _, err := env.node.CreateDatabaseWithStorage(ctx, "cache", 1, "memory"); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"A", "B", "C"} {
		if _, err := env.node.CreateBucket(ctx, "cache", name, Field{Name: "Note", Type: "string"}); err != nil {
			t.Fatal(err)
		}
	}
	listed := u75Reply(t, u75Send(t, c, RingAdminRequest{Cmd: AdminShowBuckets, Database: "cache"}))
	count, capped, err := env.node.countDeclaredBuckets(ctx, "cache", memoryRestartBucketCap)
	if err != nil || capped || count != len(listed.Buckets) || count != 3 {
		t.Fatalf("countDeclaredBuckets = %d, capped %v, %v; show buckets lists %d, want both 3", count, capped, err, len(listed.Buckets))
	}
}
