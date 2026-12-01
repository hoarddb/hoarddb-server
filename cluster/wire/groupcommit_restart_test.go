package wire

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"
)

// TestAKillAfterSameDocumentWritesShareAFlushReplaysThemInOrder: [FAIL-FIRST on next before the
// same-document group commit, where a write behind a pending write of its document waited for it to
// apply, so the pushes took one flush round each and the scenario is never reached]. Pushes to one
// document from many clients are acknowledged while the flush is slow, so most are decided on the
// pending state and appended behind writes that were not applied yet. The pair's store and record are
// then put back to what they held before the pushes, as a kill leaves them when the log is ahead of
// the store, and the node restarts. The replay must give the queue every acknowledged push, in the
// order the node held them before the kill: a replay applies the logged operations on the committed
// store, never what a write was judged on. [BREAK: Writer.replay stages nothing for a store-verb record
// whose sequence is a multiple of 7]
func TestAKillAfterSameDocumentWritesShareAFlushReplaysThemInOrder(t *testing.T) {
	dir := t.TempDir()
	node := s0OpenClusterNode(t, dir, nil)
	dbID := bug0760Box(t, node, u30iDB)
	slot := bug0760Slot(t, u30iDB)
	if err := node.Close(); err != nil {
		t.Fatal(err)
	}
	before := savePair(t, dir, slot, dbID)

	node = s0OpenClusterNode(t, dir, nil)
	// Retry a restart's refusal until the pair serves, so the timed pushes below meet a serving pair.
	bug0760Push(t, node, u30iDB, "warm")
	var flushes atomic.Int64
	node.wal.SetFsyncHook(func() {
		flushes.Add(1)
		time.Sleep(5 * time.Millisecond)
	})
	const clients, pushesPerClient = 8, 6
	target := StoreTarget{Database: u30iDB, Bucket: "Box", ID: "b1", Field: "Queue"}
	var wait sync.WaitGroup
	for client := range clients {
		wait.Add(1)
		go func() {
			defer wait.Done()
			for n := range pushesPerClient {
				element := bson.D{{Key: "item", Value: fmt.Sprintf("c%d-%d", client, n)}}
				if err := node.Push(context.Background(), PushRequest{StoreTarget: target, Element: element}); err != nil {
					t.Errorf("push c%d-%d: %v", client, n, err)
					return
				}
			}
		}()
	}
	wait.Wait()
	node.wal.SetFsyncHook(nil)
	if t.Failed() {
		return
	}
	const pushes = clients * pushesPerClient
	if rounds := flushes.Load(); rounds < 1 || rounds > pushes/2 {
		t.Fatalf("SCENARIO NOT REACHED: %d pushes to one document took %d flush rounds, want 1 to %d: the pushes were not appended behind pending writes of their document", pushes, rounds, pushes/2)
	}
	acknowledged := bug0760Queue(t, node, u30iDB)
	if len(acknowledged) != pushes+1 {
		t.Fatalf("before the kill the queue holds %d elements, want %d: %v", len(acknowledged), pushes+1, acknowledged)
	}
	if err := node.Close(); err != nil {
		t.Fatal(err)
	}
	// The kill: the log holds every push, the pair's store and record hold none of them.
	rewindPair(t, dir, before)

	reopened := s0OpenClusterNode(t, dir, nil)
	replayed := bug0760Queue(t, reopened, u30iDB)
	if !slices.Equal(replayed, acknowledged) {
		t.Fatalf("after the restart the queue is\n%v\nwant the queue the node held before the kill\n%v\nan acknowledged push was lost, doubled or reordered", replayed, acknowledged)
	}
}
