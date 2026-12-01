package server

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/transport"
)

// Tests for the router gate across a BATCH (spread MVP note, rev 2.1, section
// 2.3 and row 5 of section 5): the gate is taken once per BATCH at a router,
// shared, held until its last item ends, never re-entered, and never taken
// while a fence is held or while an answer from another node is awaited.

// spreadBatchNode is a zero-config node with app.User spread, a Feed store,
// and documents doc-0 to doc-<count-1>.
func spreadBatchNode(t *testing.T, documents int) *spreadNode {
	t.Helper()
	n := newSpreadNode(t, map[string]interface{}{"stores": []interface{}{map[string]interface{}{"name": "Feed", "engine": "fifoStore"}}})
	for i := 0; i < documents; i++ {
		reply := n.send(transport.OpPut, InsertRequest{Database: "app", Bucket: "User", Key: fmt.Sprintf("doc-%d", i), Data: map[string]interface{}{"N": int64(i)}})
		if reply.Opcode == transport.OpError {
			t.Fatalf("seeding doc-%d: %s", i, refusalText(t, reply))
		}
	}
	return n
}

// feedPush is a push to doc-<i>'s Feed in bucket.
func feedPush(t testing.TB, bucket string, i int) BatchItem {
	return docKeyItem(t, transport.OpFieldPush, bucket, fmt.Sprintf("doc-%d", i), "Feed", "", map[string]interface{}{"n": int64(i)})
}

// feedLenItem is a len of doc-<i>'s Feed in bucket.
func feedLenItem(t testing.TB, bucket string, i int) BatchItem {
	return docKeyItem(t, transport.OpFieldLen, bucket, fmt.Sprintf("doc-%d", i), "Feed", "", nil)
}

// countGateTakes counts the shared and exclusive takes of key's gate until
// the test ends.
func countGateTakes(t *testing.T, key placementKey) (shared, exclusive *atomic.Int64) {
	t.Helper()
	shared, exclusive = new(atomic.Int64), new(atomic.Int64)
	hook := func(taken placementKey, isExclusive bool) {
		switch {
		case taken != key:
		case isExclusive:
			exclusive.Add(1)
		default:
			shared.Add(1)
		}
	}
	routerGateTakenHook.Store(&hook)
	t.Cleanup(func() { routerGateTakenHook.Store(nil) })
	return shared, exclusive
}

// mixedBatch is writes, reads and an update of the collection's documents.
func mixedBatch(t testing.TB, bucket string, count int) []BatchItem {
	items := make([]BatchItem, 0, count)
	for i := 0; len(items) < count; i++ {
		switch i % 3 {
		case 0:
			items = append(items, feedPush(t, bucket, i))
		case 1:
			items = append(items, feedLenItem(t, bucket, i-1))
		default:
			items = append(items, incrementItem(t, bucket, fmt.Sprintf("doc-%d", i), "N"))
		}
	}
	return items
}

// TestSpreadBatchTakesTheRouterGateOnce: a BATCH of 12 items of one
// collection takes the collection's gate once, shared, where it took it
// once per item.
func TestSpreadBatchTakesTheRouterGateOnce(t *testing.T) {
	n := spreadBatchNode(t, 12)
	shared, exclusive := countGateTakes(t, placementOf("app", "User"))
	answers, refusal := decodeBatchReply(t, n.sendRaw(transport.OpBatch, spreadMarshal(t, BatchRequest{Items: mixedBatch(t, "User", 12)})))
	if refusal != nil {
		t.Fatalf("the batch was refused: %+v", refusal)
	}
	for i, answer := range answers {
		if !replySucceeded(transport.Opcode(answer.Opcode), answer.Payload) {
			t.Errorf("item %d answered %s %q", i+1, transport.Opcode(answer.Opcode), answer.Payload)
		}
	}
	if got := shared.Load(); got != 1 {
		t.Errorf("the batch took the gate %d times, want 1", got)
	}
	if exclusive.Load() != 0 {
		t.Errorf("the batch took the gate exclusively")
	}
	if held := n.s.routerGates.inFlight(); held != 0 {
		t.Errorf("%d gates are left held after the batch", held)
	}
}

// TestSpreadBatchHoldsTheGateUntilItsLastItem: while a BATCH is between two
// items, an exclusive taker (a drop) waits for it, and takes the gate when the
// batch has answered: the batch sees the collection wholly before or wholly
// after the drop, never half.
func TestSpreadBatchHoldsTheGateUntilItsLastItem(t *testing.T) {
	n := spreadBatchNode(t, 12)
	key := placementOf("app", "User")
	reached := make(chan struct{})
	proceed := make(chan struct{})
	var taken atomic.Int64
	hook := func(int) {
		if taken.Add(1) == 3 {
			close(reached)
			<-proceed
		}
	}
	batchSlotTakenHook.Store(&hook)
	t.Cleanup(func() { batchSlotTakenHook.Store(nil) })

	answered := make(chan struct{})
	go func() {
		defer close(answered)
		answers, refusal := decodeBatchReply(t, n.sendRaw(transport.OpBatch, spreadMarshal(t, BatchRequest{Items: mixedBatch(t, "User", 6)})))
		if refusal != nil || len(answers) != 6 {
			t.Errorf("the batch answered %d items, refusal %+v", len(answers), refusal)
		}
	}()
	select {
	case <-reached:
	case <-time.After(10 * time.Second):
		t.Fatal("the batch never reached its third item")
	}
	dropTakerHas := make(chan struct{})
	go func() {
		release := n.s.holdRouterGate(key, true)
		close(dropTakerHas)
		release()
	}()
	select {
	case <-dropTakerHas:
		t.Fatal("an exclusive taker got the gate between two items of a BATCH")
	case <-time.After(150 * time.Millisecond):
	}
	// A lone read arriving behind the waiting taker waits too (the gate
	// prefers writers) and goes on once the batch and the taker are done.
	loneDone := make(chan struct{})
	go func() {
		defer close(loneDone)
		if found := findAnswer(t, n.send(transport.OpGet, FindRequest{Database: "app", Bucket: "User", Key: "doc-1"})); !found.Found {
			t.Errorf("the lone read found nothing")
		}
	}()
	close(proceed)
	for name, done := range map[string]chan struct{}{"batch": answered, "drop taker": dropTakerHas, "lone read": loneDone} {
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Fatalf("the %s never finished", name)
		}
	}
}

// TestSpreadBatchRacingWritesReadsAndDropsNeverDeadlocks runs BATCHes, lone
// writes, a fan-out read and exclusive takers (a drop stand-in) together
// under the race detector: all finish, no gate and no query slot is left.
func TestSpreadBatchRacingWritesReadsAndDropsNeverDeadlocks(t *testing.T) {
	n := spreadBatchNode(t, 60)
	key := placementOf("app", "User")
	deadline := time.Now().Add(60 * time.Second)
	stop := make(chan struct{})
	var takers sync.WaitGroup
	for range 2 {
		takers.Add(1)
		go func() {
			defer takers.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				release := n.s.holdRouterGate(key, true)
				time.Sleep(200 * time.Microsecond)
				release()
			}
		}()
	}
	var workers sync.WaitGroup
	run := func(work func(round int)) {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for round := 0; round < 25; round++ {
				work(round)
			}
		}()
	}
	for range 4 {
		run(func(round int) {
			answers, refusal := decodeBatchReply(t, n.sendRaw(transport.OpBatch, spreadMarshal(t, BatchRequest{Items: mixedBatch(t, "User", 18)})))
			if refusal != nil || len(answers) != 18 {
				t.Errorf("a batch answered %d items, refusal %+v", len(answers), refusal)
			}
		})
	}
	for range 3 {
		run(func(round int) {
			n.send(transport.OpUpsert, InsertRequest{Database: "app", Bucket: "User", Key: fmt.Sprintf("doc-%d", round%60), Data: map[string]interface{}{"N": int64(round)}})
		})
	}
	run(func(round int) {
		if reply := n.send(transport.OpCount, CountRequest{Database: "app", Bucket: "User"}); reply.Opcode == transport.OpError {
			t.Errorf("count: %s", refusalText(t, reply))
		}
	})
	finished := make(chan struct{})
	go func() { workers.Wait(); close(finished) }()
	select {
	case <-finished:
	case <-time.After(time.Until(deadline)):
		t.Fatal("the batches, writes, reads and drop takers did not finish: a deadlock")
	}
	close(stop)
	takers.Wait()
	if held := n.s.routerGates.inFlight(); held != 0 {
		t.Errorf("%d gates are left held", held)
	}
	if slots := n.s.queryInFlight(); slots != 0 {
		t.Errorf("%d execute slots are left held", slots)
	}
	if slots := n.s.forwardInFlight(); slots != 0 {
		t.Errorf("%d forward slots are left held", slots)
	}
	_ = context.Background
}

// TestSpreadBatchesNamingTwoCollectionsInOppositeOrdersNeverDeadlock: BATCHes
// that name the same two collections in opposite orders take the two gates in
// one order (the key order), so with a queued drop on each gate none holds
// one while it waits for the other. Taken in the order of the items, the
// first BATCH holds A and waits for B behind B's queued drop, which waits for
// the second BATCH, which holds B and waits for A behind A's queued drop.
func TestSpreadBatchesNamingTwoCollectionsInOppositeOrdersNeverDeadlock(t *testing.T) {
	n := spreadBatchNode(t, 12)
	stores := map[string]interface{}{"stores": []interface{}{map[string]interface{}{"name": "Feed", "engine": "fifoStore"}}}
	for _, name := range []string{"Second"} {
		create := map[string]interface{}{"placement": "spread"}
		for key, value := range stores {
			create[key] = value
		}
		if reply := n.send(transport.OpCreateBucket, CreateBucketRequest{Database: "app", Name: name, Type: BucketTypeHash, Options: create}); reply.Opcode == transport.OpError {
			t.Fatalf("creating %s: %s", name, refusalText(t, reply))
		}
		for d := 0; d < 12; d++ {
			if reply := n.send(transport.OpPut, InsertRequest{Database: "app", Bucket: name, Key: fmt.Sprintf("doc-%d", d), Data: map[string]interface{}{"N": int64(d)}}); reply.Opcode == transport.OpError {
				t.Fatalf("seeding %s: %s", name, refusalText(t, reply))
			}
		}
	}
	buckets := [2]string{"User", "Second"}
	stop := make(chan struct{})
	var takers sync.WaitGroup
	for _, name := range buckets {
		takers.Add(1)
		go func() {
			defer takers.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				release := n.s.holdRouterGate(placementOf("app", name), true)
				time.Sleep(300 * time.Microsecond)
				release()
			}
		}()
	}
	var senders sync.WaitGroup
	for side := range buckets {
		order := [2]string{buckets[side], buckets[1-side]}
		for range 3 {
			senders.Add(1)
			go func() {
				defer senders.Done()
				for round := 0; round < 40; round++ {
					items := []BatchItem{feedPush(t, order[0], 0), feedPush(t, order[1], 1), feedLenItem(t, order[0], 0), feedLenItem(t, order[1], 1)}
					if _, refusal := decodeBatchReply(t, n.sendRaw(transport.OpBatch, spreadMarshal(t, BatchRequest{Items: items}))); refusal != nil {
						t.Errorf("a batch was refused: %+v", refusal)
						return
					}
				}
			}()
		}
	}
	finished := make(chan struct{})
	go func() { senders.Wait(); close(finished) }()
	select {
	case <-finished:
	case <-time.After(60 * time.Second):
		t.Fatal("BATCHes naming two collections in opposite orders did not finish: a deadlock")
	}
	close(stop)
	takers.Wait()
	if held := n.s.routerGates.inFlight(); held != 0 {
		t.Errorf("%d gates are left held", held)
	}
}
