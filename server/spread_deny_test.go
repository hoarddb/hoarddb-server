package server

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/transport"
)

// TestBatchItemNamingAPartIsRefusedWhole is test 9's BATCH half (B7, rev
// 2.1): a BATCH envelope is unscoped, so NewHandler never sees its items; the
// per-item gate refuses an item naming a part, and the whole batch with it,
// before any item runs, so nothing is placed outside its part.
func TestBatchItemNamingAPartIsRefusedWhole(t *testing.T) {
	n := newSpreadNode(t, map[string]interface{}{"stores": []interface{}{map[string]interface{}{"name": "Purchases", "engine": "fifoStore"}}})
	if reply := n.send(transport.OpPut, InsertRequest{Database: "app", Bucket: "User", Key: "ada", Data: map[string]interface{}{"N": 1}}); reply.Opcode == transport.OpError {
		t.Fatalf("insert: %s", refusalText(t, reply))
	}
	// The part exists, as the router would have made it, so an item that
	// named it and were let through would be stored there.
	template, err := n.s.loadSpreadTemplate("app", "User")
	if err != nil {
		t.Fatal(err)
	}
	part := partName("User", 3)
	if !n.s.bucketStoreOpen("app", part) {
		createPartByHand(t, n.s, "User", 3, template.incarnation)
	}
	if resp, err := n.s.Insert(InsertRequest{Database: "app", Bucket: part, Key: "stray", Data: map[string]interface{}{"N": 3}}); err != nil || !resp.Success {
		t.Fatalf("seeding the part: %+v, %v", resp, err)
	}
	ok := BatchItem{Opcode: int32(transport.OpUpdate), Payload: spreadMarshal(t, UpdateRequest{Database: "app", Bucket: "User", Key: "ada", Set: map[string]interface{}{"N": 9}})}
	misplaced := BatchItem{Opcode: int32(transport.OpUpdate), Payload: spreadMarshal(t, UpdateRequest{Database: "app", Bucket: part, Key: "stray", Set: map[string]interface{}{"Misplaced": true}})}
	element := BatchItem{Opcode: int32(transport.OpFieldPush), Payload: spreadMarshal(t, FieldRequest{Database: "app", Bucket: part, Key: "stray", Field: "Purchases", Data: map[string]interface{}{"sku": 1}})}
	reply := n.sendRaw(transport.OpBatch, spreadMarshal(t, BatchRequest{Items: []BatchItem{ok, misplaced, element}}))
	if reply.Opcode != transport.OpError {
		t.Fatalf("a BATCH with an item naming a part answered %s %q", reply.Opcode, reply.Payload)
	}
	if strings.Contains(string(reply.Payload), unitSeparator) || !strings.Contains(refusalText(t, reply), `"User"`) {
		t.Errorf("the refusal is not NOT FOUND of the displayed name: %q", reply.Payload)
	}
	if found := findAnswer(t, n.send(transport.OpGet, FindRequest{Database: "app", Bucket: "User", Key: "ada"})); !found.Found || strings.Contains(found.Data.String(), "9") {
		t.Errorf("an item of the refused batch was applied: ada reads %s", found.Data)
	}
	if inPart, err := n.s.Find(FindRequest{Database: "app", Bucket: part, Key: "stray"}); err != nil || strings.Contains(inPart.Data.String(), "Misplaced") {
		t.Errorf("an item naming a part changed the part's document: %+v, %v", inPart, err)
	}
}

// TestRouterGateNeverDeadlocks is test 15 (B4.4), on the real gate and the
// real fences: 32 goroutines run routed first writes (a mark under the
// template's fence, the part's create under its fence exclusively, the write
// under it shared), routed reads, drops (the gate exclusively, then each part's
// fence and the template's), and background exclusive fence holds (a
// snapshot, a take-over's open), and all finish by the deadline under -race.
// The mark carries withRouterGateHeld and never takes the gate again, as
// Cluster.routeSpreadWrite skips a template write that carries it; a mark
// that takes the gate again deadlocks behind a queued drop (the reviewer's
// rw/main.go).
func TestRouterGateNeverDeadlocks(t *testing.T) {
	s := &Server{}
	template := placementOf("app", "User")
	const parts = 8
	partKeys := make([]placementKey, parts)
	for p := range partKeys {
		partKeys[p] = placementOf("app", partName("User", p))
	}
	var bornMu sync.Mutex
	born := make([]bool, parts)

	mark := func(ctx context.Context) {
		if !routerGateHeld(ctx, template) {
			release := s.holdRouterGate(template, false)
			defer release()
		}
		fence := s.acquireFence(template, fenceShared)
		fence.release()
	}
	routedWrite := func(p int) {
		release := s.holdRouterGate(template, false)
		defer release()
		bornMu.Lock()
		first := !born[p]
		bornMu.Unlock()
		if first {
			ctx := routerInternalContext(context.Background(), template)
			mark(ctx)
			create := s.acquireFence(partKeys[p], fenceExclusive)
			create.release()
			mark(ctx)
			bornMu.Lock()
			born[p] = true
			bornMu.Unlock()
		}
		write := s.acquireFence(partKeys[p], fenceShared)
		write.release()
	}
	routedRead := func() {
		release := s.holdRouterGate(template, false)
		release()
	}
	drop := func() {
		release := s.holdRouterGate(template, true)
		defer release()
		for p := 0; p < parts; p++ {
			fence := s.acquireFence(partKeys[p], fenceExclusive)
			fence.release()
		}
		fence := s.acquireFence(template, fenceExclusive)
		fence.release()
		bornMu.Lock()
		clear(born)
		bornMu.Unlock()
	}
	background := func(i int) {
		key := template
		if i%2 == 1 {
			key = partKeys[i%parts]
		}
		fence := s.acquireFence(key, fenceExclusive)
		fence.release()
	}

	var wg sync.WaitGroup
	for worker := 0; worker < 32; worker++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for i := 0; i < 2000; i++ {
				switch k := (worker*7 + i*13) % 20; {
				case k == 0:
					drop()
				case k < 3:
					background(worker + i)
				case k < 6:
					routedRead()
				default:
					routedWrite((worker + i) % parts)
				}
			}
		}(worker)
	}
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(20 * time.Second):
		t.Fatal("routed writes, reads and drops did not finish: the gate and the fences deadlocked")
	}
	if left := s.routerGates.inFlight(); left != 0 {
		t.Fatalf("%d gate entries left", left)
	}
}
