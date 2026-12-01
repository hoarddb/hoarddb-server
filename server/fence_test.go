package server

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/transport"
)

// Step 5 of the shared-storage build: the apply fence belongs to Server, is
// reference-counted, and takes its mode from the opcode. These are the fence
// halves of spec T-27(a).

func handlerSend(t *testing.T, handler transport.RequestHandler, op transport.Opcode, req any) *transport.Frame {
	t.Helper()
	frame, err := handler(context.Background(), transport.NewFrame(op, mustMarshalBSON(t, req)))
	if err != nil {
		t.Fatalf("%s: %v", op, err)
	}
	if frame.Opcode == transport.OpError {
		t.Fatalf("%s refused: %s", op, string(frame.Payload))
	}
	return frame
}

// TestStandaloneDropWaitsForInFlightWrites: on a standalone node — the
// zero-config default, which no fence covered before — a drop does not return
// while a write to the bucket is mid-apply.
func TestStandaloneDropWaitsForInFlightWrites(t *testing.T) {
	s := newTestServer(t)
	handler := NewHandler(s)
	handlerSend(t, handler, transport.OpCreateDB, CreateDatabaseRequest{Name: "app"})
	handlerSend(t, handler, transport.OpCreateBucket, CreateBucketRequest{Database: "app", Name: "users", Type: BucketTypeHash})

	entered := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	hook := func(frame *transport.Frame) {
		if frame.Opcode != transport.OpPut {
			return
		}
		once.Do(func() { close(entered) })
		<-release
	}
	dispatchApplyHook.Store(&hook)
	t.Cleanup(func() { dispatchApplyHook.Store(nil) })

	insertDone := make(chan struct{})
	go func() {
		defer close(insertDone)
		_, _ = handler(context.Background(), transport.NewFrame(transport.OpPut,
			mustMarshalBSON(t, InsertRequest{Database: "app", Bucket: "users", Key: "k", Data: map[string]interface{}{"n": 1}})))
	}()
	<-entered

	dropDone := make(chan struct{})
	go func() {
		defer close(dropDone)
		_, _ = handler(context.Background(), transport.NewFrame(transport.OpDeleteBucket,
			mustMarshalBSON(t, DeleteBucketRequest{Database: "app", Name: "users"})))
	}()

	select {
	case <-dropDone:
		close(release)
		<-insertDone
		t.Fatal("the drop returned while a write to the bucket was still applying: it did not wait for the bucket's fence")
	case <-time.After(300 * time.Millisecond):
	}
	close(release)
	<-insertDone
	select {
	case <-dropDone:
	case <-time.After(5 * time.Second):
		t.Fatal("the drop did not return after the in-flight write finished")
	}
}

// TestFenceMapIsBoundedByInFlight is N-12: the fence map holds an entry per
// name with an operation in flight, not one per name ever written.
func TestFenceMapIsBoundedByInFlight(t *testing.T) {
	const names = 10000
	s := newTestServer(t)
	handler := NewHandler(s)
	handlerSend(t, handler, transport.OpCreateDB, CreateDatabaseRequest{Name: "app"})
	for i := 0; i < names; i++ {
		name := fmt.Sprintf("q%05d", i)
		handlerSend(t, handler, transport.OpCreateBucket, CreateBucketRequest{Database: "app", Name: name, Type: BucketTypeFIFO})
		handlerSend(t, handler, transport.OpFIFOPush, PushRequest{Database: "app", Bucket: name, Data: map[string]interface{}{"n": i}})
		handlerSend(t, handler, transport.OpDeleteBucket, DeleteBucketRequest{Database: "app", Name: name})
	}
	s.fenceMapMu.Lock()
	remaining := len(s.fences)
	s.fenceMapMu.Unlock()
	if remaining != 0 {
		t.Fatalf("after %d names were created, written and dropped with nothing in flight, the fence map holds %d entries, want 0", names, remaining)
	}
}
