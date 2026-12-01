package server

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/transport"
)

// BUG-0729: a pull of a bucket on a replica made the replica refuse the
// owner's stream's CREATE_BUCKET of it (errSnapshotPending), or an entry its
// snapshot covered (awaiting copy), which failed the whole frame: the stream
// left the in-sync set, and every write the owner took meanwhile was
// acknowledged by its own copy alone on an RF=2 bucket.

// departureCounter counts the in-sync departures of every stream in the
// process, through leftInSyncHook, and keeps their reasons.
type departureCounter struct {
	count   atomic.Int64
	mu      sync.Mutex
	reasons []string
}

func countDepartures(t *testing.T) *departureCounter {
	t.Helper()
	counter := &departureCounter{}
	hook := func(from, to, reason string) {
		counter.count.Add(1)
		counter.mu.Lock()
		counter.reasons = append(counter.reasons, fmt.Sprintf("%s -> %s: %s", from, to, reason))
		counter.mu.Unlock()
	}
	leftInSyncHook.Store(&hook)
	t.Cleanup(func() { leftInSyncHook.Store(nil) })
	return counter
}

func (d *departureCounter) requireNone(t *testing.T, when string) {
	t.Helper()
	if n := d.count.Load(); n != 0 {
		d.mu.Lock()
		defer d.mu.Unlock()
		t.Fatalf("%s: a stream left the in-sync set %d times, so writes in that window were acknowledged by fewer copies than "+
			"the bucket's factor: %v", when, n, d.reasons)
	}
}

// writeLoad is the burst of bucket creation the bug was seen under: writers
// create buckets and write to each through one node, and every write's
// copies_confirmed is kept.
type writeLoad struct {
	t       *testing.T
	client  *transport.DriverClient
	mu      sync.Mutex
	written map[string][]string
	short   []string
	failed  []string
}

func (w *writeLoad) send(op transport.Opcode, request any) ([]byte, bool) {
	payload, err := bson.Marshal(request)
	if err != nil {
		w.t.Errorf("encoding %s: %v", op, err)
		return nil, false
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	frame, err := w.client.SendRequest(ctx, op, payload)
	if err != nil || frame.Opcode == transport.OpError {
		w.mu.Lock()
		defer w.mu.Unlock()
		if err != nil {
			w.failed = append(w.failed, fmt.Sprintf("%s: %v", op, err))
		} else {
			w.failed = append(w.failed, fmt.Sprintf("%s: %s", op, bson.Raw(frame.Payload)))
		}
		return nil, false
	}
	return frame.Payload, true
}

// write sends one write and records it, and records it as short when it was
// confirmed by fewer than want copies.
func (w *writeLoad) write(bucket, id string, op transport.Opcode, request any, want int32) {
	payload, ok := w.send(op, request)
	if !ok {
		return
	}
	confirmed, _, _, _ := copiesConfirmedOf(payload)
	w.mu.Lock()
	defer w.mu.Unlock()
	w.written[bucket] = append(w.written[bucket], id)
	if confirmed < want {
		w.short = append(w.short, fmt.Sprintf("%s/%s confirmed by %d", bucket, id, confirmed))
	}
}
