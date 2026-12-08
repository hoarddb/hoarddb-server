package wire

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
)

// endsAfter is a context that reports itself ended from its (calls+1)th Err on, so a test stops
// a reconcile pass at a chosen point of its sweep without a timer.
type endsAfter struct {
	context.Context
	calls atomic.Int32
}

func (c *endsAfter) Err() error {
	if c.calls.Add(-1) < 0 {
		return context.Canceled
	}
	return nil
}

// TestAReconcilePassStopsInsideADatabaseWhenItsNodeCloses: Node.Close cancels the seed driver and
// waits for it before it shuts Raft down, so for as long as a pass keeps running a closing leader
// stays leader: it grants no lease and its followers cannot elect another, and every request to
// them is refused (BUG-0998). The pass looked at its context between databases only, so with one
// database, the usual layout, it finished all 8,192 slots first.
func TestAReconcilePassStopsInsideADatabaseWhenItsNodeCloses(t *testing.T) {
	st := threeNodes(t)
	if len(st.Databases) != 1 {
		t.Fatalf("the state has %d databases, want 1: the test is about a stop inside one database's sweep", len(st.Databases))
	}
	kv := openKV(t, t.TempDir())
	t.Cleanup(func() { _ = kv.Close() })
	g := newRig(t, kv, st, testSelf, true)
	closing := &endsAfter{Context: t.Context()}
	closing.calls.Store(2)
	err := g.rec.OnBoot(closing)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("a pass over one database whose context ended after two slots returned %v, want the context's error: the pass ran the whole sweep", err)
	}
	if len(g.sink.actions) != 0 {
		t.Fatalf("the stopped pass handed %d actions to the sink, want none: the next pass recomputes them", len(g.sink.actions))
	}
}
