package wire

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
)

var errAwaitFakeStopping = errors.New("n2 is stopping")

var awaitFakeChange = stateChange{Bucket: "B", Database: "D", Statement: "alter bucket B in D { … }"}

// awaitFake is a node whose read index and applied state_seq the test scripts.
type awaitFake struct {
	asks    atomic.Int64
	applied atomic.Int64
	// answers is the read index of each ask in turn; the last one repeats.
	answers []int64
	// onAsk runs after each ask has been counted.
	onAsk func(ask int64)
	err   error
	// errAfter, when set, is returned by every ask after the first, as a round that ran into its context does.
	errAfter func(ctx context.Context) error
}

func (f *awaitFake) node() stateWait {
	return stateWait{
		readIndex: func(ctx context.Context) (int64, error) {
			ask := f.asks.Add(1)
			if f.onAsk != nil {
				f.onAsk(ask)
			}
			if ask > 1 && f.errAfter != nil {
				return 0, f.errAfter(ctx)
			}
			if f.err != nil {
				return 0, f.err
			}
			return f.answers[min(int(ask), len(f.answers))-1], nil
		},
		applied:  f.applied.Load,
		stopped:  make(chan struct{}),
		stopping: func() error { return errAwaitFakeStopping },
		behind: func(applied, index int64) error {
			return stateBehindRefusal("n2", applied, index, awaitFakeChange)
		},
	}
}

// T8: awaitApplied returns nil only when a round's answer is already applied.
func TestAwaitAppliedReturnsOnlyWhenARoundsAnswerIsApplied(t *testing.T) {
	t.Run("settled node asks once", func(t *testing.T) {
		f := &awaitFake{answers: []int64{19}}
		f.applied.Store(19)
		if err := awaitApplied(context.Background(), time.Second, f.node()); err != nil || f.asks.Load() != 1 {
			t.Fatalf("err %v after %d asks, want nil after 1", err, f.asks.Load())
		}
	})
	t.Run("a wait that waited returns at the first answer, with no second round", func(t *testing.T) {
		f := &awaitFake{answers: []int64{19, 21}}
		f.applied.Store(18)
		f.onAsk = func(ask int64) {
			if ask == 1 {
				time.AfterFunc(10*time.Millisecond, func() { f.applied.Store(19) })
			}
		}
		if err := awaitApplied(context.Background(), time.Second, f.node()); err != nil {
			t.Fatal(err)
		}
		if f.asks.Load() != 1 {
			t.Fatalf("%d rounds, want 1: the target is the first answer, and a later commit does not move it", f.asks.Load())
		}
	})
	t.Run("a node that stays behind is refused with the text", func(t *testing.T) {
		f := &awaitFake{answers: []int64{19}}
		f.applied.Store(18)
		err := awaitApplied(context.Background(), 30*time.Millisecond, f.node())
		var refusal *cluster.Error
		if !errors.As(err, &refusal) || refusal.Code != cluster.CodeUnavailable {
			t.Fatalf("err = %v, want UNAVAILABLE", err)
		}
		for _, want := range []string{"n2 has not applied the cluster's committed schema yet", "state_seq 18", "the cluster is at 19",
			`bucket "B" in database "D"`, `This attempt wrote nothing`, "Run your 'alter bucket B in D { … }' statement again", "is safe to repeat",
			"run 'nodes' to see whether n2 is still starting"} {
			if !strings.Contains(refusal.Message, want) {
				t.Errorf("the refusal does not say %q: %s", want, refusal.Message)
			}
		}
		if word, _ := outcomeOf(err); word != WriteNotApplied {
			t.Fatalf("outcome %q, want %q", word, WriteNotApplied)
		}
	})
	t.Run("no quorum passes through as it is", func(t *testing.T) {
		quorum := &cluster.Error{Code: cluster.CodeNoQuorum, Message: "no majority"}
		f := &awaitFake{err: quorum}
		if err := awaitApplied(context.Background(), time.Second, f.node()); !errors.Is(err, quorum) {
			t.Fatalf("err = %v, want the read index's own refusal", err)
		}
	})
	t.Run("a node that stops while it waits answers as a stopping node", func(t *testing.T) {
		f := &awaitFake{answers: []int64{19}}
		f.applied.Store(18)
		stopped := make(chan struct{})
		node := f.node()
		node.stopped = stopped
		time.AfterFunc(10*time.Millisecond, func() { close(stopped) })
		if err := awaitApplied(context.Background(), time.Second, node); !errors.Is(err, errAwaitFakeStopping) {
			t.Fatalf("err = %v, want the stopping refusal", err)
		}
	})
	t.Run("a caller that gave up is not told the node is behind", func(t *testing.T) {
		f := &awaitFake{answers: []int64{19}}
		f.applied.Store(18)
		ctx, cancel := context.WithCancel(context.Background())
		time.AfterFunc(10*time.Millisecond, cancel)
		if err := awaitApplied(ctx, time.Second, f.node()); !errors.Is(err, context.Canceled) {
			t.Fatalf("err = %v, want the caller's cancellation", err)
		}
	})
}

// T8: only the marker step of a drop waits; the four steps that compare the stored id and state do not.
func TestOnlyTheDropMarkerStepWaitsForTheClusterState(t *testing.T) {
	var waits atomic.Int64
	drop := NewDropBucket(DropBucketConfig{
		DatabaseName: func(db uint64) (string, bool) { return "D", db == 1 },
		AwaitState:   func(context.Context, stateChange) error { waits.Add(1); return nil },
	})
	for kind, waited := range map[RewriteKind]int64{
		RewriteDropMarker: 1, RewriteDropReverseUpsert: 0, RewriteDropSwept: 0, RewriteDropDeclarationDelete: 0, RewriteDropReverseDelete: 0,
	} {
		waits.Store(0)
		if _, err := drop.rewriteFor(context.Background(), 1, RewriteSpec{Kind: kind, BucketID: 7, Name: "B"}, nil); err != nil {
			t.Fatalf("kind %d: %v", kind, err)
		}
		if waits.Load() != waited {
			t.Errorf("kind %d waited %d times, want %d", kind, waits.Load(), waited)
		}
	}
}

// A factory that is refused returns the refusal and builds no closure.
func TestAGuardedFactoryReturnsTheWaitsRefusal(t *testing.T) {
	refusal := stateBehindRefusal("n2", 18, 19, stateChange{Bucket: "B", Database: "D", Statement: "drop bucket B in D"})
	drop := NewDropBucket(DropBucketConfig{
		DatabaseName: func(uint64) (string, bool) { return "D", true },
		AwaitState:   func(context.Context, stateChange) error { return refusal },
	})
	rewrite, err := drop.rewriteFor(context.Background(), 1, RewriteSpec{Kind: RewriteDropMarker, BucketID: 7, Name: "B"}, nil)
	if !errors.Is(err, refusal) || rewrite != nil {
		t.Fatalf("got closure %v and err %v, want the refusal and no closure", rewrite != nil, err)
	}
	alter := NewAlterBucket(AlterBucketConfig{
		DatabaseName: func(uint64) (string, bool) { return "D", true },
		AwaitState:   func(context.Context, stateChange) error { return refusal },
	})
	rewrite, err = alter.rewriteFor(context.Background(), 1, RewriteSpec{Kind: RewriteAlterPending, BucketID: 7, Name: "B"})
	if !errors.Is(err, refusal) || rewrite != nil {
		t.Fatalf("alter: got closure %v and err %v, want the refusal and no closure", rewrite != nil, err)
	}
}
