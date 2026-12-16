package wire

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// BUG-1182 invariant: an alter is refused as "has not applied" only when its node cannot reach the state
// that was committed before the statement began; commits of other buckets after that moment never move
// the target.

func TestAwaitAppliedSurvivesUnrelatedCommitsPerRound(t *testing.T) {
	f := &awaitFake{}
	f.applied.Store(18)
	// Hook: every round finds one more unrelated commit (index 18+ask) and the node applies it 8 ms
	// later, so it is always one commit behind the newest answer. A wait that re-targets never settles.
	f.onAsk = func(ask int64) {
		f.answers = append(f.answers, 18+ask)
		time.AfterFunc(8*time.Millisecond, func() { f.applied.Store(18 + ask) })
	}
	err := awaitApplied(context.Background(), 300*time.Millisecond, f.node())
	if err != nil {
		var refusal *cluster.Error
		if errors.As(err, &refusal) && strings.Contains(refusal.Message, "has not applied") {
			t.Fatalf("refused as behind after %d rounds although the first round's state was applied: %v", f.asks.Load(), err)
		}
		t.Fatal(err)
	}
	if f.asks.Load() != 1 {
		t.Fatalf("%d rounds, want 1: the target is the first round's index", f.asks.Load())
	}
}

// A failure of the first ask keeps the caller's own end apart from no majority: cancellation and a
// stopping node are their own errors, and only the wait's bound running out with no answer is NO_QUORUM.
func TestAwaitAppliedFirstAskKeepsItsEndDistinctFromNoQuorum(t *testing.T) {
	isQuorum := func(err error) bool {
		var refusal *cluster.Error
		return errors.As(err, &refusal) && refusal.Code == cluster.CodeNoQuorum
	}

	t.Run("caller cancels during the first ask", func(t *testing.T) {
		f := &awaitFake{}
		node := f.node()
		quorum := &cluster.Error{Code: cluster.CodeNoQuorum, Message: "no majority"}
		node.readIndex = func(ctx context.Context) (int64, error) {
			<-ctx.Done()
			return 0, quorum
		}
		ctx, cancel := context.WithCancel(context.Background())
		time.AfterFunc(10*time.Millisecond, cancel)
		err := awaitApplied(ctx, time.Second, node)
		if !errors.Is(err, context.Canceled) || isQuorum(err) {
			t.Fatalf("err = %v, want the caller's cancellation, not a quorum refusal", err)
		}
		if !strings.Contains(err.Error(), "waiting for this node to apply the cluster's state") {
			t.Fatalf("err = %v, want the wait's cancellation text", err)
		}
	})

	t.Run("node stops during the first ask", func(t *testing.T) {
		f := &awaitFake{}
		node := f.node()
		stopped := make(chan struct{})
		node.stopped = stopped
		quorum := &cluster.Error{Code: cluster.CodeNoQuorum, Message: "no majority"}
		node.readIndex = func(ctx context.Context) (int64, error) {
			select {
			case <-ctx.Done():
			case <-stopped:
			}
			return 0, quorum
		}
		time.AfterFunc(10*time.Millisecond, func() { close(stopped) })
		err := awaitApplied(context.Background(), time.Second, node)
		if !errors.Is(err, errAwaitFakeStopping) || isQuorum(err) {
			t.Fatalf("err = %v, want the stopping refusal, not a quorum refusal", err)
		}
	})

	t.Run("2 s bound with no majority", func(t *testing.T) {
		f := &awaitFake{}
		node := f.node()
		quorum := &cluster.Error{Code: cluster.CodeNoQuorum, Message: "no majority"}
		node.readIndex = func(ctx context.Context) (int64, error) {
			<-ctx.Done()
			return 0, quorum
		}
		err := awaitApplied(context.Background(), rewriteStateWait, node)
		if !isQuorum(err) || !errors.Is(err, quorum) {
			t.Fatalf("err = %v, want the read index's NO_QUORUM refusal", err)
		}
	})
}

func TestStateBehindRefusalText(t *testing.T) {
	err := stateBehindRefusal("n2", 100, 107, stateChange{Bucket: "b", Database: "d", Statement: "alter bucket b in d { ... }"})
	var refusal *cluster.Error
	if !errors.As(err, &refusal) {
		t.Fatalf("err = %v", err)
	}
	for _, want := range []string{"n2 has not applied", "state_seq 100", "cluster is at 107", `bucket "b" in database "d"`,
		"wrote nothing", "safe to repeat", "run 'nodes' to see whether n2 is still starting"} {
		if !strings.Contains(refusal.Message, want) {
			t.Errorf("the refusal does not say %q: %s", want, refusal.Message)
		}
	}
	if strings.Contains(refusal.Message, "another member") || strings.Contains(refusal.Message, "one at a time") || strings.Contains(refusal.Message, "{ … }") {
		t.Errorf("the refusal gives the old advice: %s", refusal.Message)
	}
}
