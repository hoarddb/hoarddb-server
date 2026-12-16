package wire

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// TestASyncDropPastItsDeadlineHandsTheSweepToTheLoop: a synchronous drop whose sweep is slower
// than its caller's deadline stops sweeping once the deadline is near, leaves the rest to the
// node's background loop and answers that the bucket is dropping and the drop is safe to repeat,
// never a bare context deadline error. The loop then finishes the drop.
//
// [RED on the base: the drop sweeps until the deadline and returns "... context deadline exceeded" (BUG-1157)]
func TestASyncDropPastItsDeadlineHandsTheSweepToTheLoop(t *testing.T) {
	rig := newU42Async(t)
	orderKeys := rig.keys(rig.orderBucket())
	config := rig.drop.cfg
	config.Sweeper = &u42CountingSweeper{inner: config.Sweeper, onSweep: func(uint16) { time.Sleep(250 * time.Millisecond) }}
	rig.drop = NewDropBucket(config)
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	err := rig.drop.Run(ctx, rig.dbID, "User")
	if err == nil {
		t.Fatal("a drop slower than its deadline answered success")
	}
	if errors.Is(err, context.DeadlineExceeded) || strings.Contains(err.Error(), "deadline exceeded") {
		t.Fatalf("the drop answered a bare deadline error: %v", err)
	}
	var refusal *cluster.Error
	if !errors.As(err, &refusal) || refusal.Code != cluster.CodeBucketDropping {
		t.Fatalf("the drop answered %v, want a BUCKET_DROPPING refusal", err)
	}
	for _, want := range []string{`"User"`, `"app"`, "safe to repeat", "drop bucket User in app"} {
		if !strings.Contains(refusal.Message, want) {
			t.Fatalf("the refusal %q does not name %q", refusal.Message, want)
		}
	}
	if err := rig.node.retire.Drain(context.Background()); err != nil {
		t.Fatal(err)
	}
	rig.goneEventually()
	rig.wantGone(orderKeys)
}
