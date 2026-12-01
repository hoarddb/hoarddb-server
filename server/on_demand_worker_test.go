package server

import (
	"context"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/transport"
)

// One opener (on-demand pull build doc step 7; spec §5): a read names its
// bucket and the worker opens it. Before each completion of a round the worker
// takes the names: one of the round's moves to the front, one outside it runs
// at once in a nested pass on the worker's own goroutine, and whole copies run
// after opens, resumes and nothings.

// TestAWaitingReadNamesItsBucketAgainEachStep is step 7's note on the cap: a
// read waiting in onDemandRead names its bucket again every takeOverWaitStep,
// as awaitTakeOver does, so a round that drops its name at the cap costs it
// one step, not its bound. Guard: the re-naming in the read's wait.
func TestAWaitingReadNamesItsBucketAgainEachStep(t *testing.T) {
	c := pausedWorker(t)
	const bucket = "waitingread"
	key := placementOf(testDatabase, bucket)
	done := make(chan struct{})
	go func() {
		defer close(done)
		c.onDemandRead(context.Background(), transport.OpGet, key, c.Epoch(), testDatabase, bucket)
	}()
	queued := func() bool {
		c.takeOver.mu.Lock()
		defer c.takeOver.mu.Unlock()
		_, named := c.takeOver.named[key]
		return named
	}
	if !holdsWithin(time.Second, queued) {
		t.Fatalf("setup: the read did not name %s", bucket)
	}
	// What requeueUnsettled does to a read-named name at the cap.
	c.takeOver.mu.Lock()
	delete(c.takeOver.named, key)
	c.takeOver.mu.Unlock()
	if !holdsWithin(3*takeOverWaitStep, queued) {
		t.Errorf("a waiting read whose name was dropped did not name %s again within %s", bucket, 3*takeOverWaitStep)
	}
	<-done
}
