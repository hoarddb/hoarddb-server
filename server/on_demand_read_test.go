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

// The on-demand read (on-demand pull build doc, step 1; BUG-0340): a read at
// an owner without its copy, in the settling window, names the bucket to the
// take-over worker, waits a bound, and answers from the copy it lands.

// pausedWorker is a one-node cluster whose take-over worker is paused, so
// nothing drains takeOver.named while a test fills it.
func pausedWorker(t *testing.T) *Cluster {
	t.Helper()
	tc := newTestCluster(t, 1, 1)
	t.Cleanup(tc.stop)
	c := clusterOf(tc, 0)
	paused := func(nodeID string) bool { return nodeID == c.self.ID }
	takeOverPausedHook.Store(&paused)
	t.Cleanup(func() { takeOverPausedHook.Store(nil) })
	return c
}

// fillNamed puts count distinct names in c's take-over queue.
func fillNamed(c *Cluster, count int) {
	c.takeOver.mu.Lock()
	defer c.takeOver.mu.Unlock()
	for index := 0; index < count; index++ {
		bucket := fmt.Sprintf("filler%05d", index)
		c.takeOver.named[placementOf(testDatabase, bucket)] = heldBucket{database: testDatabase, bucket: bucket}
	}
}

// namedCount is the length of c's take-over queue.
func namedCount(c *Cluster) int {
	c.takeOver.mu.Lock()
	defer c.takeOver.mu.Unlock()
	return len(c.takeOver.named)
}

// TestConcurrentReadsAtTheNamedCapInsertOnce is R2-2: the queue holds
// onDemandNamedCap − 1 names. One read is parked between its length check and
// its insert; a second read of another name must not finish while it is
// parked (both hold takeOver.mu across the check and the insert), and once
// both are done the queue holds exactly the cap and exactly one read was
// refused. Guard: the check and the insert in one takeOver.mu section.
func TestConcurrentReadsAtTheNamedCapInsertOnce(t *testing.T) {
	c := pausedWorker(t)
	fillNamed(c, onDemandNamedCap-1)
	parked, release := make(chan struct{}), make(chan struct{})
	var fired atomic.Int64
	hook := func(_, _, bucket string) {
		if bucket == "firstread" && fired.Add(1) == 1 {
			close(parked)
			<-release
		}
	}
	takeOverBeforeNamedInsertHook.Store(&hook)
	t.Cleanup(func() { takeOverBeforeNamedInsertHook.Store(nil) })

	var refused atomic.Int64
	firstDone, secondDone := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(firstDone)
		if !c.wakeTakeOverCapped(testDatabase, "firstread") {
			refused.Add(1)
		}
	}()
	<-parked
	go func() {
		defer close(secondDone)
		if !c.wakeTakeOverCapped(testDatabase, "secondread") {
			refused.Add(1)
		}
	}()
	select {
	case <-secondDone:
		t.Errorf("the second read finished while the first was parked between its check and its insert")
	case <-time.After(200 * time.Millisecond):
	}
	close(release)
	<-firstDone
	<-secondDone
	if n := namedCount(c); n > onDemandNamedCap {
		t.Errorf("the take-over queue holds %d names, over the cap of %d", n, onDemandNamedCap)
	}
	if n := refused.Load(); n != 1 {
		t.Errorf("%d reads were refused at the cap, want exactly 1", n)
	}
}

// TestTenThousandDistinctNamesKeepTheQueueBounded is §4.3: ten thousand reads
// of distinct missing names, with the worker taking nothing (paused, the worst
// case for the queue), add at most onDemandNamedCap names; every read past the
// cap is answered at once, without the bound's wait. Guard: the cap.
func TestTenThousandDistinctNamesKeepTheQueueBounded(t *testing.T) {
	c := pausedWorker(t)
	const reads = 10000
	epoch := c.Epoch()
	var atOnce atomic.Int64
	var wg sync.WaitGroup
	for index := 0; index < reads; index++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			bucket := fmt.Sprintf("missing%05d", index)
			started := time.Now()
			answer := c.onDemandRead(context.Background(), transport.OpGet, placementOf(testDatabase, bucket), epoch, testDatabase, bucket)
			if answer.refusal == nil {
				t.Errorf("a read of missing %s was not refused", bucket)
			}
			if time.Since(started) < onDemandWait/2 {
				atOnce.Add(1)
			}
		}()
	}
	wg.Wait()
	if n := namedCount(c); n > onDemandNamedCap {
		t.Errorf("%d reads of distinct names left %d names in the take-over queue, over the cap of %d", reads, n, onDemandNamedCap)
	}
	if n := atOnce.Load(); n < reads-onDemandNamedCap {
		t.Errorf("%d reads were answered at once, want at least the %d past the cap", n, reads-onDemandNamedCap)
	}
}

// TestRequeueAtTheCapKeepsMarkedLeftAndWaitedNamesAndDropsReadNamed is owner
// ruling R3's other half: with the queue at the cap, a name in c.unsettled, a
// name with a migrate leave and a name with a holder wait always go back, and
// an ordinary read-named name does not (and loses its status and bound).
// Guard: the marked/leave/waiting branch of requeueUnsettled.
func TestRequeueAtTheCapKeepsMarkedLeftAndWaitedNamesAndDropsReadNamed(t *testing.T) {
	c := pausedWorker(t)
	fillNamed(c, onDemandNamedCap)
	held := func(bucket string) heldBucket { return heldBucket{database: testDatabase, bucket: bucket} }
	markedName, leaveName, waitedName, readName := held("marked"), held("leave"), held("waited"), held("readnamed")
	key := func(h heldBucket) placementKey { return placementOf(h.database, h.bucket) }

	c.placementMu.Lock()
	c.unsettled[key(markedName)] = placementMarks{}
	c.noteUnsettledLocked()
	c.placementMu.Unlock()
	c.takeOver.mu.Lock()
	c.takeOver.leave[key(leaveName)] = true
	c.takeOver.waiting[key(waitedName)] = originWait{began: time.Now()}
	c.takeOver.status[key(readName)] = takeOverStatus{}
	c.takeOver.bounds[key(readName)] = waitBound{}
	c.takeOver.mu.Unlock()

	c.requeueUnsettled([]heldBucket{markedName, leaveName, waitedName, readName})

	c.takeOver.mu.Lock()
	defer c.takeOver.mu.Unlock()
	for name, want := range map[string]struct {
		held     heldBucket
		wantBack bool
	}{
		"a name marked unsettled": {markedName, true},
		"a name with a leave":     {leaveName, true},
		"a name with a wait":      {waitedName, true},
		"a read-named name":       {readName, false},
	} {
		_, back := c.takeOver.named[key(want.held)]
		if back != want.wantBack {
			t.Errorf("%s at the cap: back in the queue = %v, want %v", name, back, want.wantBack)
		}
	}
	if _, kept := c.takeOver.status[key(readName)]; kept {
		t.Errorf("the dropped read-named name kept its status")
	}
}

// TestTheUnheardFindingLivesAtLeastAsLongAsTheCatalogQuestionWait pins the two
// 2 s constants together: the build doc's owner ruling R2 justifies the short
// wait for a member recorded down by the finding outliving one question.
func TestTheUnheardFindingLivesAtLeastAsLongAsTheCatalogQuestionWait(t *testing.T) {
	if onDemandUnheardTTL < catalogQuestionWait {
		t.Errorf("onDemandUnheardTTL %s is shorter than catalogQuestionWait %s", onDemandUnheardTTL, catalogQuestionWait)
	}
}
