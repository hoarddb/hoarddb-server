package harness_test

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/harness"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
	"github.com/hoarddb/hoarddb-server/transport"
)

// drainRig is the three-node, RF 2 cluster of the drain tests: owner and copyNode hold the pairs of ids,
// outsider holds none of them and forwards to the owner.
type drainRig struct {
	c                         *harness.Cluster
	owner, copyNode, outsider string
	ids                       []string
	// letCopyCatchUp ends the hold leaveCopyBehind put on the copy's log.
	letCopyCatchUp func()
}

func newDrainRig(t *testing.T, opts harness.Options, idCount int) *drainRig {
	t.Helper()
	// No member is committed down during these tests: a copy that restarts stays an active member, so
	// what the tests judge is the drain, not a failover.
	opts.NoDetection = true
	if opts.WCTimeout == 0 {
		opts.WCTimeout = 500 * time.Millisecond
	}
	c := proofSetup(t, opts)
	_, owner, copyNode, outsider := proofID(t, c, "d")
	return &drainRig{c: c, owner: owner, copyNode: copyNode, outsider: outsider, ids: proofIDsOwnedBy(t, c, owner, copyNode, "drain", idCount)}
}

// leaveCopyBehind stops the copy, writes id through the owner (acknowledged with one copy) and
// restarts the copy with its log held: the copy is up, answers, receives the record from the owner
// and cannot write it down. So the owner holds a record its copy has not caught up with, for as
// long as the test's setup takes on any host, until letCopyCatchUp.
//
// The rig used to slow the owner's data to the copy instead. A delay runs down while the setup
// runs, so on a slow host, or when one read of the setup waited 2 s (BUG-1131), the copy had the
// record before the stop began and the stop owed nothing.
//
// The copy's seeding pass is waited for before the copy is stopped (BUG-1130). A member stopped
// inside a pass has no record of the pairs the pass had not reached; when it returns after the
// owner's SEEDED bit was committed it pulls each of them, thousands one at a time in slot order
// (BUG-1011), and answers "not applied" for a pair until its turn, which is past the drain's bound.
func (r *drainRig) leaveCopyBehind(t *testing.T, id string, options ...wire.WriteOption) {
	t.Helper()
	r.c.AwaitSeedPassesCurrent(30 * time.Second)
	r.c.Stop(r.copyNode)
	var got wire.Inserted
	err := proofRetryTransient(r.c, func() (insertErr error) {
		got, insertErr = r.c.Node(r.owner).Insert(proofCtx(t), proofDB, proofBucket, bson.D{{Key: "_id_", Value: id}, {Key: "name", Value: "behind"}}, options...)
		return insertErr
	})
	if err != nil {
		t.Fatalf("insert of %s through the owner %s with its copy stopped: %v", id, r.owner, err)
	}
	// The owner may not have noticed the copy is gone yet, and then answers unknown rather than applied_degraded:
	// either way the copy confirmed nothing, which is all the tests below need.
	if got.CopiesConfirmed != 1 || got.Outcome == machine.OutcomeApplied {
		t.Fatalf("with the copy stopped, %s answered %v with %d copies confirmed, want one confirmed and not applied", id, got.Outcome, got.CopiesConfirmed)
	}
	// Held before the restart: the owner ships to a restarted copy as soon as it can dial it.
	r.letCopyCatchUp = r.c.HoldDisk(r.copyNode)
	// Registered after the cluster's cleanup, so it runs before it: a node whose log is held cannot close.
	t.Cleanup(r.letCopyCatchUp)
	r.c.RestartUnsynced(r.copyNode)
	r.c.AwaitLeases(30 * time.Second)
	// The copy reads the bucket's declaration from the node that owns its slot, which a test stops later:
	// reading once now leaves it cached on the copy, so the test can look at the copy's own store after.
	r.c.Await("the copy "+r.copyNode+" to resolve the bucket", 30*time.Second, func() bool {
		_, _, err := r.c.Node(r.copyNode).LocalDocument(proofCtx(t), proofDB, proofBucket, id)
		return err == nil
	})
}

// stopOwnerUntilItDrains begins the owner's stop on another goroutine and returns once the stop has
// said it is draining: its scan found the record owed, and it waits. returned reports when Stop
// returned. The copy still lacks the record then, and the stop must still be waiting; a test that
// goes on from here is looking at a drain, not at a stop that had nothing to do.
func (r *drainRig) stopOwnerUntilItDrains(t *testing.T, logged *capturedLog, id string) (returned <-chan time.Time) {
	t.Helper()
	done := make(chan time.Time, 1)
	go func() {
		r.c.Stop(r.owner)
		done <- time.Now()
	}()
	r.c.Await("the stop of "+r.owner+" to say it is draining", 30*time.Second, func() bool {
		return strings.Contains(logged.all(), "stop: draining. ")
	})
	if r.copyHolds(t, id) {
		t.Fatalf("setup: the copy %s holds %s while its log is held", r.copyNode, id)
	}
	select {
	case <-done:
		t.Fatalf("the stop of %s returned while its copy %s still lacked %s: the drain found %+v", r.owner, r.copyNode, id, r.c.StopDrainResult(r.owner))
	default:
	}
	return done
}

// copyHolds reads id from the copy's own store.
func (r *drainRig) copyHolds(t *testing.T, id string) bool {
	t.Helper()
	_, found, err := r.c.Node(r.copyNode).LocalDocument(proofCtx(t), proofDB, proofBucket, id)
	if err != nil {
		t.Fatalf("reading %s on the copy %s: %v", id, r.copyNode, err)
	}
	return found
}

// TestCleanStopOfAnOwnerDrainsItsTailToACatchingUpCopy (BUG-1046's sequence, case B): the copy came back
// and has not caught up with a record the owner acknowledged with one copy; the owner is stopped
// cleanly while the copy's data is slow to arrive. The drain waits for the copy to hold the record,
// so the copy still has it when it takes the slot over.
// [BREAK: Node.BeginStop does nothing].
func TestCleanStopOfAnOwnerDrainsItsTailToACatchingUpCopy(t *testing.T) {
	logged := captureLog(t)
	r := newDrainRig(t, harness.Options{StopDrain: 10 * time.Second}, 1)
	r.leaveCopyBehind(t, r.ids[0])
	began := time.Now()
	returned := r.stopOwnerUntilItDrains(t, logged, r.ids[0])
	r.letCopyCatchUp()
	took := (<-returned).Sub(began)
	result := r.c.StopDrainResult(r.owner)
	if !r.copyHolds(t, r.ids[0]) {
		t.Fatalf("the copy %s does not hold %s after its owner %s was stopped cleanly: the stop took %s and the drain found %+v", r.copyNode, r.ids[0], r.owner, took.Round(time.Millisecond), result)
	}
	if !result.Drained {
		t.Errorf("the stop found %+v, want drained", result)
	}
	if took > 10*time.Second {
		t.Errorf("the stop took %s, want less than the 10 s bound", took.Round(time.Millisecond))
	}
}

// TestTheDrainRigStopsItsCopyOnlyAfterTheCopysSeedingPass (BUG-1130): the rig stops the copy and
// starts it again, and a member stopped inside a seeding pass comes back with no record of the pairs
// the pass had not reached. Once another member's SEEDED bit for such a pair is committed, the copy
// records the pair as seeding and pulls it, thousands of pairs one at a time in slot order (BUG-1011),
// and until the pair's turn comes it answers every record its owner sends "not applied". The drain
// tests then saw a stop end at its bound with the copy up and its log free: a few runs in a hundred
// on one VM, where the setup was quick enough to stop the copy inside its first pass over the new
// database. Here the copy's pass is held, so the order is the test's: the rig must wait for the pass
// before it stops the copy.
// [BREAK: leaveCopyBehind stops the copy without waiting for its seeding pass].
func TestTheDrainRigStopsItsCopyOnlyAfterTheCopysSeedingPass(t *testing.T) {
	logged := captureLog(t)
	var (
		held, entered, stoppedInside atomic.Bool
		copyNode                     atomic.Pointer[string]
		letPassRun                   sync.Once
	)
	release := make(chan struct{})
	r := newDrainRig(t, harness.Options{
		StopDrain: 10 * time.Second,
		BeforeSeedPass: func(ctx context.Context, id string, _ uint64) {
			if want := copyNode.Load(); want == nil || *want != id || !held.Load() {
				return
			}
			entered.Store(true)
			select {
			case <-release:
			case <-ctx.Done():
				// The node is closing with this pass not yet run.
				stoppedInside.Store(true)
				held.Store(false)
			}
		},
		AwaitingSeedPasses: func() {
			if held.Load() {
				letPassRun.Do(func() { close(release) })
			}
		},
	}, 1)
	t.Cleanup(func() { letPassRun.Do(func() { close(release) }) })
	copyNode.Store(&r.copyNode)
	held.Store(true)
	// A committed setting moves state_seq, so every member owes a pass, and the copy's is held.
	leader := r.c.Node(r.c.AwaitLeader(10 * time.Second))
	if err := leader.SetSetting(proofCtx(t), "dead_ms", 3_600_000); err != nil {
		t.Fatalf("committing a setting so that every member owes a seeding pass: %v", err)
	}
	r.c.Await("the seeding pass of the copy "+r.copyNode+" to begin", 30*time.Second, entered.Load)

	r.leaveCopyBehind(t, r.ids[0])
	if stoppedInside.Load() {
		t.Fatalf("the rig stopped its copy %s inside a seeding pass: a member stopped there has no record of the pairs the pass had not reached and pulls each one when it returns, so the pair the test writes may not be ready on it before the drain's bound", r.copyNode)
	}
	returned := r.stopOwnerUntilItDrains(t, logged, r.ids[0])
	r.letCopyCatchUp()
	<-returned
	if result := r.c.StopDrainResult(r.owner); !result.Drained {
		t.Errorf("the stop found %+v, want drained", result)
	}
	if !r.copyHolds(t, r.ids[0]) {
		t.Errorf("the copy %s does not hold %s after its owner %s was stopped cleanly", r.copyNode, r.ids[0], r.owner)
	}
}

// TestACleanStopWithNothingOwedTakesNoLongerAndLogsNothing: every copy is current, so the drain finds
// nothing: the stop takes what it took with no drain and logs no line about one. A regression guard.
func TestACleanStopWithNothingOwedTakesNoLongerAndLogsNothing(t *testing.T) {
	stopTime := func(drain time.Duration) (time.Duration, string) {
		logged := captureLog(t)
		r := newDrainRig(t, harness.Options{StopDrain: drain}, 1)
		proofInsert(t, r.c, r.owner, r.ids[0], "current")
		r.c.AwaitLeases(30 * time.Second)
		began := time.Now()
		r.c.Stop(r.owner)
		return time.Since(began), logged.all()
	}
	without, _ := stopTime(0)
	with, text := stopTime(10 * time.Second)
	if diff := with - without; diff > 300*time.Millisecond {
		t.Errorf("a stop with nothing owed took %s with the drain and %s without: %s apart, want under 300 ms", with.Round(time.Millisecond), without.Round(time.Millisecond), diff.Round(time.Millisecond))
	}
	if strings.Contains(text, "stop: ") {
		t.Errorf("a stop with nothing owed logged a stop line:\n%s", text)
	}
}

// TestTheDrainEndsAtItsBoundWhenACopyIsFrozen: a copy that stops answering cannot be drained to, so the
// stop ends at stop_drain_ms, names the copy and says so.
func TestTheDrainEndsAtItsBoundWhenACopyIsFrozen(t *testing.T) {
	logged := captureLog(t)
	r := newDrainRig(t, harness.Options{StopDrain: 3 * time.Second, RaftTimeout: time.Second}, 1)
	r.leaveCopyBehind(t, r.ids[0])
	r.c.Stall(r.copyNode, true)
	// A stalled node's Close waits on the stall: end it before the cluster's cleanup, whichever way the test ends.
	defer r.c.Stall(r.copyNode, false)
	r.c.Stop(r.owner)
	result := r.c.StopDrainResult(r.owner)
	if result.Drained || result.Copies[r.copyNode] == 0 {
		t.Errorf("the stop found %+v, want not drained, naming %s", result, r.copyNode)
	}
	// The drain's own time, not the whole stop's: closing the node after the drain is not bounded by
	// stop_drain_ms, and on a host with twice as many busy threads as cores it took 2 s more once in 20.
	if result.Took > 3*time.Second+time.Second {
		t.Errorf("the drain took %s, want it to end at its 3 s bound", result.Took.Round(time.Millisecond))
	}
	if text := logged.all(); !strings.Contains(text, "did not drain") && !strings.Contains(text, "not draining") {
		t.Errorf("the stop logged no L4 or L6 line:\n%s", text)
	}
}

type writeRecord struct {
	id       string
	finished time.Time
	err      error
	outcome  machine.Outcome
}

// writeUntil inserts unique documents through via until quit closes, recording each answer.
func writeUntil(t *testing.T, r *drainRig, via, prefix string, options []wire.WriteOption, quit <-chan struct{}) (wait func() []writeRecord, refusedSoFar func() int) {
	t.Helper()
	// Ids whose pair the owner holds with the copy: an id of another pair would be judged by that pair's state.
	ids := proofIDsOwnedBy(t, r.c, r.owner, r.copyNode, prefix, 300)
	var mu sync.Mutex
	var records []writeRecord
	refused := 0
	var done sync.WaitGroup
	done.Add(1)
	go func() {
		defer done.Done()
		for _, id := range ids {
			select {
			case <-quit:
				return
			default:
			}
			got, err := r.c.StoppingNode(via).Insert(proofCtx(t), proofDB, proofBucket, bson.D{{Key: "_id_", Value: id}, {Key: "name", Value: "writer"}}, options...)
			mu.Lock()
			records = append(records, writeRecord{id: id, finished: time.Now(), err: err, outcome: got.Outcome})
			if isStopping(err) {
				refused++
			}
			mu.Unlock()
			if err != nil {
				time.Sleep(20 * time.Millisecond) // sleep-lint:allow a refused writer backs off as a driver does; the pause only bounds the count of records
			}
		}
	}()
	wait = func() []writeRecord {
		done.Wait()
		mu.Lock()
		defer mu.Unlock()
		return append([]writeRecord(nil), records...)
	}
	refusedSoFar = func() int {
		mu.Lock()
		defer mu.Unlock()
		return refused
	}
	return wait, refusedSoFar
}

func isStopping(err error) bool {
	var refusal *cluster.Error
	return errors.As(err, &refusal) && refusal.Code == cluster.CodeStopping
}

// TestWritersSeeSTOPPINGAndOneRetryAfterTheRestartApplies: while the owner drains, a writer on the owner
// and one on the third node (forwarding to it) get either an acknowledgement or STOPPING, never an
// unknown outcome; a write refused STOPPING is applied once when it is sent again after the restart.
func TestWritersSeeSTOPPINGAndOneRetryAfterTheRestartApplies(t *testing.T) {
	logged := captureLog(t)
	r := newDrainRig(t, harness.Options{StopDrain: 10 * time.Second}, 1)
	r.leaveCopyBehind(t, r.ids[0])
	quit := make(chan struct{})
	waitOwner, refusedByOwner := writeUntil(t, r, r.owner, "via-owner", nil, quit)
	waitOutsider, refusedByOutsider := writeUntil(t, r, r.outsider, "via-outsider", nil, quit)
	stopped := r.stopOwnerUntilItDrains(t, logged, r.ids[0])
	// The drain goes on until the copy may catch up, so both writers meet it however slow the host is.
	r.c.Await("a writer on the owner and one on the third node to be refused STOPPING", 9*time.Second, func() bool {
		return refusedByOwner() > 0 && refusedByOutsider() > 0
	})
	r.letCopyCatchUp()
	<-stopped
	returned := r.c.StopDrainResult(r.owner).Returned
	close(quit)
	sawStopping := false
	var refused []string
	for _, records := range [][]writeRecord{waitOwner(), waitOutsider()} {
		for _, record := range records {
			switch {
			case record.err == nil && record.outcome == machine.OutcomeUnknown:
				t.Errorf("%s was answered with the unknown outcome", record.id)
			case isStopping(record.err):
				sawStopping = true
				refused = append(refused, record.id)
			case record.err != nil && record.finished.Before(returned):
				t.Errorf("%s finished %s before the drain ended with %v, want an acknowledgement or STOPPING", record.id, returned.Sub(record.finished).Round(time.Millisecond), record.err)
			}
		}
	}
	if !sawStopping {
		t.Error("no writer was refused STOPPING during the drain")
	}
	r.c.Restart(r.owner)
	if len(refused) > 0 {
		id := refused[0]
		if _, applied := proofInsertRetrying(t, r.c, r.owner, id); !applied {
			t.Fatalf("%s, refused STOPPING, could not be sent again after the restart", id)
		}
		if _, found, err := r.c.Node(r.owner).LocalDocument(proofCtx(t), proofDB, proofBucket, id); err != nil || !found {
			t.Errorf("%s, refused STOPPING and sent again after the restart, is not applied on the owner (found %v, err %v)", id, found, err)
		}
	}
}

// TestTheCatchUpSourceStaysUpUntilTheCopyHasFinished: a copy that is mid catch-up from the owner when
// the owner is stopped reaches the owner's tail before Stop returns.
func TestTheCatchUpSourceStaysUpUntilTheCopyHasFinished(t *testing.T) {
	logged := captureLog(t)
	r := newDrainRig(t, harness.Options{StopDrain: 10 * time.Second}, 1)
	r.leaveCopyBehind(t, r.ids[0])
	returned := r.stopOwnerUntilItDrains(t, logged, r.ids[0])
	r.letCopyCatchUp()
	<-returned
	if !r.copyHolds(t, r.ids[0]) {
		t.Fatalf("the copy %s did not reach the tail of %s before its owner %s stopped", r.copyNode, r.ids[0], r.owner)
	}
}

// TestTwoOwnersStoppedTogetherBothEndInsideTheBound: each of two nodes owes the other a record that is
// slow to arrive, and both are stopped at once. Neither waits past stop_drain_ms for the other: the
// drain cannot deadlock.
func TestTwoOwnersStoppedTogetherBothEndInsideTheBound(t *testing.T) {
	r := newDrainRig(t, harness.Options{StopDrain: 2 * time.Second}, 1)
	other := proofIDsOwnedBy(t, r.c, r.copyNode, r.owner, "reverse", 1)[0]
	r.c.DelayChannel(r.owner, r.copyNode, transport.ChannelData, 4*time.Second)
	r.c.DelayChannel(r.copyNode, r.owner, transport.ChannelData, 4*time.Second)
	proofInsert(t, r.c, r.owner, r.ids[0], "forward")
	proofInsert(t, r.c, r.copyNode, other, "reverse")
	var stopped sync.WaitGroup
	for _, id := range []string{r.owner, r.copyNode} {
		stopped.Add(1)
		go func() {
			defer stopped.Done()
			r.c.Stop(id)
		}()
	}
	stopped.Wait()
	// Each drain ends at its 2 s bound whatever the other does. The stops themselves also wait for the
	// sends the 4 s link still holds, which is the link's doing and not the drain's.
	for _, id := range []string{r.owner, r.copyNode} {
		if drained := r.c.StopDrainResult(id).Took; drained > 3*time.Second {
			t.Errorf("the drain of %s took %s, want it to end at its 2 s bound", id, drained.Round(time.Millisecond))
		}
	}
	notDrained := 0
	for _, id := range []string{r.owner, r.copyNode} {
		if !r.c.StopDrainResult(id).Drained {
			notDrained++
		}
	}
	if notDrained == 0 {
		t.Error("both stops report drained although each owed the other a record 4 s away")
	}
}

// TestAnRF1PairIsUnchangedByTheDrain: a pair with one copy has nothing to drain: the stop logs no line and
// takes no longer, and the pair serves its documents after the restart.
func TestAnRF1PairIsUnchangedByTheDrain(t *testing.T) {
	logged := captureLog(t)
	c := harness.NewCluster(t, 3, harness.Options{FastDetection: true, StopDrain: 10 * time.Second})
	leader := c.Node(c.AwaitLeader(10 * time.Second))
	if _, err := leader.CreateDatabaseRF(proofCtx(t), "solo", 1); err != nil {
		t.Fatalf("creating the RF 1 database: %v", err)
	}
	c.AwaitConverged(10 * time.Second)
	if _, err := leader.CreateBucket(proofCtx(t), "solo", proofBucket, wire.Field{Name: "name", Type: "string"}); err != nil {
		t.Fatalf("creating the bucket: %v", err)
	}
	c.AwaitLeases(30 * time.Second)
	owner, _, err := leader.Owner(proofCtx(t), "solo", proofBucket, "one")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.Node(owner).Insert(proofCtx(t), "solo", proofBucket, bson.D{{Key: "_id_", Value: "one"}, {Key: "name", Value: "alone"}}); err != nil {
		t.Fatalf("insert: %v", err)
	}
	began := time.Now()
	c.Stop(owner)
	if took := time.Since(began); took > 5*time.Second {
		t.Errorf("the stop of an RF 1 owner took %s", took.Round(time.Millisecond))
	}
	if strings.Contains(logged.all(), "stop: ") {
		t.Errorf("the stop of an RF 1 owner logged a stop line:\n%s", logged.all())
	}
	c.Restart(owner)
	c.AwaitLeases(30 * time.Second)
	if _, found, err := c.Node(owner).LocalDocument(proofCtx(t), "solo", proofBucket, "one"); err != nil || !found {
		t.Errorf("after the restart the RF 1 document is not on %s (found %v, err %v)", owner, found, err)
	}
}

// TestAStoppingLeaderHandsOverBeforeItDrains: a leader that owns a pair its copy lacks hands leadership
// over first, so the nodes that stay keep a leader while it waits: the log names the handover before
// the drain begins.
func TestAStoppingLeaderHandsOverBeforeItDrains(t *testing.T) {
	logged := captureLog(t)
	c := proofSetup(t, harness.Options{NoDetection: true, StopDrain: 10 * time.Second, WCTimeout: 500 * time.Millisecond})
	leader := c.AwaitLeader(10 * time.Second)
	copyNode := ""
	for _, id := range c.IDs() {
		if id != leader {
			copyNode = id
			break
		}
	}
	r := &drainRig{c: c, owner: leader, copyNode: copyNode, ids: proofIDsOwnedBy(t, c, leader, copyNode, "lead", 1)}
	r.leaveCopyBehind(t, r.ids[0])
	returned := r.stopOwnerUntilItDrains(t, logged, r.ids[0])
	r.letCopyCatchUp()
	<-returned
	text := logged.all()
	handed, draining := strings.Index(text, "handed leadership to"), strings.Index(text, "stop: draining")
	if handed < 0 || draining < 0 || handed > draining {
		t.Errorf("the log names the handover at %d and the drain at %d, want the handover first:\n%s", handed, draining, text)
	}
}

// TestAWriteAckedAfterTheFirstScanIsOnTheCopyOrWasRefused: a concern-one writer races the stop of an owner
// whose copies are all current at the first scan. Every write acknowledged is on the copy when the
// owner is committed down; every other write was refused.
func TestAWriteAckedAfterTheFirstScanIsOnTheCopyOrWasRefused(t *testing.T) {
	r := newDrainRig(t, harness.Options{StopDrain: 10 * time.Second}, 1)
	proofInsert(t, r.c, r.owner, r.ids[0], "current")
	r.c.AwaitLeases(30 * time.Second)
	quit := make(chan struct{})
	wait, ackedSoFar := writeUntilOnOwnedIds(t, r, quit)
	r.c.Await("a write to be acknowledged before the stop", 30*time.Second, func() bool { return ackedSoFar() > 0 })
	r.c.Stop(r.owner)
	close(quit)
	records := wait()
	acked := 0
	for _, record := range records {
		if record.err != nil {
			continue
		}
		acked++
		if !r.copyHolds(t, record.id) {
			t.Errorf("%s was acknowledged by the owner %s and is not on the copy %s", record.id, r.owner, r.copyNode)
		}
	}
	if acked == 0 {
		t.Fatal("no write was acknowledged before the stop: the race did not happen")
	}
}

// writeUntilOnOwnedIds writes concern-one documents whose pair the owner holds with the copy, until quit.
func writeUntilOnOwnedIds(t *testing.T, r *drainRig, quit <-chan struct{}) (wait func() []writeRecord, ackedSoFar func() int) {
	t.Helper()
	ids := proofIDsOwnedBy(t, r.c, r.owner, r.copyNode, "race", 400)
	var mu sync.Mutex
	var records []writeRecord
	acked := 0
	var done sync.WaitGroup
	done.Add(1)
	go func() {
		defer done.Done()
		for _, id := range ids {
			select {
			case <-quit:
				return
			default:
			}
			got, err := r.c.StoppingNode(r.owner).Insert(proofCtx(t), proofDB, proofBucket, bson.D{{Key: "_id_", Value: id}, {Key: "name", Value: "race"}}, wire.WithConcern(machine.ConcernOne))
			mu.Lock()
			records = append(records, writeRecord{id: id, finished: time.Now(), err: err, outcome: got.Outcome})
			if err == nil {
				acked++
			}
			mu.Unlock()
		}
	}()
	wait = func() []writeRecord {
		done.Wait()
		mu.Lock()
		defer mu.Unlock()
		return append([]writeRecord(nil), records...)
	}
	ackedSoFar = func() int {
		mu.Lock()
		defer mu.Unlock()
		return acked
	}
	return wait, ackedSoFar
}

// TestAStopRightAfterARestartFinishesWithinAFewPolls: an owner restarted with its copies up and stopped as
// soon as it has checked them ends the drain within about a second; with the copy frozen it ends at
// the bound and says so.
func TestAStopRightAfterARestartFinishesWithinAFewPolls(t *testing.T) {
	r := newDrainRig(t, harness.Options{StopDrain: 4 * time.Second, RaftTimeout: time.Second}, 1)
	proofInsert(t, r.c, r.owner, r.ids[0], "before")
	r.c.AwaitLeases(30 * time.Second)
	r.c.Stop(r.owner)
	r.c.Restart(r.owner)
	r.c.Await("the restarted owner to have checked its copies", 30*time.Second, func() bool {
		return bug1046Describe(t, r.c, r.owner).checked
	})
	began := time.Now()
	r.c.Stop(r.owner)
	if took := time.Since(began); took > 2500*time.Millisecond {
		t.Errorf("a stop right after a restart took %s, want about a second", took.Round(time.Millisecond))
	}
	if result := r.c.StopDrainResult(r.owner); !result.Drained {
		t.Errorf("a stop right after a restart with the copy up found %+v, want drained", result)
	}
}

// TestARetryOfAnAppliedIdDuringTheDrainIsSTOPPINGThenDeduped: an id the owner applied is sent again
// during the drain and is answered STOPPING with the text that says this attempt was not written;
// after the restart the same id is answered Deduped.
func TestARetryOfAnAppliedIdDuringTheDrainIsSTOPPINGThenDeduped(t *testing.T) {
	logged := captureLog(t)
	r := newDrainRig(t, harness.Options{StopDrain: 10 * time.Second}, 1)
	requestID := [16]byte{0x14, 0x01, 0x02}
	r.leaveCopyBehind(t, r.ids[0], wire.WithRequestID(requestID))
	returned := r.stopOwnerUntilItDrains(t, logged, r.ids[0])
	var refusal error
	r.c.Await("the owner to refuse a retry of the applied id", 10*time.Second, func() bool {
		_, refusal = r.c.StoppingNode(r.owner).Insert(proofCtx(t), proofDB, proofBucket, bson.D{{Key: "_id_", Value: r.ids[0]}, {Key: "name", Value: "behind"}}, wire.WithRequestID(requestID))
		return isStopping(refusal)
	})
	if !strings.Contains(refusal.Error(), "This attempt was not written") {
		t.Errorf("the refusal %q does not say that this attempt was not written", refusal)
	}
	r.letCopyCatchUp()
	<-returned
	r.c.Restart(r.owner)
	var again wire.Inserted
	var err error
	// A restarted owner holds its pairs until it has proved its copies stopped; the retry is repeated as a driver does.
	r.c.Await("the retry of the applied id to be answered after the restart", 30*time.Second, func() bool {
		again, err = r.c.Node(r.owner).Insert(proofCtx(t), proofDB, proofBucket, bson.D{{Key: "_id_", Value: r.ids[0]}, {Key: "name", Value: "behind"}}, wire.WithRequestID(requestID))
		return err == nil
	})
	if !again.Deduped {
		t.Errorf("the retry after the restart answered %+v, want Deduped", again)
	}
}

// all is everything the process logged since the capture began.
func (l *capturedLog) all() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.text.String()
}

// TestADrainBelowVersion8RefusesAsV13DidAndStillDrains: STOPPING is a code v1.3.0 does not know, so a
// cluster that has not finalized to version 8 must not see it (rolling-upgrades contract R4). Below
// 8 a draining owner refuses a write with UNAVAILABLE; at 8 it answers STOPPING. A write sent to the
// owner itself is tagged not_applied at both versions, which the test asserts. A write forwarded by
// the third node carries the code and the text only, because the forward reply has no tag: below 8
// its client reads an unknown outcome, which is safe to send again under the same request id and no
// worse than v1.3.0, which did not drain. At both versions the stop waits for the copy and returns
// drained with the record on the copy: only the code differs.
func TestADrainBelowVersion8RefusesAsV13DidAndStillDrains(t *testing.T) {
	for _, tc := range []struct {
		name    string
		version uint8
		want    cluster.Code
	}{
		{"below version 8", 7, cluster.CodeUnavailable},
		{"at version 8", 8, cluster.CodeStopping},
	} {
		t.Run(tc.name, func(t *testing.T) {
			logged := captureLog(t)
			declared := cluster.StateRange{Min: tc.version, Max: tc.version, Writes: tc.version}
			r := newDrainRig(t, harness.Options{StopDrain: 10 * time.Second, StateRanges: map[string]cluster.StateRange{"n1": declared, "n2": declared, "n3": declared}}, 3)
			for _, id := range r.c.IDs() {
				if got := r.c.Node(id).State().ClusterVersion; got != tc.version {
					t.Fatalf("setup: %s runs cluster version %d, want %d", id, got, tc.version)
				}
			}
			r.leaveCopyBehind(t, r.ids[0])
			stopped := r.stopOwnerUntilItDrains(t, logged, r.ids[0])
			for at, via := range []string{r.owner, r.outsider} {
				_, err := r.c.StoppingNode(via).Insert(proofCtx(t), proofDB, proofBucket, bson.D{{Key: "_id_", Value: r.ids[1+at]}, {Key: "name", Value: "refused"}})
				var refusal *cluster.Error
				if !errors.As(err, &refusal) {
					t.Fatalf("a write through %s while %s drains answered %v, want a refusal", via, r.owner, err)
				}
				if refusal.Code != tc.want {
					t.Errorf("a write through %s while %s drains was refused %v, want %v: %v", via, r.owner, refusal.Code, tc.want, err)
				}
				if word, tagged := wire.WriteOutcomeOf(err); via == r.owner && (!tagged || word != wire.WriteNotApplied) {
					t.Errorf("the refusal of a write sent to the draining owner %s is tagged %q (tagged %v), want %q", r.owner, word, tagged, wire.WriteNotApplied)
				}
				if !strings.Contains(err.Error(), r.owner+" is stopping") || !strings.Contains(err.Error(), "This attempt was not written") {
					t.Errorf("the refusal through %s does not say that %s is stopping and wrote nothing: %v", via, r.owner, err)
				}
			}
			select {
			case <-stopped:
				t.Fatalf("the stop of %s returned while its copy's log was held", r.owner)
			default:
			}
			r.letCopyCatchUp()
			<-stopped
			if result := r.c.StopDrainResult(r.owner); !result.Drained || result.Pairs != 0 {
				t.Errorf("the stop of %s at cluster version %d ended with %+v, want drained with nothing owed", r.owner, tc.version, result)
			}
			if !r.copyHolds(t, r.ids[0]) {
				t.Errorf("the copy %s lacks %s after the stop of %s returned", r.copyNode, r.ids[0], r.owner)
			}
			if !strings.Contains(logged.all(), "stop: drained: ") {
				t.Errorf("the stop of %s logged no drained line", r.owner)
			}
		})
	}
}
