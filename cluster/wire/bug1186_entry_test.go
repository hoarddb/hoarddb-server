package wire_test

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/harness"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
)

// TestInsertThroughOtherNodeRightAfterAcknowledgedAlter is BUG-1186: an alter acknowledged at the
// leader, then an insert of the new field through a follower with no wait for that follower to apply
// the bump. The invariant: a write issued after an alter was acknowledged is never refused as "not
// declared" because the entry node had not applied the alter. Red on unfixed next: 25 of 25.
func TestInsertThroughOtherNodeRightAfterAcknowledgedAlter(t *testing.T) {
	rig := newBug1180Rig(t)
	ctx := context.Background()
	const tries = 25
	entries := []string{rig.owner, rig.coordinator}
	failed := 0
	for i := range tries {
		// The wait before the alter is for the previous iteration's copies only; none follows the alter.
		rig.c.AwaitConverged(20 * time.Second)
		field := fmt.Sprintf("En%04dq", i)
		if err := rig.addField(ctx, rig.leader, field); err != nil {
			t.Fatalf("alter %d: %v", i, err)
		}
		attempt, cancel := context.WithTimeout(ctx, 20*time.Second)
		_, err := rig.c.Node(entries[i%2]).Insert(attempt, bug1180DB, rig.bucket, bson.D{{Key: "_id_", Value: fmt.Sprintf("doc%d", i)}, {Key: field, Value: "v"}})
		cancel()
		if err != nil {
			failed++
			t.Errorf("iteration %d through %s: %v", i, entries[i%2], err)
			continue
		}
		// A request answered without an error must also have written the document.
		if _, err := rig.c.Node(entries[i%2]).Get(ctx, bug1180DB, rig.bucket, fmt.Sprintf("doc%d", i)); err != nil {
			t.Errorf("iteration %d: the insert answered and the document is not there: %v", i, err)
		}
	}
	t.Logf("RESULT: %d of %d refused", failed, tries)
}

// bug1186Hold is how a test keeps the entry node behind: apply holds the node's state machine before the
// bump, publish lets it apply the bump and parks it before the version is published.
type bug1186Hold struct {
	hold func(c *harness.Cluster, id string) (release func())
	// appliesBump says the node applies the bump before it parks, so a test can wait for that.
	appliesBump bool
}

var (
	bug1186HoldApply   = bug1186Hold{hold: (*harness.Cluster).HoldApply}
	bug1186HoldPublish = bug1186Hold{hold: (*harness.Cluster).HoldPublish, appliesBump: true}
)

// alterBehindEntry holds node entry with hold, adds field through the leader and, for a publish hold,
// waits until the entry node has applied the bump (its state_seq reached the leader's), so the node is
// exactly in the window between applied and published. release lets it go on.
func (rig bug1180Rig) alterBehindEntry(t *testing.T, hold bug1186Hold, entry, field string) (release func()) {
	t.Helper()
	return rig.alterBehind(t, hold, entry, func() error { return rig.addField(context.Background(), rig.leader, field) })
}

// alterBehind is alterBehindEntry for any alter sent through the leader.
func (rig bug1180Rig) alterBehind(t *testing.T, hold bug1186Hold, entry string, alter func() error) (release func()) {
	t.Helper()
	release = hold.hold(rig.c, entry)
	t.Cleanup(release)
	if err := alter(); err != nil {
		t.Fatalf("alter behind %s: %v", entry, err)
	}
	if hold.appliesBump {
		want := rig.c.AppliedSeq(rig.leaderID)
		rig.c.Await("the entry node applies the bump", 10*time.Second, func() bool { return rig.c.AppliedSeq(entry) >= want })
	}
	return release
}

// bug1186Async runs verb in a goroutine and returns the channel of its error.
func bug1186Async(verb func() error) <-chan error {
	done := make(chan error, 1)
	go func() { done <- verb() }()
	return done
}

// requireBlockedAfterAsk waits until node has made a read-index ask since before (the request began its
// catch-up) and then requires the request not to have finished: it is waiting, not refusing.
func (rig bug1180Rig) requireBlockedAfterAsk(t *testing.T, node *wire.Node, before int64, done <-chan error) {
	t.Helper()
	rig.c.Await("the entry node asks for a read index", 10*time.Second, func() bool { return node.ReadIndexAsks() > before })
	select {
	case err := <-done:
		t.Fatalf("the request finished while the node was held: %v", err)
	default:
	}
}

// TestEntryVerbsThroughLaggingNode (T2): the by-name verbs that have callers, each against an entry node
// whose state machine is held before the bump. The request waits, and succeeds once the node applies.
// [BREAK M2: the wrapper catches up and reuses the old ref]
func TestEntryVerbsThroughLaggingNode(t *testing.T) {
	rig := newBug1180Rig(t)
	ctx := context.Background()
	entry := rig.c.Node(rig.owner)
	verbs := []struct {
		name string
		run  func(field, id string) error
	}{
		{"insert", func(field, id string) error {
			_, err := entry.Insert(ctx, bug1180DB, rig.bucket, bson.D{{Key: "_id_", Value: id}, {Key: field, Value: "v"}})
			return err
		}},
		{"upsert", func(field, id string) error {
			_, err := entry.Upsert(ctx, bug1180DB, rig.bucket, bson.D{{Key: "_id_", Value: id}, {Key: field, Value: "v"}})
			return err
		}},
	}
	for i, verb := range verbs {
		// The previous row released the held node a moment ago; the next alter must not meet it still
		// applying, which the declaration owner refuses as "has not applied the committed schema".
		rig.c.AwaitConverged(20 * time.Second)
		field := fmt.Sprintf("Vb%dq", i)
		release := rig.alterBehindEntry(t, bug1186HoldApply, rig.owner, field)
		before := entry.ReadIndexAsks()
		done := bug1186Async(func() error { return verb.run(field, "doc-"+verb.name) })
		rig.requireBlockedAfterAsk(t, entry, before, done)
		release()
		if err := <-done; err != nil {
			t.Errorf("%s through the held node, after it applied the alter: %v", verb.name, err)
		}
	}
}

// TestCatchUpWaitsForPublish (T3): the entry node has applied the bump and not published it. The write
// waits for the publish and then succeeds; it is never refused as not declared.
// [BREAK M3: 6.1 step 4 removed]
func TestCatchUpWaitsForPublish(t *testing.T) {
	rig := newBug1180Rig(t)
	entry := rig.c.Node(rig.owner)
	release := rig.alterBehindEntry(t, bug1186HoldPublish, rig.owner, "Pubq")
	before := entry.ReadIndexAsks()
	done := bug1186Async(func() error {
		_, err := entry.Insert(context.Background(), bug1180DB, rig.bucket, bson.D{{Key: "_id_", Value: "pub"}, {Key: "Pubq", Value: "v"}})
		return err
	})
	rig.requireBlockedAfterAsk(t, entry, before, done)
	release()
	if err := <-done; err != nil {
		t.Fatalf("the insert after the publish was released: %v", err)
	}
	if _, err := entry.Get(context.Background(), bug1180DB, rig.bucket, "pub"); err != nil {
		t.Errorf("the insert answered and the document is not there: %v", err)
	}
}

// TestCatchUpPublishHeldPastBound (T4): a publish held past the bound answers UNAVAILABLE with the write
// text and the "still publishing" lag, tagged not_applied; never "not declared".
// [BREAK M4: bound-out returns the original refusal; M10: stateBehindRefusal reused]
func TestCatchUpPublishHeldPastBound(t *testing.T) {
	rig := newBug1180Rig(t)
	entry := rig.c.Node(rig.owner)
	rig.alterBehindEntry(t, bug1186HoldPublish, rig.owner, "Heldq")
	_, err := entry.Insert(context.Background(), bug1180DB, rig.bucket, bson.D{{Key: "_id_", Value: "held"}, {Key: "Heldq", Value: "v"}})
	var refusal *cluster.Error
	if !errors.As(err, &refusal) || refusal.Code != cluster.CodeUnavailable {
		t.Fatalf("want UNAVAILABLE, got %v", err)
	}
	for _, want := range []string{rig.owner + " has not caught up with the cluster's committed schema yet", "is still publishing it", bug1180DB + "." + rig.bucket, "Nothing was written"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("the refusal lacks %q: %v", want, err)
		}
	}
	for _, banned := range []string{"is not declared", "alter bucket"} {
		if strings.Contains(err.Error(), banned) {
			t.Errorf("the refusal says %q: %v", banned, err)
		}
	}
	if word, tagged := wire.WriteOutcomeOf(err); !tagged || word != "not_applied" {
		t.Errorf("a refused write is tagged %q (tagged %v), want not_applied", word, tagged)
	}
}

// TestUndeclaredFieldStaysRefused (T5): a field no alter declared is refused with the true text, after
// exactly one read-index ask.
// [BREAK M5: no re-judge after the catch-up]
func TestUndeclaredFieldStaysRefused(t *testing.T) {
	rig := newBug1180Rig(t)
	rig.c.AwaitConverged(10 * time.Second)
	entry := rig.c.Node(rig.coordinator)
	before := entry.ReadIndexAsks()
	_, err := entry.Insert(context.Background(), bug1180DB, rig.bucket, bson.D{{Key: "_id_", Value: "x"}, {Key: "Nopeq", Value: "v"}})
	var refusal *cluster.Error
	if !errors.As(err, &refusal) || refusal.Code != cluster.CodeFieldType || !strings.Contains(err.Error(), `field "Nopeq" is not declared`) {
		t.Fatalf("want the FIELD_TYPE refusal of Nopeq, got %v", err)
	}
	if asks := entry.ReadIndexAsks() - before; asks != 1 {
		t.Errorf("a truly undeclared field cost %d read-index asks, want 1", asks)
	}
}

// TestDeclaredFieldStartsNoRound (T6): requests whose fields are all declared start no read-index round.
// [BREAK M6: a catch-up on every request]
func TestDeclaredFieldStartsNoRound(t *testing.T) {
	rig := newBug1180Rig(t)
	rig.c.AwaitConverged(10 * time.Second)
	entry := rig.c.Node(rig.coordinator)
	ctx := context.Background()
	const requests = 1000
	before := entry.ReadIndexAsks()
	for i := range requests {
		if _, err := entry.Insert(ctx, bug1180DB, rig.bucket, bson.D{{Key: "_id_", Value: fmt.Sprintf("d%d", i)}, {Key: "name", Value: "v"}}); err != nil {
			t.Fatalf("insert %d: %v", i, err)
		}
	}
	if asks := entry.ReadIndexAsks() - before; asks != 0 {
		t.Errorf("%d requests with declared fields started %d read-index asks, want 0", requests, asks)
	}
}

// bug1186Park parks the first read-index ask node makes while armed.
type bug1186Park struct {
	node    atomic.Pointer[string]
	taken   atomic.Bool
	entered chan struct{}
	release chan struct{}
}

func (p *bug1186Park) hook(id string) {
	if node := p.node.Load(); node == nil || *node != id || !p.taken.CompareAndSwap(false, true) {
		return
	}
	close(p.entered)
	<-p.release
}

// TestUndeclaredLoopSharesRounds (T7): 64 concurrent refusals while the first round is parked start at
// least one and at most two rounds.
// [BREAK M7: a private ask per call, around the flight]
func TestUndeclaredLoopSharesRounds(t *testing.T) {
	park := &bug1186Park{entered: make(chan struct{}), release: make(chan struct{})}
	rig := newBug1180RigWith(t, harness.Options{BeforeReadIndexAsk: park.hook})
	rig.c.AwaitConverged(10 * time.Second)
	entry := rig.c.Node(rig.coordinator)
	// A request that declared nothing wrong settles the caches, so the 64 differ only in the round.
	if _, err := entry.Insert(context.Background(), bug1180DB, rig.bucket, bson.D{{Key: "_id_", Value: "warm"}, {Key: "name", Value: "v"}}); err != nil {
		t.Fatalf("warm-up insert: %v", err)
	}
	const callers = 64
	node := rig.coordinator
	park.node.Store(&node)
	before := entry.ReadIndexAsks()
	var started sync.WaitGroup
	results := make(chan error, callers)
	started.Add(callers)
	for i := range callers {
		go func() {
			started.Done()
			_, err := entry.Insert(context.Background(), bug1180DB, rig.bucket, bson.D{{Key: "_id_", Value: fmt.Sprintf("u%d", i)}, {Key: "Nopeq", Value: "v"}})
			results <- err
		}()
	}
	started.Wait()
	<-park.entered
	// Let every caller reach the parked round before it ends; a caller later than that would be a
	// second round, which the bound allows.
	for range 2000 {
		runtime.Gosched()
	}
	close(park.release)
	for range callers {
		if err := <-results; err == nil || !strings.Contains(err.Error(), `field "Nopeq" is not declared`) {
			t.Errorf("want the true refusal, got %v", err)
		}
	}
	if asks := entry.ReadIndexAsks() - before; asks < 1 || asks > 2 {
		t.Errorf("%d concurrent refusals started %d read-index asks, want 1 or 2", callers, asks)
	}
}

// TestCatchUpWithMajorityLost (T9): a node that cannot see a majority answers NO_QUORUM, starts no ask,
// and does not call the field undeclared.
// [BREAK M9: the read-index error replaced by the original refusal]
func TestCatchUpWithMajorityLost(t *testing.T) {
	rig := newBug1180Rig(t)
	rig.c.AwaitConverged(10 * time.Second)
	entry := rig.c.Node(rig.coordinator)
	ctx := context.Background()
	if _, err := entry.Insert(ctx, bug1180DB, rig.bucket, bson.D{{Key: "_id_", Value: "warm"}, {Key: "name", Value: "v"}}); err != nil {
		t.Fatalf("warm-up insert: %v", err)
	}
	rig.c.Pause(rig.coordinator)
	t.Cleanup(rig.c.Heal)
	rig.c.Await("the cut-off node loses its majority", 30*time.Second, entry.QuorumLost)
	before := entry.ReadIndexAsks()
	_, err := entry.Insert(ctx, bug1180DB, rig.bucket, bson.D{{Key: "_id_", Value: "x"}, {Key: "Nopeq", Value: "v"}})
	var refusal *cluster.Error
	if !errors.As(err, &refusal) || refusal.Code != cluster.CodeNoQuorum {
		t.Fatalf("want NO_QUORUM, got %v", err)
	}
	if strings.Contains(err.Error(), "is not declared") {
		t.Errorf("the refusal calls the field undeclared: %v", err)
	}
	if asks := entry.ReadIndexAsks() - before; asks != 0 {
		t.Errorf("a node without a majority started %d read-index asks, want 0", asks)
	}
}

// TestEntryBehindTexts (T10): both lag texts name the node, the bucket and the lag, say nothing was
// done, and quote no alter. [BREAK M10: stateBehindRefusal reused]
func TestEntryBehindTexts(t *testing.T) {
	args := map[string]string{"node": "n2", "lag": "it is at state_seq 4 and the cluster is at 6", "db": "app", "bucket": "users"}
	for cond, nothing := range map[cluster.Condition]string{cluster.CondEntryBehindWrite: "Nothing was written", cluster.CondEntryBehindRead: "Nothing was read"} {
		text := cluster.CodeUnavailable.Text(cond, args)
		for _, want := range []string{"n2 has not caught up", "state_seq 4", "app.users", nothing, "run 'nodes'"} {
			if !strings.Contains(text, want) {
				t.Errorf("text %d lacks %q: %s", cond, want, text)
			}
		}
		if strings.Contains(text, "alter bucket") || strings.Contains(text, "<") {
			t.Errorf("text %d quotes an alter or leaves a placeholder: %s", cond, text)
		}
	}
}

// TestCatchUpTargetIsFixed (T8): the catch-up asks for one read index and waits for that position. A hook
// commits an unrelated schema change on every ask, so a wait that asked again would move its own target
// and ask more than once. [BREAK M8: step 2 asked again after the wait]
func TestCatchUpTargetIsFixed(t *testing.T) {
	var rig bug1180Rig
	var armed atomic.Bool
	var entryID atomic.Pointer[string]
	var commits atomic.Int64
	hook := func(id string) {
		if node := entryID.Load(); node == nil || *node != id || !armed.Load() {
			return
		}
		// A new database commits a state change without reading the held node's declaration slot.
		name := fmt.Sprintf("mv%d", commits.Add(1))
		err := rig.c.ProposeAsLeader(10*time.Second, func(ctx context.Context, leader *wire.Node) error {
			_, err := leader.CreateDatabaseRF(ctx, name, 2)
			return err
		})
		if err != nil {
			t.Errorf("committing an unrelated change in the round: %v", err)
		}
	}
	rig = newBug1180RigWith(t, harness.Options{BeforeReadIndexAsk: hook})
	entry := rig.c.Node(rig.owner)
	release := rig.alterBehindEntry(t, bug1186HoldApply, rig.owner, "Fixq")
	id := rig.owner
	entryID.Store(&id)
	armed.Store(true)
	before := entry.ReadIndexAsks()
	done := bug1186Async(func() error {
		_, err := entry.Insert(context.Background(), bug1180DB, rig.bucket, bson.D{{Key: "_id_", Value: "fixed"}, {Key: "Fixq", Value: "v"}})
		return err
	})
	rig.requireBlockedAfterAsk(t, entry, before, done)
	release()
	if err := <-done; err != nil {
		t.Fatalf("the insert through the node that was held: %v", err)
	}
	armed.Store(false)
	if asks := entry.ReadIndexAsks() - before; asks != 1 {
		t.Errorf("the catch-up made %d read-index asks, want 1 (a fixed target)", asks)
	}
}

// TestUpsertUndeclaredCatchesUp (F1): Node.Upsert's own wrapper, where the owner is not behind. A field
// no alter declared is refused with the true text after exactly one read-index ask, as Insert's is.
// [BREAK X1b: Node.Upsert without withCurrentTable]
func TestUpsertUndeclaredCatchesUp(t *testing.T) {
	rig := newBug1180Rig(t)
	rig.c.AwaitConverged(10 * time.Second)
	entry := rig.c.Node(rig.coordinator)
	before := entry.ReadIndexAsks()
	_, err := entry.Upsert(context.Background(), bug1180DB, rig.bucket, bson.D{{Key: "_id_", Value: "x"}, {Key: "Nopeq", Value: "v"}})
	var refusal *cluster.Error
	if !errors.As(err, &refusal) || refusal.Code != cluster.CodeFieldType || !strings.Contains(err.Error(), `field "Nopeq" is not declared`) {
		t.Fatalf("want the FIELD_TYPE refusal of Nopeq, got %v", err)
	}
	if asks := entry.ReadIndexAsks() - before; asks != 1 {
		t.Errorf("a truly undeclared upsert field cost %d read-index asks, want 1", asks)
	}
}

// TestRetryStampsTheRebuiltVersion (F2): after a catch-up the request is built again, and the declaration
// version it stamps is the new table's, not the old one's. The observer sees two builds: the first from
// the old table, the second from the table the catch-up published.
// [BREAK X2: the retry keeps the old ref.version]
func TestRetryStampsTheRebuiltVersion(t *testing.T) {
	type build struct{ table, stamped int64 }
	var mu sync.Mutex
	var builds []build
	restore := wire.SetStampObserverForTest(func(db string, table, stamped int64) {
		if db == bug1180DB {
			mu.Lock()
			builds = append(builds, build{table, stamped})
			mu.Unlock()
		}
	})
	t.Cleanup(restore)
	rig := newBug1180Rig(t)
	rig.c.AwaitConverged(10 * time.Second)
	entry := rig.c.Node(rig.owner)
	release := rig.alterBehindEntry(t, bug1186HoldApply, rig.owner, "Stampq")
	before := entry.ReadIndexAsks()
	mu.Lock()
	builds = nil
	mu.Unlock()
	done := bug1186Async(func() error {
		_, err := entry.Insert(context.Background(), bug1180DB, rig.bucket, bson.D{{Key: "_id_", Value: "stamp"}, {Key: "Stampq", Value: "v"}})
		return err
	})
	rig.requireBlockedAfterAsk(t, entry, before, done)
	release()
	if err := <-done; err != nil {
		t.Fatalf("insert: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(builds) != 1 {
		// The first build refuses before it stamps, so only the rebuilt request reaches the observer.
		t.Fatalf("want one stamped build (the rebuilt one), got %d: %+v", len(builds), builds)
	}
	if builds[0].stamped != builds[0].table {
		t.Errorf("the request stamps declaration version %d, the table it was built from is %d", builds[0].stamped, builds[0].table)
	}
	if want := entry.PublishedSchemaForTest(rig.dbID); builds[0].stamped != want {
		t.Errorf("the request stamps declaration version %d, the node publishes %d", builds[0].stamped, want)
	}
}
