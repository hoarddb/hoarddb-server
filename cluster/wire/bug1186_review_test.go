package wire_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/harness"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
)

// More tests of BUG-1186's ring path: the pause between refusal rounds, a frame over several buckets of
// one database, and the branch for a header ahead of the node.

// bug1186Bucket creates one more bucket { name string } in the rig's database and returns its name.
func (rig bug1180Rig) bug1186Bucket(t *testing.T, name string) string {
	t.Helper()
	bug1180Retry(t, rig.c, "creating bucket "+name, func() error {
		_, err := rig.leader.CreateBucket(context.Background(), bug1180DB, name, wire.Field{Name: "name", Type: "string"})
		return err
	})
	return name
}

func (f *bug1186Front) describeBucket(t *testing.T, node, bucket string) wire.RingAdminReply {
	t.Helper()
	header, err := f.admin(context.Background(), node, wire.RingAdminRequest{Cmd: wire.AdminDescribeBucket, Database: bug1180DB, Bucket: bucket})
	if err != nil {
		t.Fatalf("describe %s through %s: %v", bucket, node, err)
	}
	return header
}

// TestDescribeUnderRefusalLoopIsNotPaced: the pause that spaces the rounds of refusals is the
// refusing callers' own. A describe on the same node, while four clients loop on a header version no
// declaration has, must not wait for it: its round is a describe's, one internal round trip. Red
// before the fix: the pause ran inside the shared read-index flight, so a describe that joined a
// refusal's round waited out the spacing (median near two spacings). [BREAK: the pause taken inside
// the flight every caller shares]
func TestDescribeUnderRefusalLoopIsNotPaced(t *testing.T) {
	rig := newBug1180Rig(t)
	rig.c.AwaitConverged(10 * time.Second)
	front := newBug1186Front(t, rig)
	forged := front.mustDescribe(t, rig.coordinator)
	forged.DeclVersion += 1000
	ctx, stop := context.WithCancel(context.Background())
	var loops sync.WaitGroup
	var refusals atomic.Int64
	for worker := range 4 {
		loops.Add(1)
		go func() {
			defer loops.Done()
			for i := 0; ctx.Err() == nil; i++ {
				if _, err := front.keyed(ctx, rig.coordinator, wire.RingKeyedRequest{Op: bug1186Insert(t, forged, fmt.Sprintf("w%d-%d", worker, i), "name")}); err != nil {
					refusals.Add(1)
				}
			}
		}()
	}
	defer func() {
		stop()
		loops.Wait()
	}()
	rig.c.Await("the refusal loop runs", 10*time.Second, func() bool { return refusals.Load() >= 8 })
	took := make([]time.Duration, 60)
	for i := range took {
		began := time.Now()
		front.mustDescribe(t, rig.coordinator)
		took[i] = time.Since(began)
	}
	slices.Sort(took)
	median := took[len(took)/2]
	t.Logf("describe under %d refusals: median %v, slowest %v", refusals.Load(), median, took[len(took)-1])
	if median >= bug1186Spacing {
		t.Errorf("a describe on a node whose clients loop on refusals took a median of %v, want well under the refusals' spacing of %v: the describe paid the refusals' pause", median, bug1186Spacing)
	}
}

// TestFrameOverBucketsWaitsOnceForOneDatabase: a frame whose operations name four buckets of one
// database, each under a header ahead of the node, on a node whose read index does not answer. One
// catch-up per frame and database, so the frame waits the bound once, and every operation is refused
// with its own bucket's name. Red before the fix: the failure was remembered per bucket and the frame
// waited the bound four times. [BREAK: the failure remembered per bucket; BREAK: the failure not
// remembered at all]
func TestFrameOverBucketsWaitsOnceForOneDatabase(t *testing.T) {
	park := &bug1186Park{entered: make(chan struct{}), release: make(chan struct{})}
	rig := newBug1180RigWith(t, harness.Options{BeforeReadIndexAsk: park.hook})
	t.Cleanup(func() { close(park.release) })
	buckets := []string{rig.bucket, rig.bug1186Bucket(t, "f2b"), rig.bug1186Bucket(t, "f2c"), rig.bug1186Bucket(t, "f2d")}
	rig.c.AwaitConverged(10 * time.Second)
	front := newBug1186Front(t, rig)
	ops := make([]cluster.Op, len(buckets))
	for i, bucket := range buckets {
		forged := front.describeBucket(t, rig.coordinator, bucket)
		forged.DeclVersion += 1000
		ops[i] = bug1186Insert(t, forged, fmt.Sprintf("doc%d", i), "name")
	}
	node := rig.coordinator
	park.node.Store(&node)
	began := time.Now()
	reply, err := front.batch(context.Background(), rig.coordinator, ops)
	elapsed := time.Since(began)
	if err != nil {
		t.Fatalf("the frame: %v", err)
	}
	if len(reply.Answers) != len(ops) {
		t.Fatalf("%d answers for %d operations", len(reply.Answers), len(ops))
	}
	for i, answer := range reply.Answers {
		if answer.Error == nil || answer.Error.Code != cluster.CodeUnavailable {
			t.Errorf("operation %d: want UNAVAILABLE, got %+v", i, answer.Error)
			continue
		}
		if want := bug1180DB + "." + buckets[i]; !strings.Contains(answer.Error.Message, want) {
			t.Errorf("operation %d: the refusal does not name its own bucket %s: %s", i, want, answer.Error.Message)
		}
	}
	// The catch-up bound is 2 s; four of them would be 8 s.
	if elapsed > 3500*time.Millisecond {
		t.Errorf("a frame over %d buckets of one database took %v on a node that cannot catch up, want one catch-up bound (about 2s)", len(buckets), elapsed)
	}
}

// TestEpochIsCheckedAgainAfterCatchUp: the catch-up of a header ahead applies membership and
// placement changes too. A request whose epoch was this node's before the catch-up and is behind the
// cluster's after it is refused STALE_EPOCH, as it would have been on a node that was level. [BREAK:
// the epoch not checked again after the catch-up]
func TestEpochIsCheckedAgainAfterCatchUp(t *testing.T) {
	rig := newBug1186RigDeclaredOnLeader(t)
	rig.c.AwaitConverged(10 * time.Second)
	front := newBug1186Front(t, rig)
	entry := rig.c.Node(rig.owner)
	// The held node must know the bucket by its id before the third member is killed: a node that does
	// not asks the member that stores the id's name, which can be the killed one, and the held node
	// cannot learn that it is down. The request under test would then be refused before any catch-up,
	// for a reason this test is not about. One read through the node fills its id table.
	warm := bug1186Get(t, front.mustDescribe(t, rig.owner), "warm")
	if _, err := front.keyed(context.Background(), rig.owner, wire.RingKeyedRequest{Read: &warm}); err != nil {
		var refused *bug1186Refused
		if !errors.As(err, &refused) || refused.Code != cluster.CodeNotFound {
			t.Fatalf("the read that fills %s's bucket id table: %v", rig.owner, err)
		}
	}
	release := rig.alterBehindEntry(t, bug1186HoldApply, rig.owner, "Textq")
	// The declaration is stored on the leader, which stays up: had it been on the member killed below, its
	// new owner would refuse to vouch for it until it proved its copy current (BUG-1177), and the request
	// would be refused UNAVAILABLE before its epoch was judged.
	header := front.mustDescribe(t, rig.leaderID)
	sent := uint64(entry.State().Epoch)
	// The third member is declared down, which moves the epoch; the held node does not apply it.
	rig.c.Kill(rig.coordinator)
	rig.c.Await("the leader moves the epoch past the held node's", 60*time.Second, func() bool { return uint64(rig.leader.State().Epoch) > sent })
	if held := uint64(entry.State().Epoch); held != sent {
		t.Fatalf("the held node applied epoch %d: the test did not keep it behind", held)
	}
	before := entry.ReadIndexAsks()
	done := bug1186Async(func() error {
		_, err := front.keyed(context.Background(), rig.owner, wire.RingKeyedRequest{
			Prologue: wire.RingPrologue{Epoch: sent}, Op: bug1186Insert(t, header, "epoch", "Textq")})
		return err
	})
	requireWaitsForNode(t, entry, before, done)
	release()
	requireRefusal(t, "a write whose epoch fell behind during the catch-up", <-done, cluster.CodeStaleEpoch)
}

// TestOtherBucketOfCaughtUpDatabaseResolvesAgain: a frame reads bucket B under the header the held node
// has, then bucket A under a header ahead (the catch-up), then B under its own header ahead. The third
// read is judged by B's table after the catch-up; it is not told its header is "newer than any the
// cluster has committed", which is false: the frame's memo held B from before the catch-up. [BREAK: the
// frame keeps what it resolved before the catch-up]
func TestOtherBucketOfCaughtUpDatabaseResolvesAgain(t *testing.T) {
	rig := newBug1180Rig(t)
	// The held node is the coordinator: an alter needs the owner of the bucket's declaration, so the
	// second bucket is one whose declaration the coordinator does not own either.
	held := rig.coordinator
	other := ""
	for i := 0; other == ""; i++ {
		name := fmt.Sprintf("f3c%d", i)
		slot, err := wire.PlacementOf(bug1180DB, "_buckets", name)
		if err != nil {
			t.Fatal(err)
		}
		if owner, ok := rig.leader.OwnerOfSlot(slot, rig.dbID); ok && owner != held {
			other = rig.bug1186Bucket(t, name)
		}
	}
	rig.c.AwaitConverged(10 * time.Second)
	front := newBug1186Front(t, rig)
	entry := rig.c.Node(held)
	oldOther := front.describeBucket(t, held, other)
	release := rig.alterBehind(t, bug1186HoldApply, held, func() error {
		if err := rig.addField(context.Background(), rig.leader, "Textq"); err != nil {
			return err
		}
		_, err := rig.leader.AlterBucket(context.Background(), bug1180DB, other, wire.AlterChange{Add: []wire.FieldEntry{{Name: "Textq", Type: "string"}}})
		return err
	})
	newOwn, newOther := front.mustDescribe(t, rig.leaderID), front.describeBucket(t, rig.leaderID, other)
	if newOther.DeclVersion <= oldOther.DeclVersion {
		t.Fatalf("the alter did not move %s's declaration version (%d, was %d)", other, newOther.DeclVersion, oldOther.DeclVersion)
	}
	reads := []wire.RingRead{bug1186Get(t, oldOther, "k0"), bug1186Get(t, newOwn, "k1"), bug1186Get(t, newOther, "k2")}
	before := entry.ReadIndexAsks()
	var reply wire.RingReply
	done := bug1186Async(func() (err error) {
		reply, err = front.getMany(context.Background(), held, reads)
		return err
	})
	requireWaitsForNode(t, entry, before, done)
	release()
	if err := <-done; err != nil {
		t.Fatalf("the frame: %v", err)
	}
	for i, answer := range reply.Answers {
		if answer.Error != nil && answer.Error.Code != cluster.CodeNotFound {
			t.Errorf("read %d: %s: %s", i, answer.Error.Code, answer.Error.Message)
		}
	}
}

// TestReadWhoseCatchUpFailsSaysNothingWasRead: a read under a header ahead of a node that cannot catch
// up is refused as a read: "Nothing was read", with no write outcome. [BREAK: every header-ahead
// refusal worded as a write's]
func TestReadWhoseCatchUpFailsSaysNothingWasRead(t *testing.T) {
	park := &bug1186Park{entered: make(chan struct{}), release: make(chan struct{})}
	rig := newBug1180RigWith(t, harness.Options{BeforeReadIndexAsk: park.hook})
	t.Cleanup(func() { close(park.release) })
	rig.c.AwaitConverged(10 * time.Second)
	front := newBug1186Front(t, rig)
	forged := front.mustDescribe(t, rig.coordinator)
	forged.DeclVersion += 1000
	node := rig.coordinator
	park.node.Store(&node)
	read := bug1186Get(t, forged, "k")
	_, err := front.keyed(context.Background(), rig.coordinator, wire.RingKeyedRequest{Read: &read})
	requireRefusal(t, "a read whose catch-up got no read index", err, cluster.CodeUnavailable, "Nothing was read")
	var refused *bug1186Refused
	if errors.As(err, &refused) && (refused.WriteOutcome != "" || strings.Contains(refused.Message, "Nothing was written")) {
		t.Errorf("a read is refused as a write (outcome %q): %s", refused.WriteOutcome, refused.Message)
	}
}
