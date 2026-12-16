package server

import (
	"context"
	"os"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-go/ring"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
)

// BUG-1186 on the path a real client takes: three server nodes, the Go driver, a schema change
// acknowledged at the leader and a request through a follower that has not applied it yet.

const (
	lagDB     = "lagapp"
	lagBucket = "Users"
)

// schemaLag keeps one member behind an acknowledged schema change until the test releases it, in one of
// the two ways a member is behind: its apply of the bump is held (wire.HoldAppliesForTest), or it applies
// the bump and its publish of the new version is held (wire.HoldPublishesForTest). Both gates are set
// before the members open, since a node keeps the gates it opened with, so the tests that use it cannot
// run in parallel.
type schemaLag struct {
	mu      sync.Mutex
	node    string
	publish bool
	release chan struct{}
	held    int
}

func newSchemaLag(t *testing.T) *schemaLag {
	t.Helper()
	lag := &schemaLag{}
	wire.HoldAppliesForTest(func(id string, kind byte) {
		if kind == cluster.CommandBumpSchema {
			lag.park(id, false)
		}
	})
	wire.HoldPublishesForTest(func(id string, _ uint64, _ int64) { lag.park(id, true) })
	t.Cleanup(func() {
		lag.free()
		wire.HoldAppliesForTest(nil)
		wire.HoldPublishesForTest(nil)
	})
	return lag
}

// park blocks the calling state machine while the lag holds node id at this step.
func (l *schemaLag) park(id string, publish bool) {
	l.mu.Lock()
	parked := l.release
	if l.node != id || l.publish != publish || parked == nil {
		l.mu.Unlock()
		return
	}
	l.held++
	l.mu.Unlock()
	<-parked
}

// hold parks node's next schema bumps, before the apply or before the publish; free lets them go.
func (l *schemaLag) hold(node string, publish bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.node, l.publish, l.release = node, publish, make(chan struct{})
}

func (l *schemaLag) free() {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.release != nil {
		close(l.release)
		l.release = nil
	}
}

func (l *schemaLag) bumpsHeld() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.held
}

// lagFront is three members with a bucket, a session at the leader and one at a follower.
type lagFront struct {
	tr               *trio
	leader, follower string
	atLeader         *ring.Client
	atFollower       *ring.Client
}

// newLagFront starts the members, creates lagDB.lagBucket { Name string } through the leader and waits
// until a write through the follower succeeds, so the follower's session holds the bucket's header.
func newLagFront(t *testing.T) lagFront {
	t.Helper()
	tr, _ := threeMembers(t, 0)
	front := lagFront{tr: tr, leader: tr.leader(30 * time.Second), follower: "node-b"}
	if front.leader == front.follower {
		front.follower = "node-c"
	}
	front.atLeader = tr.login(front.leader, "root", rootTestPassword, 30*time.Second)
	front.atFollower = tr.login(front.follower, "root", rootTestPassword, 30*time.Second)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	if _, err := front.atLeader.CreateDatabase(ctx, lagDB, 2); err != nil {
		t.Fatalf("create database: %v", err)
	}
	if _, err := front.atLeader.CreateBucket(ctx, lagDB, lagBucket, []ring.FieldDecl{{Name: "Name", Type: "string"}}); err != nil {
		t.Fatalf("create bucket: %v", err)
	}
	var last error
	for deadline := time.Now().Add(30 * time.Second); time.Now().Before(deadline); time.Sleep(50 * time.Millisecond) {
		if _, last = front.atFollower.Bucket(lagDB, lagBucket).Upsert(ctx, "warm", ring.Doc{"Name": "w"}); last == nil {
			return front
		}
	}
	t.Fatalf("no write through %s succeeded after the bucket was created: %v", front.follower, last)
	return front
}

// TestRingClientWriteThroughLaggingNode (R1): a driver session at a follower holds the bucket's header
// from before an alter. The alter is acknowledged at the leader while the follower's apply of the bump is
// held, or the follower has applied it and not published it; the session then writes the new field
// through the follower. The invariant (I-1): the write is
// never refused as an undeclared field because the node that answered describe had not applied the
// alter. The driver describes once, the describe waits for the follower, and the write succeeds.
// Red on unfixed next: FIELD_TYPE "declares no field Email", raised by the driver from the stale header.
// [BREAK M12: the catch-up removed from describe]
func TestRingClientWriteThroughLaggingNode(t *testing.T) {
	for _, row := range []struct {
		name    string
		publish bool
	}{{"bump not applied", false}, {"bump applied and not published", true}} {
		t.Run(row.name, func(t *testing.T) {
			lag := newSchemaLag(t)
			front := newLagFront(t)
			// Registered after the members' own cleanup, so it runs first: a member that is held cannot stop.
			t.Cleanup(lag.free)
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			node := front.tr.qs(front.follower).ringNode
			lag.hold(front.follower, row.publish)
			if _, err := front.atLeader.AlterBucket(ctx, lagDB, lagBucket, ring.AlterChange{Add: []ring.FieldDecl{{Name: "Email", Type: "string"}}}); err != nil {
				t.Fatalf("alter at the leader %s: %v", front.leader, err)
			}
			// The follower is now parked at the alter's bump: the write below cannot find it caught up by chance.
			for deadline := time.Now().Add(20 * time.Second); lag.bumpsHeld() != 1; time.Sleep(time.Millisecond) {
				if time.Now().After(deadline) {
					t.Fatalf("%s held %d schema bumps after the alter, want 1: the test did not reach a lagging follower", front.follower, lag.bumpsHeld())
				}
			}
			before := node.ReadIndexAsks()
			done := make(chan error, 1)
			go func() {
				_, err := front.atFollower.Bucket(lagDB, lagBucket).Insert(ctx, "ada", ring.Doc{"Email": "ada@example.org"})
				done <- err
			}()
			for deadline := time.Now().Add(20 * time.Second); node.ReadIndexAsks() <= before; {
				select {
				case err := <-done:
					t.Fatalf("the write through %s, which is behind the alter acknowledged at %s, was answered with no ask for the cluster's position: %v", front.follower, front.leader, err)
				case <-time.After(time.Millisecond):
				}
				if time.Now().After(deadline) {
					t.Fatal("the write neither answered nor started a read-index ask in 20s")
				}
			}
			select {
			case err := <-done:
				t.Fatalf("the write through %s finished while the node was held: %v", front.follower, err)
			default:
			}
			lag.free()
			if err := <-done; err != nil {
				t.Fatalf("the write of the new field through %s after it caught up: %v", front.follower, err)
			}
			doc, err := front.atLeader.Bucket(lagDB, lagBucket).Get(ctx, "ada")
			if err != nil {
				t.Fatalf("reading the document back: %v", err)
			}
			if email, ok := doc.Lookup("Email").StringValueOK(); !ok || email != "ada@example.org" {
				t.Errorf("the document holds Email %q (%v), want the value written: %s", email, ok, doc)
			}
		})
	}
}

// TestDescribeLatencyOnThreeNodes (R7) is a measurement, not a gate: it runs only with
// HOARDDB_BUG1186_MEASURE=1. It prints the latency of 1,000 describes sent one after another to a
// follower and to the leader, and of 64 sent together to the follower, with the read-index asks each
// started, against the bar BUG-1186 set for a describe's added cost: at most 2 ms added to the serial p50,
// and at most 4 rounds for the 64.
func TestDescribeLatencyOnThreeNodes(t *testing.T) {
	if os.Getenv("HOARDDB_BUG1186_MEASURE") != "1" {
		t.Skip("a measurement: set HOARDDB_BUG1186_MEASURE=1 to run it")
	}
	front := newLagFront(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	quantiles := func(took []time.Duration) (p50, p99 time.Duration) {
		slices.Sort(took)
		return took[len(took)/2], took[len(took)*99/100]
	}
	for _, target := range []struct {
		role   string
		id     string
		client *ring.Client
	}{{"follower", front.follower, front.atFollower}, {"leader", front.leader, front.atLeader}} {
		node := front.tr.qs(target.id).ringNode
		const serial = 1000
		took := make([]time.Duration, serial)
		before := node.ReadIndexAsks()
		for i := range took {
			began := time.Now()
			if _, err := target.client.DescribeBucket(ctx, lagDB, lagBucket); err != nil {
				t.Fatalf("describe %d at the %s: %v", i, target.role, err)
			}
			took[i] = time.Since(began)
		}
		p50, p99 := quantiles(took)
		t.Logf("MEASURE serial describe at the %s: n=%d p50=%v p99=%v read-index asks=%d", target.role, serial, p50, p99, node.ReadIndexAsks()-before)
	}
	const together = 64
	client, err := ring.Dial(ctx, ring.Options{Addr: front.tr.nodes[front.follower].driver, User: "root", Password: rootTestPassword, Insecure: true, PoolSize: 48})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = client.Close() }()
	node := front.tr.qs(front.follower).ringNode
	for round := range 5 {
		took := make([]time.Duration, together)
		start := make(chan struct{})
		var wg sync.WaitGroup
		before := node.ReadIndexAsks()
		for i := range took {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				began := time.Now()
				if _, err := client.DescribeBucket(ctx, lagDB, lagBucket); err != nil {
					t.Errorf("concurrent describe %d: %v", i, err)
				}
				took[i] = time.Since(began)
			}()
		}
		close(start)
		wg.Wait()
		p50, p99 := quantiles(took)
		t.Logf("MEASURE %d describes together at the follower, run %d: p50=%v p99=%v read-index asks=%d", together, round, p50, p99, node.ReadIndexAsks()-before)
	}
}
