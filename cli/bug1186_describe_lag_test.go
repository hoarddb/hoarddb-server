package cli

import (
	"context"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-go/ring"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
)

// bumpHold parks one node's apply of schema bumps while it is armed (BUG-1186): the node has not applied
// an alter the cluster acknowledged, which is the lag a describe through it must not hand out.
type bumpHold struct {
	mu      sync.Mutex
	node    string
	release chan struct{}
	parked  int
}

func newBumpHold(t *testing.T) *bumpHold {
	t.Helper()
	hold := &bumpHold{}
	wire.HoldAppliesForTest(func(id string, kind byte) {
		if kind != cluster.CommandBumpSchema {
			return
		}
		hold.mu.Lock()
		release := hold.release
		if hold.node != id || release == nil {
			hold.mu.Unlock()
			return
		}
		hold.parked++
		hold.mu.Unlock()
		<-release
	})
	t.Cleanup(func() {
		hold.free()
		wire.HoldAppliesForTest(nil)
	})
	return hold
}

func (h *bumpHold) arm(node string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.node, h.release, h.parked = node, make(chan struct{}), 0
}

func (h *bumpHold) free() {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.release != nil {
		close(h.release)
		h.release = nil
	}
}

func (h *bumpHold) awaitParked(t *testing.T) {
	t.Helper()
	for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(time.Millisecond) {
		h.mu.Lock()
		parked := h.parked
		h.mu.Unlock()
		if parked > 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("the held node never reached the alter's schema bump: the test did not make it lag")
		}
	}
}

// TestCLIDescribeConsumersThroughLaggingNode (BUG-1186 dispatch 2, the two CLI rows of R6): the CLI
// judges two things against a describe, the typo check of an alter that only drops and the ingest's
// undeclared-field refusal. Through a node that has not applied an acknowledged alter, both judged by
// the table from before it and refused a field the cluster had declared. Each row holds node-b at the
// alter's bump, runs the command through node-b, lets the node go a moment later and expects the
// command to have waited and succeeded.
func TestCLIDescribeConsumersThroughLaggingNode(t *testing.T) {
	hold := newBumpHold(t)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	members := ringRouteCluster(t, ctx, nil)
	atLeader := ringAPIAt(t, members[0].driver, "root", "live-test-password")
	behind := members[1]
	// Registered after the cluster, so it runs before the members stop: a parked apply cannot stop.
	t.Cleanup(hold.free)

	// through runs command while behind is held at the alter that adds field, and frees the node once
	// the command has had time to answer from the old table.
	through := func(t *testing.T, field string, command func() error) error {
		t.Helper()
		hold.arm(behind.id)
		if _, err := atLeader.AlterBucket(ctx, "app", "Item", ring.AlterChange{Add: []ring.FieldDecl{{Name: field, Type: "string"}}}); err != nil {
			t.Fatalf("alter at %s: %v", members[0].id, err)
		}
		hold.awaitParked(t)
		done := make(chan error, 1)
		go func() { done <- command() }()
		select {
		case err := <-done:
			hold.free()
			t.Fatalf("the command through %s answered while the node was behind the acknowledged alter, without waiting for it: %v", behind.id, err)
		case <-time.After(300 * time.Millisecond):
		}
		hold.free()
		return <-done
	}

	t.Run("drop pre-check", func(t *testing.T) {
		session := NewRingSession(ringAPIAt(t, behind.driver, "root", "live-test-password"))
		err := through(t, "Extra", func() error {
			_, err := session.Execute(ctx, "alter bucket Item in app { drop Extra }")
			return err
		})
		if err != nil {
			t.Fatalf("dropping the field an acknowledged alter added, through %s: %v", behind.id, err)
		}
	})
	t.Run("ingest", func(t *testing.T) {
		// The ingest refuses an undeclared field by the declaration its target reads
		// (ringClientTarget.DescribeBucket, then fitExistingBucket). The target is called on a session
		// dialled before the hold, because the ingest command spends longer starting and logging in
		// than the node is held, which would hide a describe that did not wait.
		client, err := ring.Dial(ctx, ring.Options{Addr: behind.driver, User: "root", Password: "live-test-password", Insecure: true})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = client.Close() }()
		var read ring.BucketInfo
		err = through(t, "Note", func() error {
			info, _, err := (ringClientTarget{client}).DescribeBucket(ctx, "app", "Item")
			read = info
			return err
		})
		if err != nil {
			t.Fatalf("the ingest's describe through %s: %v", behind.id, err)
		}
		if !slices.ContainsFunc(read.Fields, func(field ring.FieldInfo) bool { return field.Name == "Note" }) {
			t.Fatalf("the declaration the ingest read through %s lacks the field an acknowledged alter added, so the ingest refuses it as undeclared: %+v", behind.id, read.Fields)
		}
		// The whole command, through the same node, now that the node has the alter.
		input := writeBSONFile(t, "items.bson", bson.D{{Key: "_id", Value: "ingested"}, {Key: "Note", Value: "kept"}})
		if code, stdout, stderr := ingestOnHost(t, behind.driver, input, "--into", "app.Item"); code != ExitOK {
			t.Fatalf("ingesting the new field through %s: exit %d\n%s%s", behind.id, code, stdout, stderr)
		}
	})
}
