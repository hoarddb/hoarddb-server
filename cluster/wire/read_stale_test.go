package wire_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/harness"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
)

// TestAStaleReadsFlipChangesWhereAReadIsAnswered (BUG-0951): on a three-node cluster at RF 3,
// a keyed get with no local flag at a copy is answered by the owner; once SetBoolSetting commits
// stale_reads on, the same get at the copy is answered by the copy (served local); once it commits it
// off again, the owner answers. The setting is the only thing that changes between the reads.
func TestAStaleReadsFlipChangesWhereAReadIsAnswered(t *testing.T) {
	const db, bucket, id = "app", "User", "ada"
	c := harness.NewCluster(t, 3, harness.Options{})
	leader := c.Node(c.AwaitLeader(10 * time.Second))
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	if _, err := leader.CreateDatabaseRF(ctx, db, 3); err != nil {
		t.Fatal(err)
	}
	c.AwaitConverged(10 * time.Second)
	if _, err := leader.CreateBucket(ctx, db, bucket, wire.Field{Name: "Name", Type: "string"}); err != nil {
		t.Fatal(err)
	}
	c.AwaitLeases(15 * time.Second)
	owner, _, err := leader.Owner(ctx, db, bucket, id)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.Node(owner).Insert(ctx, db, bucket, bson.D{{Key: "_id_", Value: id}, {Key: "Name", Value: "Ada"}}); err != nil {
		t.Fatalf("inserting %s through its owner %s: %v", id, owner, err)
	}
	var reader string
	for _, member := range c.IDs() {
		if member != owner {
			reader = member
			break
		}
	}
	// served reads id at the copy, with no local flag, until it is answered as want or 5 s pass, and
	// returns where the last answer came from. A refusal while the cluster settles is asked again.
	served := func(want string) string {
		t.Helper()
		var last string
		for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(100 * time.Millisecond) {
			doc, err := c.Node(reader).Get(ctx, db, bucket, id)
			var coded *cluster.Error
			if err != nil && errors.As(err, &coded) && (coded.Code == cluster.CodeUnavailable || coded.Code == cluster.CodeNoQuorum || coded.Code == cluster.CodeLeaseLapsed) {
				continue
			}
			if err != nil {
				t.Fatalf("get of %s at the copy %s: %v", id, reader, err)
			}
			if last = doc.Served; last == want {
				return last
			}
		}
		return last
	}
	if got := served("owner"); got != "owner" {
		t.Fatalf("with stale_reads off a get at the copy %s was served %q, want owner", reader, got)
	}
	flip := func(on bool) {
		t.Helper()
		if err := boolSetterOf(t, leader).SetBoolSetting(ctx, "stale_reads", on); err != nil {
			t.Fatalf("committing stale_reads %v: %v", on, err)
		}
		awaitStaleReads(t, c, on)
	}
	flip(true)
	if got := served("local"); got != "local" {
		t.Fatalf("with stale_reads on a get at the ready copy %s was served %q, want local", reader, got)
	}
	flip(false)
	if got := served("owner"); got != "owner" {
		t.Fatalf("with stale_reads off again a get at the copy %s was served %q, want owner", reader, got)
	}
}
