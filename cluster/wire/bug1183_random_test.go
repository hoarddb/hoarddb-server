package wire_test

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
)

// fieldRefused reports a FIELD_TYPE refusal, the "not declared" answer BUG-1183 is about.
func fieldRefused(err error) bool {
	var refusal *cluster.Error
	return errors.As(err, &refusal) && refusal.Code == cluster.CodeFieldType
}

// transient reports a failure that a restarted member explains: a closed or backed-off connection.
func transient(err error) bool {
	text := err.Error()
	return strings.Contains(text, "did not answer") || strings.Contains(text, "could not reach") || strings.Contains(text, "closed network connection")
}

// BUG-1183 invariant: an insert accepted for a bucket after an acknowledged alter is never refused as
// not declared and never waits for a copy that is refusing it: every member that admits or applies a
// record fetches a declaration at least as new as the record's version. Alters, inserts, reads, lists
// and deletes go through random nodes, and one member restarts in the middle.
func TestBug1183RandomNodesAfterAcknowledgedAlters(t *testing.T) {
	rig := newBug1180Rig(t)
	c, ctx := rig.c, context.Background()
	seed := uint64(time.Now().UnixNano())
	rng := rand.New(rand.NewPCG(seed, seed))
	t.Logf("seed %d", seed)
	const rounds = 30
	pick := func() string { return c.IDs()[rng.IntN(len(c.IDs()))] }
	problems := 0
	report := func(round int, what string, took time.Duration, err error) {
		problems++
		t.Logf("round %d: %s took %s: %v", round, what, took.Round(time.Millisecond), err)
	}
	for round := range rounds {
		if round == rounds/2 {
			victim := rig.owner
			c.Stop(victim)
			c.Restart(victim)
			c.AwaitConverged(60 * time.Second)
			c.AwaitLeases(60 * time.Second)
		}
		c.AwaitConverged(20 * time.Second)
		field := fmt.Sprintf("Rn%04dq", round)
		bug1180Retry(t, c, "altering", func() error {
			_, err := c.Node(pick()).AlterBucket(ctx, bug1180DB, rig.bucket, wire.AlterChange{Add: []wire.FieldEntry{{Name: field, Type: "string"}}})
			return err
		})
		// Every member has applied the bump before the first insert: a member that has not is a
		// propagation lag (BUG-1025), not the stale cache entry this test is about.
		c.AwaitConverged(20 * time.Second)
		for n := range 3 {
			id := fmt.Sprintf("r%d-%d", round, n)
			began, err := time.Now(), error(nil)
			for range 10 {
				began = time.Now()
				attempt, cancel := context.WithTimeout(ctx, 20*time.Second)
				_, err = c.Node(pick()).Insert(attempt, bug1180DB, rig.bucket, bson.D{{Key: "_id_", Value: id}, {Key: field, Value: "v"}})
				cancel()
				if err == nil || fieldRefused(err) || !transient(err) {
					break
				}
				time.Sleep(300 * time.Millisecond)
			}
			if took := time.Since(began); took > 2*time.Second || err != nil {
				report(round, "insert "+id, took, err)
				continue
			}
			began = time.Now()
			if _, err := c.Node(pick()).GetFields(ctx, bug1180DB, rig.bucket, id, []string{field}); fieldRefused(err) {
				report(round, "get "+id, time.Since(began), err)
			}
			began = time.Now()
			if _, err := c.Node(pick()).List(ctx, bug1180DB, rig.bucket, bson.D{{Key: field, Value: "v"}}, 5); fieldRefused(err) {
				report(round, "list "+id, time.Since(began), err)
			}
			if n == 0 {
				began = time.Now()
				var err error
				for range 10 {
					began = time.Now()
					if err = c.Node(pick()).Delete(ctx, bug1180DB, rig.bucket, id); err == nil || fieldRefused(err) || !transient(err) {
						break
					}
					time.Sleep(300 * time.Millisecond)
				}
				if err != nil {
					report(round, "delete "+id, time.Since(began), err)
				}
			}
		}
	}
	if problems > 0 {
		t.Fatalf("%d operations after an acknowledged alter were refused as not declared, failed or waited (seed %d)", problems, seed)
	}
}
