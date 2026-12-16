package harness_test

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/harness"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
)

// TestAWriteRightAfterCreateBucketIsNeverNotFound is BUG-0845: a client creates a bucket and at
// once writes to it through every node, as a seeder does. The create answered, so a write must
// never be told the bucket is NOT_FOUND. It is run at RF 1 and RF 2.
func TestAWriteRightAfterCreateBucketIsNeverNotFound(t *testing.T) {
	for _, copies := range []int{1, 2} {
		t.Run(fmt.Sprintf("RF%d", copies), func(t *testing.T) {
			c := harness.NewCluster(t, 3, harness.Options{NoDetection: true})
			leaderID := c.AwaitLeader(10 * time.Second)
			c.AwaitConverged(10 * time.Second)
			c.AwaitLeases(30 * time.Second)
			leader := c.Node(leaderID)
			if _, err := leader.CreateDatabaseRF(proofCtx(t), "fresh", copies); err != nil {
				t.Fatalf("creating database: %v", err)
			}
			c.AwaitConverged(10 * time.Second)
			for round := 0; round < 50; round++ {
				bucket := fmt.Sprintf("Bucket%d", round)
				err := proofRetryTransient(c, func() error {
					_, createErr := leader.CreateBucket(proofCtx(t), "fresh", bucket, wire.Field{Name: "name", Type: "string"})
					return createErr
				})
				if err != nil {
					t.Fatalf("round %d: create bucket %s: %v", round, bucket, err)
				}
				for _, id := range c.IDs() {
					err := proofRetryTransient(c, func() error {
						_, insertErr := c.Node(id).Insert(proofCtx(t), "fresh", bucket, bson.D{{Key: "_id_", Value: "d-" + id}, {Key: "name", Value: "x"}})
						return insertErr
					})
					var refusal *cluster.Error
					if errors.As(err, &refusal) && refusal.Code == cluster.CodeNotFound {
						t.Fatalf("round %d: write to %s through %s right after create bucket was refused NOT_FOUND: %v", round, bucket, id, err)
					}
					if err != nil {
						t.Fatalf("round %d: write to %s through %s: %v", round, bucket, id, err)
					}
				}
			}
		})
	}
}
