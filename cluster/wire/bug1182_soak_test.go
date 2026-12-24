package wire_test

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster/harness"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
)

// BUG-1182 soak: alters of unrelated buckets, one bucket per database, run in parallel through all
// members. Invariant: none is refused as "has not applied" because of the others' schema changes.
// 32 workers x 15 alters; NO_QUORUM from harness overload is counted and ignored.
func TestBug1182ParallelUnrelatedAltersAreNotRefusedAsBehind(t *testing.T) {
	if testing.Short() {
		t.Skip("soak")
	}
	const workers, alters = 32, 15
	c := harness.NewCluster(t, 3, harness.Options{JoinerActivation: true, WCTimeout: 5 * time.Second})
	ctx := context.Background()
	leader := c.Node(c.AwaitLeader(10 * time.Second))
	ids := c.IDs()
	for w := range workers {
		db := fmt.Sprintf("soak%d", w)
		bug1180Retry(t, c, "creating the database", func() error { _, err := leader.CreateDatabaseRF(ctx, db, 2); return err })
	}
	c.AwaitConverged(30 * time.Second)
	for w := range workers {
		db := fmt.Sprintf("soak%d", w)
		bug1180Retry(t, c, "creating the bucket", func() error {
			_, err := leader.CreateBucket(ctx, db, "b", wire.Field{Name: "name", Type: "string"})
			return err
		})
	}
	c.AwaitLeases(30 * time.Second)
	var behind, other, ok atomic.Int64
	var wg sync.WaitGroup
	for w := range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			db := fmt.Sprintf("soak%d", w)
			for i := range alters {
				node := c.Node(ids[(w+i)%len(ids)])
				_, err := node.AlterBucket(ctx, db, "b", wire.AlterChange{Add: []wire.FieldEntry{{Name: fmt.Sprintf("f%d", i), Type: "string"}}})
				switch {
				case err == nil:
					ok.Add(1)
				case strings.Contains(err.Error(), "has not applied"):
					behind.Add(1)
				default:
					other.Add(1)
				}
			}
		}()
	}
	wg.Wait()
	t.Logf("alters ok %d, refused as behind %d, other refusals %d (of %d)", ok.Load(), behind.Load(), other.Load(), workers*alters)
	if behind.Load() != 0 {
		t.Fatalf("%d of %d alters were refused as 'has not applied' by commits of other buckets", behind.Load(), workers*alters)
	}
}
