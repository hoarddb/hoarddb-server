package wire

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"
)

// TestReadersNeverGoBackwardsUnderWriters: writers increment a counter of each document while
// readers read it, unprojected and projected, through a node with a cache. Per reader the value
// never decreases, and it is never below what the writer had acknowledged before the read began.
// A stress test, never the witness of one guard (build doc, S6): it catches what the guards'
// own tests would miss between them.
func TestReadersNeverGoBackwardsUnderWriters(t *testing.T) {
	const (
		documents      = 6
		readersPerDoc  = 3
		stressDuration = 1500 * time.Millisecond
	)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	node := openCachedCounterNode(t)
	acked := make([]atomic.Int64, documents)
	for i := range documents {
		if _, err := node.Insert(ctx, u30iDB, "Counter", bson.D{{Key: "_id_", Value: counterID(i)}, {Key: "Age", Value: int32(0)}}); err != nil {
			t.Fatalf("inserting %s: %v", counterID(i), err)
		}
	}
	var workers sync.WaitGroup
	stop := make(chan struct{})
	failures := make(chan string, documents*(readersPerDoc+1))
	for i := range documents {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				_, err := node.Update(ctx, UpdateRequest{Database: u30iDB, Bucket: "Counter", ID: counterID(i), Inc: bson.D{{Key: "Age", Value: int32(1)}}})
				if err != nil {
					failures <- fmt.Sprintf("writer of %s: %v", counterID(i), err)
					return
				}
				acked[i].Add(1)
			}
		}()
		for reader := range readersPerDoc {
			workers.Add(1)
			go func() {
				defer workers.Done()
				var last int64
				for read := 0; ; read++ {
					select {
					case <-stop:
						return
					default:
					}
					floor := acked[i].Load()
					got, err := readCounter(ctx, node, counterID(i), read%2 == 0)
					if err != nil {
						failures <- fmt.Sprintf("reader %d of %s: %v", reader, counterID(i), err)
						return
					}
					if got < last {
						failures <- fmt.Sprintf("reader %d of %s went backwards: read %d after %d", reader, counterID(i), got, last)
						return
					}
					if got < floor {
						failures <- fmt.Sprintf("reader %d of %s read %d, below the %d the writer had acknowledged before the read began", reader, counterID(i), got, floor)
						return
					}
					last = got
				}
			}()
		}
	}
	time.Sleep(stressDuration)
	close(stop)
	workers.Wait()
	close(failures)
	for failure := range failures {
		t.Error(failure)
	}
	if stats, _ := node.DocumentCacheStats(); stats.Hits == 0 || stats.Invalidations == 0 {
		t.Errorf("the stress run saw %+v: it never raced a hit against a write", stats)
	}
}

func counterID(i int) string { return fmt.Sprintf("counter-%d", i) }

// openCachedCounterNode is a node with an 8 MB document cache and bucket Counter { Age int }.
func openCachedCounterNode(t *testing.T) *Node {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	node, err := OpenNode(ctx, vouchedTestConfig(t, NodeConfig{Dir: t.TempDir(), DocumentCacheMB: 8}))
	if err != nil {
		t.Fatalf("opening the node: %v", err)
	}
	t.Cleanup(func() {
		if err := node.Close(); err != nil {
			t.Errorf("closing the node: %v", err)
		}
	})
	if _, err := node.CreateDatabase(ctx, u30iDB); err != nil {
		t.Fatal(err)
	}
	if _, err := node.CreateBucket(ctx, u30iDB, "Counter", Field{Name: "Age", Type: "int"}); err != nil {
		t.Fatal(err)
	}
	return node
}

// readCounter reads Age of a Counter document, unprojected or through a projection.
func readCounter(ctx context.Context, node *Node, id string, projected bool) (int64, error) {
	var doc Document
	var err error
	if projected {
		doc, err = node.GetFields(ctx, u30iDB, "Counter", id, []string{"Age"})
	} else {
		doc, err = node.Get(ctx, u30iDB, "Counter", id)
	}
	if err != nil {
		return 0, err
	}
	age, err := bson.Raw(doc.Body).LookupErr("Age")
	if err != nil {
		return 0, fmt.Errorf("the body %x has no Age: %w", doc.Body, err)
	}
	return int64(age.Int32()), nil
}
