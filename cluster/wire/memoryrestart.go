package wire

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// memoryRestartBucketCap bounds the walk of _buckets that counts a memory database's buckets, so a
// node at a million buckets does not read them all at boot.
const memoryRestartBucketCap = 10000

// memoryRestartBudget bounds all the walks of one MemoryRestarts call together.
const memoryRestartBudget = 5 * time.Second

// MemoryRestart is what a boot found of one memory database: its declared buckets and nothing else,
// because the documents are gone by definition.
type MemoryRestart struct {
	Database string
	// Buckets is the declared bucket count, capped at memoryRestartBucketCap; -1 when the walk failed.
	Buckets int
	// Capped is true when the walk stopped at the cap.
	Capped bool
}

// Line is the sentence a node logs for the database: an operator should learn that the sessions are
// gone from the log, not from a user.
func (r MemoryRestart) Line() string {
	var buckets string
	switch {
	case r.Buckets < 0:
		buckets = "buckets not counted"
	case r.Capped:
		buckets = fmt.Sprintf("%d+ buckets", r.Buckets)
	case r.Buckets == 1:
		buckets = "1 bucket"
	default:
		buckets = fmt.Sprintf("%d buckets", r.Buckets)
	}
	return fmt.Sprintf("database %s (storage: memory) restarted empty: %s, 0 documents", r.Database, buckets)
}

// MemoryRestarts lists the memory databases of the committed state in name order with their bucket
// counts. Each count is one bounded walk of that database's _buckets, so boot is O(memory databases x
// 10 000), not O(buckets). The walks share a 5-second budget; a database whose walk did not finish
// reports -1.
func (n *Node) MemoryRestarts(ctx context.Context) []MemoryRestart {
	ctx, cancel := context.WithTimeout(ctx, memoryRestartBudget)
	defer cancel()
	var restarts []MemoryRestart
	for _, row := range n.topology.Refresh().Databases {
		if row.Storage != cluster.StorageMemory {
			continue
		}
		restart := MemoryRestart{Database: row.Name}
		count, capped, err := n.countDeclaredBuckets(ctx, row.Name, memoryRestartBucketCap)
		if err != nil {
			restart.Buckets = -1
		} else {
			restart.Buckets, restart.Capped = count, capped
		}
		restarts = append(restarts, restart)
	}
	slices.SortFunc(restarts, func(a, b MemoryRestart) int { return strings.Compare(a.Database, b.Database) })
	return restarts
}

// countDeclaredBuckets counts the declarations of database's _buckets, stopping at max (capped true when
// it stopped there). It is the loop of ringServer.showBuckets without a reply, kept in agreement with it by
// TestMemoryRestartLineCountsWhatShowBucketsLists.
func (n *Node) countDeclaredBuckets(ctx context.Context, database string, max int) (count int, capped bool, err error) {
	system, err := n.bucket(ctx, database, systemBucketName)
	if err != nil {
		return 0, false, fmt.Errorf("counting the buckets of database %q: %w", database, err)
	}
	var cursor []byte
	for {
		page, err := n.listPageAcrossOwners(ctx, pageRequest{ref: system, limit: defaultPageLimit, cursor: cursor, ceiling: pageBytes})
		if err != nil {
			return 0, false, fmt.Errorf("counting the buckets of database %q: %w", database, err)
		}
		for _, entry := range page.Entries {
			_, isDeclaration, err := declaredBucket(entry.Body)
			if err != nil {
				return 0, false, fmt.Errorf("counting the buckets of database %q: %w", database, err)
			}
			if !isDeclaration {
				continue
			}
			count++
			if count > max {
				return max, true, nil // one past the cap exists, so "10000+" is true
			}
		}
		if !page.More {
			return count, false, nil
		}
		cursor = page.Cursor
	}
}
