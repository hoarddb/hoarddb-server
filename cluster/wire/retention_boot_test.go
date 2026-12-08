package wire

import (
	"context"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"
)

// TestTheBootLineReportsRetainedBytesAndSegments: a node that has run before says, once, at the end of
// its open, how much log it holds, how much of it a cut could remove and what holds the rest. The
// operator who finds the disk full reads this line first.
func TestTheBootLineReportsRetainedBytesAndSegments(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	first, err := OpenNode(ctx, NodeConfig{Dir: dir})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := first.CreateDatabase(ctx, u30iDB); err != nil {
		t.Fatal(err)
	}
	if _, err := first.CreateBucket(ctx, u30iDB, "Ledger", Field{Name: "Name", Type: "string"}); err != nil {
		t.Fatal(err)
	}
	if _, err := first.Insert(ctx, u30iDB, "Ledger", bson.D{{Key: "_id_", Value: "l1"}, {Key: "Name", Value: "one"}}); err != nil {
		t.Fatal(err)
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}

	logs := captureLogs(t)
	second, err := OpenNode(ctx, NodeConfig{Dir: dir})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = second.Close() })

	var boot []string
	for _, line := range logs.lines() {
		if strings.Contains(line, "the log holds") {
			boot = append(boot, line)
		}
	}
	requireOneLine(t, boot, "INFO", "the log holds", "first log sequence 1", "lies below the position this node's own slots and catch-ups still need", "of database app", "removes no log segment by itself")
}
