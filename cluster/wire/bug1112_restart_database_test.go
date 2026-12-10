package wire

import (
	"context"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// BUG-1112: a just-restarted member of a one-member ring has no one to ask how far the cluster
// applied, so Node.database read "level" and answered NOT_FOUND for a database the member itself
// had committed but not yet applied again after the restart.

// TestRestartedSingleMemberDoesNotDenyItsDatabase holds the restarted member's Raft apply, so its
// topology has no row for the database its log holds, and asks for the database by name. The
// answer must be the retryable UNAVAILABLE; once the log is applied the name resolves, and a name
// nobody created is NOT_FOUND again.
func TestRestartedSingleMemberDoesNotDenyItsDatabase(t *testing.T) {
	dir := t.TempDir()
	node := s0OpenClusterNode(t, dir, nil)
	dbID := bug0760Box(t, node, u30iDB)
	if err := node.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, _, release := openHeld(t, dir)
	ctx := context.Background()
	if _, known := reopened.topology.DatabaseID(u30iDB); known {
		t.Fatal("the fixture's topology already names the database: the apply is not held")
	}
	_, err := reopened.database(ctx, u30iDB)
	if err == nil {
		t.Fatal("a database the log holds resolved before its commit was applied")
	}
	if code := bug0981Code(t, err); code != cluster.CodeUnavailable {
		t.Fatalf("before its log was applied the member answered %v (%v), want UNAVAILABLE", code, err)
	}

	release()
	bug0981Committed(t, &gateNode{node: reopened, db: dbID})
	if got, err := reopened.database(ctx, u30iDB); err != nil || got != dbID {
		t.Fatalf("after the log was applied database = %d, %v, want %d", got, err, dbID)
	}
	_, err = reopened.database(ctx, "nobody-made-this")
	if code := bug0981Code(t, err); code != cluster.CodeNotFound {
		t.Fatalf("a database nobody created answered %v (%v), want NOT_FOUND", code, err)
	}
}
