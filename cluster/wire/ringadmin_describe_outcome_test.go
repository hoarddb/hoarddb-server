package wire

import (
	"context"
	"testing"
)

// TestADescribeThatFailsAfterACommittedRunCarriesUnknown: create_bucket and alter_bucket read the bucket
// back after their run committed. That read goes through Node.database, which answers a not_applied
// UNAVAILABLE while the member has not applied its own log (BUG-1112). The tag is true for the read and
// false for the command, whose run already changed state, so the answer must be unknown.
//
// [RED on the base: describeCommitted does not exist; before the fix the read's own not_applied stood]
func TestADescribeThatFailsAfterACommittedRunCarriesUnknown(t *testing.T) {
	dir := t.TempDir()
	node := s0OpenClusterNode(t, dir, nil)
	bug0760Box(t, node, u30iDB)
	if err := node.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, _, release := openHeld(t, dir)
	defer release()
	server := &ringServer{node: reopened, authz: u70AllowAll{}}
	ctx := context.Background()

	_, readErr := server.describe(ctx, AdminDescribeBucket, u30iDB, "Box")
	if word, found := outcomeOf(readErr); !found || word != WriteNotApplied {
		t.Fatalf("the plain read answered %v (word %q), want the not_applied of Node.database: the fixture does not hold the apply", readErr, word)
	}
	for _, cmd := range []string{AdminCreateBucket, AdminAlterBucket} {
		_, err := server.describeCommitted(ctx, cmd, u30iDB, "Box")
		if word, found := outcomeOf(err); !found || word != WriteUnknown {
			t.Errorf("%s: the read after a committed run answered %v (word %q), want unknown", cmd, err, word)
		}
	}
}
