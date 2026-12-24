package wire

import (
	"context"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// BUG-1183: the owner's entry was fetched before the version it now publishes, and the forwarder
// stamped the request with the owner's published version, so the fence judged by an old table.

// TestAStaleOwnerEntryIsRefetchedWhenTheRequestIsNotAheadOfTheOwner is the Stale test of admission:
// a request whose seen equals the owner's published version still makes the owner read again.
func TestAStaleOwnerEntryIsRefetchedWhenTheRequestIsNotAheadOfTheOwner(t *testing.T) {
	fx := newFixture(t)
	fx.schema.published = testSeen + 3
	fx.schema.seen = testSeen
	req := fx.request(testSlot, "p1")
	req.Op.SchemaVersionSeen = testSeen + 3
	adm, res, readmits, _ := fx.w.admitAndReEnter(context.Background(), req)
	if !res.Admitted() || readmits != 1 || fx.schema.refetchCount() != 1 {
		t.Fatalf("result %+v after %d re-admissions and %d refetches, want admitted after exactly one", res, readmits, fx.schema.refetchCount())
	}
	if adm.Seen != testSeen+3 {
		t.Fatalf("seen = %d after the refetch, want %d", adm.Seen, testSeen+3)
	}
}

// TestAStaleOwnerEntryIsNotRefetchedForARequestAheadOfTheOwner is the 'not ahead' condition: an owner
// behind the forwarder waits for its own publication (BUG-1025) and does not read first.
func TestAStaleOwnerEntryIsNotRefetchedForARequestAheadOfTheOwner(t *testing.T) {
	fx := newFixture(t)
	previous := ownerBehindWait
	ownerBehindWait = 30 * time.Millisecond
	t.Cleanup(func() { ownerBehindWait = previous })
	fx.schema.published = testSeen + 1
	fx.schema.seen = testSeen
	req := fx.request(testSlot, "p1")
	req.Op.SchemaVersionSeen = testSeen + 5
	_, res, _, _ := fx.w.admitAndReEnter(context.Background(), req)
	if res.Code != cluster.CodeSchemaNotCurrent || fx.schema.refetchCount() != 0 {
		t.Fatalf("code %v after %d refetches, want SCHEMA_NOT_CURRENT and none: the owner is behind, not stale", res.Code, fx.schema.refetchCount())
	}
}

// TestACurrentOwnerEntryIsNeverRefetched keeps the common path free: no stale entry, no read.
func TestACurrentOwnerEntryIsNeverRefetched(t *testing.T) {
	fx := newFixture(t)
	fx.mustWrite(testSlot, "p1")
	if fx.schema.refetchCount() != 0 {
		t.Fatalf("%d refetches for a current entry, want 0", fx.schema.refetchCount())
	}
}

// TestAStaleOwnerEntryJudgesARequestBehindTheOwnerByTheFencesOwnRules pins `seen == Published`: a
// request built under an older table than the owner's entry (seen below Published) is refused as the
// fence always refused it, and is not refetched into an admission under the newer table.
func TestAStaleOwnerEntryJudgesARequestBehindTheOwnerByTheFencesOwnRules(t *testing.T) {
	fx := newFixture(t)
	fx.schema.published = testSeen + 3
	fx.schema.seen = testSeen
	req := fx.request(testSlot, "p1")
	req.Op.SchemaVersionSeen = testSeen + 2
	req.Op.DeclVersion = testSeen - 1 // the table the writer built under; the owner's entry holds testSeen
	_, res, _, _ := fx.w.admitAndReEnter(context.Background(), req)
	if res.Code != cluster.CodeSchemaNotCurrent || fx.schema.refetchCount() != 0 {
		t.Fatalf("code %v after %d refetches, want SCHEMA_NOT_CURRENT and none: the write was built under an older table", res.Code, fx.schema.refetchCount())
	}
}
