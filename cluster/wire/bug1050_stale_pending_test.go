package wire

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster/machine"
)

// TestAMemberAheadOfTheOwnerRefusesUntilTheOwnerHasPublishedItsVersion (BUG-1050): a member that has
// published version P+1 reads a declaration from an owner that is still at P. The owner then
// writes an alter's pending table at P+1, another bucket's bump takes P+1, and the alter's
// coordinator dies before the bump of its own that BUG-1051 added (bug1051DyingBumper). The
// pending table is in force at P+1 on the owner, so a member at P+1 must never serve the old
// table: nothing else moves its tag until the alter is retried or the database altered again.
//
// This is the test in the form the fix must pass: the owner cannot vouch for P+1 before it has
// published it, so the member's first read is refused and caches nothing; after the owner publishes
// P+1 the read is answered with Email. An owner that answered and cached the first read is the defect
// this guards against. The BUG-1051 extra bump only bounds the window for an alter that finishes
// (TestAMemberAheadOfTheOwnerRefetchesOnceTheAlterIsAcknowledged); this alter dies and nothing is
// acknowledged.
func TestAMemberAheadOfTheOwnerRefusesUntilTheOwnerHasPublishedItsVersion(t *testing.T) {
	previous := vouchWait
	vouchWait = 30 * time.Millisecond
	t.Cleanup(func() { vouchWait = previous })

	r := newU40Rig(t)
	ctx := context.Background()
	ownerAt := r.node.topology.Published(r.dbID)

	memberConfig := r.node.fetcher.cfg
	memberConfig.Published = func(uint64) int64 { return ownerAt + 1 }
	member := NewFetcher(memberConfig)
	early, err := member.Lookup(ctx, r.dbID, "User", ownerAt+1)
	if !errors.Is(err, ErrDeclUnavailable) {
		t.Fatalf("the member at version %d read the declaration from an owner at version %d and got (entry tagged %d, err %v), want DECL_UNAVAILABLE: the owner has not published the member's version, so it cannot vouch that no table of that version is still to be written",
			ownerAt+1, ownerAt, early.Seen, err)
	}
	if cached := member.Stats().Entries; cached != 0 {
		t.Fatalf("the member holds %d cached declarations after a refused read, want none", cached)
	}

	config := r.node.alterer.cfg
	config.Sender, config.Bumper = r.sender, &bug1051DyingBumper{node: r.node}
	config.Sleep = func(context.Context, time.Duration) error { return nil }
	if _, err := NewAlterBucket(config).Run(ctx, r.dbID, "User", u40Add("Email", "string")); !errors.Is(err, errBug1051Died) {
		t.Fatalf("the alter returned %v, want the coordinator's death at its own bump", err)
	}
	if got := r.node.topology.Published(r.dbID); got != ownerAt+1 {
		t.Fatalf("the owner published %d after the other bucket's bump, want %d: the member must be level with the owner", got, ownerAt+1)
	}
	if inForce, _ := machine.EffectiveTable(r.declaration(), ownerAt+1); !u40Has(inForce, "Email") {
		t.Fatalf("the owner's declaration does not declare Email at version %d: the test needs the dead alter's table in force", ownerAt+1)
	}

	served, err := member.Lookup(ctx, r.dbID, "User", ownerAt+1)
	if err != nil {
		t.Fatalf("the member's read after the owner published version %d: %v", ownerAt+1, err)
	}
	inForce, version := machine.EffectiveTable(served.Decl, ownerAt+1)
	if !u40Has(inForce, "Email") {
		t.Fatalf("the member at published version %d serves bucket User under the table of version %d, without Email, while the owner holds Email in force at version %d (entry tagged %d)",
			ownerAt+1, version, ownerAt+1, served.Seen)
	}
}
