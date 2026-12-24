package wire

import (
	"context"
	"fmt"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/storage"
	"github.com/hoarddb/hoarddb-server/store"
)

// TestASweepAsksForABucketsDeclarationOnceWhenItCannotBeRead: the declaration of a bucket does not
// depend on the entry, so when it cannot be read (the owner is down, the refetch times out at
// schemaFetchWait) every other due entry of that bucket in the same pass would pay the same wait.
// The pass asks once per bucket; the entries wait for the next pass.
func TestASweepAsksForABucketsDeclarationOnceWhenItCannotBeRead(t *testing.T) {
	const due = 25
	rig := newExpiryRig(t)
	rig.now = 2_000
	for i := 0; i < due; i++ {
		id := fmt.Sprintf("doc%02d", i)
		encoded, err := store.EncodeComponent(id)
		if err != nil {
			t.Fatal(err)
		}
		op := expiryInsert(1_000)
		op.EncID = encoded
		op.IDValue = append(append([]byte{0x02, byte(len(id) + 1), 0, 0, 0}, id...), 0)
		rig.apply(op)
	}
	asks := 0
	sweeper := NewExpirySweeper(rig.kv, &rigRemover{rig: rig}, func() int64 { return rig.now }).
		WithExpiryTable(func(storage.ExpiryEntry, verifyLook) (cluster.AdmittedExpire, bool) {
			asks++
			return cluster.AdmittedExpire{}, false
		})
	result, err := sweeper.Pass(context.Background(), due)
	if err != nil {
		t.Fatal(err)
	}
	if result.Visited != due || result.Skipped != due || result.Removed != 0 {
		t.Fatalf("pass = %+v, want %d entries visited and left waiting", result, due)
	}
	if asks != 1 {
		t.Errorf("the pass asked for the declaration of one bucket %d times, want 1", asks)
	}
	asksBefore := asks
	if _, err := sweeper.Pass(context.Background(), due); err != nil {
		t.Fatal(err)
	}
	if asks == asksBefore {
		t.Error("the next pass did not ask again: the memo outlived its pass and the entries would wait forever")
	}
}
