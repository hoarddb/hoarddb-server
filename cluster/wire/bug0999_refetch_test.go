package wire

import (
	"context"
	"errors"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
)

// BUG-0999: an owner refetches a declaration outside the pair's section, and the cache
// discards a fetch when the database's schema_version moved while it ran (another bucket was
// altered). Refetch still answered success, the cache was empty, and the one re-admission
// then refused the write SCHEMA_NOT_CURRENT with the text for a dropped bucket.

// TestRefetchThatRacesABumpStillFillsTheCache: a bump of the database lands during the
// refetch's read. The refetch must end with the declaration cached at the version in force,
// so the re-admission that follows admits.
func TestRefetchThatRacesABumpStillFillsTheCache(t *testing.T) {
	for _, tc := range []struct {
		name string
		warm bool
	}{
		{name: "a cold owner", warm: false},
		{name: "an owner whose entry went stale", warm: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rig := u38NewRig(t, machine.CacheConfig{})
			rig.reader.put(t, "users", u38Decl(10, 1, machine.StateActive))
			schema := NewCacheSchema(rig.fetcher)
			if tc.warm {
				if err := schema.Refetch(context.Background(), testDB, 10); err != nil {
					t.Fatal(err)
				}
				rig.published.Store(2)
			}
			bumped := false
			rig.reader.onRead = func() {
				if !bumped {
					bumped = true
					rig.published.Add(1)
				}
			}
			if err := schema.Refetch(context.Background(), testDB, 10); err != nil {
				t.Fatalf("the refetch that raced one bump failed: %v", err)
			}
			view := schema.View(testDB, 10)
			if !view.Present || view.Seen != view.Published {
				t.Fatalf("after the refetch the view is %+v: want the declaration present at the published version %d", view, view.Published)
			}
			if fence := u38Fence(schema, 10, true); fence.Code != 0 || fence.ReAdmit {
				t.Fatalf("the re-admission after the refetch = %+v (%v), want admitted: the bump was of another bucket", fence, fence.Code)
			}
		})
	}
}

// TestRefetchUnderEndlessBumpsIsUnavailableNotSuccess: when every read races another bump the
// refetch gives up after a bounded number of reads and says the declaration could not be
// read, which is retryable. It never reports success with nothing cached.
func TestRefetchUnderEndlessBumpsIsUnavailableNotSuccess(t *testing.T) {
	rig := u38NewRig(t, machine.CacheConfig{})
	rig.reader.put(t, "users", u38Decl(10, 1, machine.StateActive))
	rig.reader.onRead = func() { rig.published.Add(1) }
	err := NewCacheSchema(rig.fetcher).Refetch(context.Background(), testDB, 10)
	if !errors.Is(err, ErrDeclUnavailable) {
		t.Fatalf("err = %v, want ErrDeclUnavailable", err)
	}
	if code := refetchCode(err); code != cluster.CodeDeclUnavailable {
		t.Fatalf("code = %v, want DECL_UNAVAILABLE", code)
	}
	if reads := rig.reader.reads.Load(); reads < 2 || reads > 8 {
		t.Fatalf("the refetch made %d reads, want more than one and a small bound", reads)
	}
}
