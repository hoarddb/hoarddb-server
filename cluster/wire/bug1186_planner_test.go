package wire

import (
	"context"
	"errors"
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
)

// plannerWorld is a slot scanner over a bucket that declares one scalar field, whose filter names a
// field it does not declare: the owner is behind, or the name is bogus.
func plannerWorld(t *testing.T, catchUp func(*fakeTopology, *fakeSchema) func(context.Context, uint64, string, string) error) (*SlotScanner, *fakeSchema, scanPlanRequest) {
	t.Helper()
	topo := &fakeTopology{committed: testEpoch, self: "n1", members: 3, dbRow: DatabaseInfo{Name: "app"}}
	table := machine.FieldTable{Entries: []machine.FieldEntry{{ID: 2, Type: "string", Name: "Name"}}}
	schema := &fakeSchema{name: "users", decl: machine.Declaration{BucketID: testBucket, Fields: table}, seen: 1, published: 1}
	filter, err := bson.Marshal(bson.D{{Key: "Newq", Value: "x"}})
	if err != nil {
		t.Fatal(err)
	}
	scanner := NewSlotScanner(SlotScannerConfig{Topology: topo, Schema: schema, CatchUp: catchUp(topo, schema)})
	return scanner, schema, scanPlanRequest{db: testDB, bucketID: testBucket, filter: filter, epoch: testEpoch}
}

// TestPlanCurrentChecksTheEpochAfterTheCatchUp: the mask of a scan was admitted before the owner waited
// to catch up, and the catch-up applies membership changes, so a scan whose epoch moved during the wait
// is refused STALE_EPOCH and never walks slots the node may no longer own.
// [BREAK: the Committed() != req.epoch block of planCurrent removed]
func TestPlanCurrentChecksTheEpochAfterTheCatchUp(t *testing.T) {
	scanner, _, req := plannerWorld(t, func(topo *fakeTopology, _ *fakeSchema) func(context.Context, uint64, string, string) error {
		return func(context.Context, uint64, string, string) error {
			topo.mu.Lock()
			topo.committed++
			topo.mu.Unlock()
			return nil
		}
	})
	_, err := scanner.planCurrent(context.Background(), req)
	var refusal *cluster.Error
	if !errors.As(err, &refusal) || refusal.Code != cluster.CodeStaleEpoch {
		t.Fatalf("want STALE_EPOCH after the epoch moved during the catch-up, got %v", err)
	}
}

// TestPlanCurrentReadsTheDeclarationAgainOnlyWhenStale: after the catch-up, a cache entry older than the
// published version is fetched anew, and a current one is not.
// [BREAK: the Schema.View(...).Stale branch of planCurrent removed]
func TestPlanCurrentReadsTheDeclarationAgainOnlyWhenStale(t *testing.T) {
	for _, row := range []struct {
		name      string
		published int64
		refetches int
	}{{"entry older than the published version", 2, 1}, {"entry current", 1, 0}} {
		t.Run(row.name, func(t *testing.T) {
			scanner, schema, req := plannerWorld(t, func(*fakeTopology, *fakeSchema) func(context.Context, uint64, string, string) error { return nil })
			scanner.cfg.CatchUp = func(context.Context, uint64, string, string) error {
				schema.mu.Lock()
				schema.published = row.published
				schema.mu.Unlock()
				return nil
			}
			if _, err := scanner.planCurrent(context.Background(), req); err == nil {
				t.Fatal("the name is declared nowhere, so the scan is refused")
			}
			if got := schema.refetchCount(); got != row.refetches {
				t.Errorf("the declaration was fetched %d times after the catch-up, want %d", got, row.refetches)
			}
		})
	}
}
