package wire

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// holdScanner answers one owner with a hold refusal (a handoff open on a slot) and the others
// with a count.
type holdScanner struct{ holder string }

func (h holdScanner) ScanCount(_ context.Context, owner cluster.Member, _ cluster.SlotCountRequest) (int64, error) {
	if owner.ID == h.holder {
		return 0, decodeHeld()
	}
	return 10, nil
}

func (holdScanner) ScanList(context.Context, cluster.Member, cluster.SlotListRequest) (cluster.SlotListReply, error) {
	return cluster.SlotListReply{}, nil
}

// decodeHeld is what the asking node reads when an owner answers SLOT_COUNT with a hold: the
// refusal body of the owner's gate, decoded the way ScanCount decodes it.
func decodeHeld() error {
	held := &cluster.Error{Code: cluster.CodeUnavailable, Message: "slot 1526 of app.users cannot be read on this node yet: a primary handoff for it is still open. Nothing was returned. Retry in a few seconds"}
	_, err := decodeSlotCountAnswer(EncodeForwardRefusal(held))
	return err
}

type heldTopology struct{ table *cluster.SlotTable }

func (heldTopology) Epoch() uint64                 { return 1 }
func (t heldTopology) Table() *cluster.SlotTable   { return t.table }
func (heldTopology) Refresh(context.Context) error { return nil }

type heldTarget struct{}

func (heldTarget) Resolve(context.Context, string, string) (cluster.BucketTarget, error) {
	return cluster.BucketTarget{DatabaseID: 1, BucketID: 2, RF: 2}, nil
}

// TestAHoldRefusedThroughSlotCountIsARefusalNotACount: an owner that holds a slot answers
// SLOT_COUNT with the hold; the count through the entry node is that refusal, with its code and
// words, and never the sum of the owners that did answer.
func TestAHoldRefusedThroughSlotCountIsARefusalNotACount(t *testing.T) {
	members := testMembers("n1", "n2", "n3")
	table := cluster.BuildTable(cluster.ClusterState{Epoch: int64(testEpoch), Members: members})
	holder := members[len(members)-1].ID
	coordinator := cluster.NewCoordinator(cluster.CoordinatorConfig{Topology: heldTopology{table: table}, Scanner: holdScanner{holder: holder}, Buckets: heldTarget{}})
	got, err := coordinator.Count(context.Background(), cluster.CountRequest{Database: "app", Bucket: "users"})
	var coded *cluster.Error
	if err == nil || !errors.As(err, &coded) || coded.Code != cluster.CodeUnavailable {
		t.Fatalf("count with %s holding a slot = %+v, %v; want the owner's UNAVAILABLE refusal", holder, got, err)
	}
	for _, want := range []string{"handoff", "Retry", "Nothing was returned"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("the refusal %q does not contain %q", err, want)
		}
	}
	if got.Count != 0 {
		t.Errorf("a refused count carried the number %d", got.Count)
	}
}
