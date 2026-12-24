package wire

import (
	"context"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/store"
)

// TestAReadOfASlotWithNoOwnerIsRefusedNotForwardedToNobody (BUG-0785): when every copy of a slot
// is committed down the table has no owner, and a read at a surviving node used to be forwarded
// to the node named "". It is refused with the every-copy-is-down text and nothing is sent.
func TestAReadOfASlotWithNoOwnerIsRefusedNotForwardedToNobody(t *testing.T) {
	state, slot := bug1058Rig(t, "n1", "n2")
	topo := &fakeTopology{committed: 1, self: "n1", members: 2, dbRow: DatabaseInfo{Name: "app", RF: 1}, table: cluster.BuildTable(state)}
	fwd := &u36Forwarder{}
	lease := &fakeLease{}
	lease.valid.Store(true)
	gate := NewReadGate(ReadGateConfig{Topology: topo, Pairs: &cluster.PairSet{}, Lease: lease, Schema: &fakeSchema{name: "users"}, Clock: fixedClock{}})
	reader := NewReader(ReaderConfig{Gate: gate, Forward: fwd, Self: "n1", PeerReachable: func(uint16, uint64) bool { return true }})
	req := ReadRequest{Slot: slot, DBID: testDB, BucketID: testBucket, EncID: []byte("p1"), ID: "p1"}
	_, err := reader.CountField(context.Background(), FieldRead{Request: req, FieldID: 4, Engine: store.FieldFIFO})
	u36Refusal(t, err, cluster.CodeUnavailable)
	if !strings.Contains(err.Error(), "so no node owns it") || !strings.Contains(err.Error(), "app.users") {
		t.Fatalf("the refusal %q does not say every copy is down for app.users", err)
	}
	if fwd.count() != 0 {
		t.Fatalf("a read of an ownerless slot was forwarded %d times", fwd.count())
	}
}
