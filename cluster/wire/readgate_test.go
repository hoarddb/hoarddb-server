package wire

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/store"
)

// requireAReadsText fails when a read's refusal leaves a placeholder in its text, speaks of
// what was written, or does not say that nothing was returned: a refused read wrote nothing
// (AGENTS.md rule 3, BUG-0787).
func requireAReadsText(t *testing.T, what, text string) {
	t.Helper()
	if strings.ContainsAny(text, "<>") {
		t.Errorf("%s leaves a placeholder: %s", what, text)
	}
	if strings.Contains(text, "written") {
		t.Errorf("%s speaks of what was written: %s", what, text)
	}
	if !strings.Contains(text, "Nothing was returned") {
		t.Errorf("%s does not say that nothing was returned: %s", what, text)
	}
}

// TestAReadRefusedForALapsedLeaseOrLostQuorumFillsItsFigures (BUG-0787): both texts a read is
// refused with most often print their figures and none of their placeholders, and the text a
// read gets is a read's: it says nothing was returned, not that nothing was written.
func TestAReadRefusedForALapsedLeaseOrLostQuorumFillsItsFigures(t *testing.T) {
	t.Run("a lapsed lease", func(t *testing.T) {
		world := newU36World(t)
		world.fx.topo.stepDownMs = 2000
		world.fx.topo.dbRow.Name = "app"
		world.fx.schema.name = "users"
		world.fx.mustWrite(world.slot, "p1")
		world.fx.lease.lapseOnce(lapsedDecision())
		_, err := world.get("p1")
		text := lapseRefusalText(t, err)
		requireAReadsText(t, "the lapsed-lease refusal", text)
		if !strings.Contains(text, "600 ms ago") || !strings.Contains(text, "(step_down_ms 2000)") {
			t.Errorf("the lapsed-lease refusal does not print its figures: %s", text)
		}
		if !strings.Contains(text, "in app.users") {
			t.Errorf("the lapsed-lease refusal does not name the bucket: %s", text)
		}
	})
	t.Run("a lost quorum", func(t *testing.T) {
		topology := votingTopology{fakeTopology: &fakeTopology{committed: testEpoch, self: "n1", members: 5}, voters: 3}
		lease := agedLease{age: 412 * time.Millisecond, bound: 300 * time.Millisecond}
		gate := NewReadGate(ReadGateConfig{Topology: topology, Schema: &fakeSchema{}, Clock: fixedClock{}, Lease: lease})
		text := u57refusal(t, gate.refusal(cluster.CodeNoQuorum, ReadRequest{Slot: 7, DBID: 1, BucketID: 2}))
		if strings.ContainsAny(text, "<>") {
			t.Errorf("the lost-quorum refusal leaves a placeholder: %s", text)
		}
		if strings.Contains(text, "written") {
			t.Errorf("the lost-quorum refusal speaks of what was written: %s", text)
		}
		if !strings.Contains(text, "3 voters") || !strings.Contains(text, "412 ms ago") {
			t.Errorf("the lost-quorum refusal does not print its figures: %s", text)
		}
	})
}

// TestAReadRefusedNotOwnerSaysNothingWasReturned (BUG-0789): a read refused at the second hop
// is a read, so the shared NOT_OWNER text must not tell its developer that nothing was written.
func TestAReadRefusedNotOwnerSaysNothingWasReturned(t *testing.T) {
	world := bug0759Named(t)
	world.insertWithStore("p1", 0, 0)
	req := ReadRequest{Slot: world.slot, DBID: testDB, BucketID: testBucket, EncID: world.encID("p1"), ID: "p1", Hop: 1}
	_, err := bug0759Copy(world).CountField(context.Background(), FieldRead{Request: req, FieldID: 4, Engine: store.FieldFIFO})
	u36Refusal(t, err, cluster.CodeNotOwner)
	text := u57refusal(t, err)
	if strings.Contains(text, "written") {
		t.Errorf("the read refusal speaks of what was written: %s", text)
	}
	if !strings.Contains(text, "Nothing was returned") {
		t.Errorf("the read refusal does not say that nothing was returned: %s", text)
	}
	if !strings.Contains(text, "app.users") {
		t.Errorf("the read refusal does not name the bucket: %s", text)
	}
}
