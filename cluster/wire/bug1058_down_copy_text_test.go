package wire

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// BUG-1058: four data-path refusals answer a slot whose every copy is committed down with
// "no node owns it" and point the reader at 'nodes' to find the down node. At replication
// factor 1 a member that restarted is that slot's only copy, so the node answering can be the
// one the text calls down, and it is waiting for its own activation (BUG-1055). The four texts
// say that, and only when this node is the down copy: another member's down copy keeps them.

// bug1058Rig returns a committed state with a slot whose only copy at replication factor 1 is
// downID, and that slot. self is this node's name; it equals downID when the test wants the
// answering node to be the slot's down copy.
func bug1058Rig(t *testing.T, self, downID string) (cluster.ClusterState, uint16) {
	t.Helper()
	members := []cluster.Member{u33Member("n1", cluster.MemberActive), u33Member("n2", cluster.MemberActive)}
	for i := range members {
		if members[i].ID == downID {
			members[i].State = cluster.MemberDown
		}
	}
	state := cluster.ClusterState{
		StateSeq: 1, Epoch: 1,
		Members:   members,
		Settings:  cluster.Settings{StepDownMs: 1500, HeartbeatMs: 600},
		Databases: []cluster.Database{{Name: "app", ID: int64(u33DB), RF: 1}},
	}
	table := cluster.BuildTable(state)
	for slot := range uint16(barrierSlots) {
		if copies := table.Copies(slot, 1); len(copies) == 1 && copies[0].ID == downID {
			return state, slot
		}
	}
	t.Fatalf("no slot at replication factor 1 is copied only by %s", downID)
	return cluster.ClusterState{}, 0
}

// bug1058Sites is the four refusals the bug names: each answers with a *cluster.Error, so the
// table can read Message directly.
func bug1058Sites() []bug1058Site {
	return []bug1058Site{
		{
			name:   "ReadGate.refusalFor",
			refuse: bug1058ReadGate,
			oldText: func(slot uint16) string {
				return fmt.Sprintf("every copy of slot %d of app.users is down, so no node owns it. Nothing was returned. Run 'nodes' to see which members are down", slot)
			},
			nothing: "Nothing was returned.",
		},
		{
			name:   "Handoff.settled",
			refuse: bug1058Settled,
			oldText: func(slot uint16) string {
				return fmt.Sprintf("every copy of slot %d of database %q is down, so no node owns it. Nothing was done. Run 'nodes' to see which members are down", slot, "app")
			},
			nothing: "Nothing was done.",
		},
		{
			name:   "Handoff.released",
			refuse: bug1058Released,
			oldText: func(slot uint16) string {
				return fmt.Sprintf("every copy of slot %d of database %q is down, so no node owns it. Nothing was done. Run 'nodes' to see which members are down", slot, "app")
			},
			nothing: "Nothing was done.",
		},
		{
			name:   "Node.forwardWrite",
			refuse: bug1058ForwardWrite,
			oldText: func(slot uint16) string {
				return fmt.Sprintf("slot %d of database %d has no owner this node can forward to (every copy is down). Nothing was written. Run 'nodes' to see which members are down", slot, u33DB)
			},
			nothing: "Nothing was written.",
		},
	}
}

type bug1058Site struct {
	name    string
	refuse  func(t *testing.T, self, downID string) (uint16, error)
	oldText func(slot uint16) string
	nothing string
}

// bug1058ReadGate asks the read gate's NOT_OWNER refusal with no owner to name.
func bug1058ReadGate(t *testing.T, self, downID string) (uint16, error) {
	t.Helper()
	state, slot := bug1058Rig(t, self, downID)
	topo := &fakeTopology{committed: 1, self: self, members: 2, dbRow: DatabaseInfo{Name: "app", RF: 1}, table: cluster.BuildTable(state)}
	gate := NewReadGate(ReadGateConfig{Topology: topo, Schema: &fakeSchema{name: "users"}, Clock: fixedClock{}})
	return slot, gate.refusal(cluster.CodeNotOwner, ReadRequest{Slot: slot, DBID: testDB, BucketID: testBucket})
}

// bug1058Settled asks a Handoff fed the rig's state for the owner of a pair no operation holds:
// the answer Handoff.settled gives, with no copy up.
func bug1058Settled(t *testing.T, self, downID string) (uint16, error) {
	t.Helper()
	state, slot := bug1058Rig(t, self, downID)
	node := newU33Node(self)
	node.h.OnEpoch(state)
	node.h.mu.Lock()
	_, err := node.h.settled(pairKey{slot, u33DB})
	node.h.mu.Unlock()
	return slot, err
}

// bug1058Released asks a Handoff for the release of a parked operation whose hold ended with
// no owner and whose database was not dropped.
func bug1058Released(t *testing.T, self, downID string) (uint16, error) {
	t.Helper()
	state, slot := bug1058Rig(t, self, downID)
	node := newU33Node(self)
	node.h.OnEpoch(state)
	_, err := node.h.released(pairKey{slot, u33DB}, HoldRelease{}, false)
	return slot, err
}

// bug1058ForwardWrite asks the write path to forward a write this node may not order.
func bug1058ForwardWrite(t *testing.T, self, downID string) (uint16, error) {
	t.Helper()
	state, slot := bug1058Rig(t, self, downID)
	node := &Node{cfg: NodeConfig{NodeID: self}, topology: NewClusterTopology(self, staticState{state: state})}
	_, err := node.forwardWrite(context.Background(), WriteRequest{Slot: slot, DBID: u33DB})
	return slot, err
}

// bug1058Message is the text of a site's refusal, which every site answers with a coded error.
func bug1058Message(t *testing.T, err error) string {
	t.Helper()
	var refusal *cluster.Error
	if !errors.As(err, &refusal) {
		t.Fatalf("err = %v, want a *cluster.Error", err)
	}
	if refusal.Code != cluster.CodeUnavailable {
		t.Fatalf("code = %v, want UNAVAILABLE", refusal.Code)
	}
	return refusal.Message
}

// TestADataPathRefusalOnThisNodesOwnDownCopySaysItWaitsForItsActivation: the answering node is
// the slot's only copy and is committed down. Each of the four refusals says that this node is
// the one listed down, that it is waiting to be activated, and to retry; none says every copy
// is down and sends the reader to look for a node that is answering.
func TestADataPathRefusalOnThisNodesOwnDownCopySaysItWaitsForItsActivation(t *testing.T) {
	for _, site := range bug1058Sites() {
		t.Run(site.name, func(t *testing.T) {
			self := "n1"
			slot, err := site.refuse(t, self, self)
			text := bug1058Message(t, err)
			for _, want := range []string{
				fmt.Sprintf("slot %d", slot),
				"is stored on this node (" + self + ")",
				"still lists " + self + " as down",
				"active again",
				site.nothing,
				"Retry in a few seconds",
				"'nodes'",
			} {
				if !strings.Contains(text, want) {
					t.Errorf("the refusal lacks %q:\n%s", want, text)
				}
			}
			for _, banned := range []string{"every copy", "no node owns", "no owner this node can forward to", "bring it back", "replace-node"} {
				if strings.Contains(text, banned) {
					t.Errorf("the refusal has %q, which names a node that is not down:\n%s", banned, text)
				}
			}
		})
	}
}

// TestADataPathRefusalWhoseDownCopyIsAnotherMemberKeepsItsText: the guard, which passes before
// and after. When the member committed down is another one, the text is byte-for-byte the one
// it was, and the answering node is not blamed.
func TestADataPathRefusalWhoseDownCopyIsAnotherMemberKeepsItsText(t *testing.T) {
	for _, site := range bug1058Sites() {
		t.Run(site.name, func(t *testing.T) {
			self, downID := "n1", "n2"
			slot, err := site.refuse(t, self, downID)
			text := bug1058Message(t, err)
			if want := site.oldText(slot); text != want {
				t.Errorf("the refusal changed:\n got %q\nwant %q", text, want)
			}
			if strings.Contains(text, "this node (") {
				t.Errorf("the refusal blames the answering node, which is active:\n%s", text)
			}
		})
	}
}

// TestAReadOfASlotWithEveryCopyDownIsRefusedWithoutAForward (BUG-1166): the read gate answered
// "forward" for a slot no member owns, and the owner it named was "". The read is refused at the
// gate, with the slot and the command that lists the down members, and nothing is forwarded.
func TestAReadOfASlotWithEveryCopyDownIsRefusedWithoutAForward(t *testing.T) {
	state, slot := bug1058Rig(t, "n1", "n2")
	lease := &fakeLease{}
	lease.valid.Store(true)
	topo := &fakeTopology{committed: 1, self: "n1", members: 2, dbRow: DatabaseInfo{Name: "app", RF: 1}, table: cluster.BuildTable(state)}
	gate := NewReadGate(ReadGateConfig{Topology: topo, Pairs: &cluster.PairSet{}, Schema: &fakeSchema{name: "users"}, Clock: fixedClock{}, Lease: lease})
	verdict, err := gate.Admit(context.Background(), ReadRequest{Slot: slot, DBID: testDB, BucketID: testBucket})
	if verdict.Forward {
		t.Fatalf("the gate forwards a read of slot %d to owner %q, but no node owns it", slot, verdict.Owner)
	}
	var refusal *cluster.Error
	if !errors.As(err, &refusal) || refusal.Code != cluster.CodeUnavailable {
		t.Fatalf("the read of an ownerless slot is not refused UNAVAILABLE: %v", err)
	}
	for _, want := range []string{fmt.Sprintf("slot %d", slot), "Run 'nodes'", "Nothing was returned"} {
		if !strings.Contains(refusal.Message, want) {
			t.Errorf("the refusal lacks %q: %s", want, refusal.Message)
		}
	}
}
