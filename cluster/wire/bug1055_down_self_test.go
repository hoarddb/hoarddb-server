package wire

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
)

// BUG-1055: a member that restarted is committed down until the leader activates it again, and
// at replication factor 1 it is the only copy of the _buckets slots it owns. A declaration read
// that routes to such a slot on that member found "no live owner" and told the reader to bring
// a node back or replace it, when the node in question is the one answering, and it is waiting
// for its own activation.

// bug1055Rig is a two-member ring at replication factor 1 in which the member that holds the
// declaration of bug1042Bucket is committed down. askHolder makes that member the asking one.
func bug1055Rig(t *testing.T, askHolder bool) (fetcher *Fetcher, self, holder string, slot uint16) {
	t.Helper()
	state := cluster.ClusterState{
		StateSeq: 1, Epoch: 1,
		Members:   testMembers("n1", "n2"),
		Databases: []cluster.Database{{Name: u38DBName, ID: int64(testDB), RF: 1, SchemaVersion: 1}},
	}
	slot = bug1042SlotOf(t, bug1042Bucket)
	copies := cluster.BuildTable(state).Copies(slot, 1)
	if len(copies) != 1 {
		t.Fatalf("slot %d has %d copies at replication factor 1, want 1", slot, len(copies))
	}
	holder = copies[0].ID
	self = holder
	for i := range state.Members {
		if state.Members[i].ID == holder {
			state.Members[i].State = cluster.MemberDown
		} else if !askHolder {
			self = state.Members[i].ID
		}
	}
	fetcher = NewFetcher(FetcherConfig{
		Topology:     NewClusterTopology(self, staticState{state: state}),
		Reader:       bug1042Reader{err: errors.New("the reader was asked although the slot has no live owner")},
		DatabaseName: func(db uint64) (string, bool) { return u38DBName, db == testDB },
		Published:    func(uint64) int64 { return 1 },
		Cache:        machine.CacheConfig{MaxEntries: 16, MaxBytes: 1 << 20, MaxDeclBytes: 1 << 20},
	})
	return fetcher, self, holder, slot
}

// TestADeclarationReadOnAMemberStillCommittedDownSaysItWaitsForItsOwnActivation: the member that
// answers is the slot's only copy and is committed down. The refusal is DECL_UNAVAILABLE, the
// code a driver retries, and its text says that this node is the one listed as down, that it is
// waiting to be activated, and to retry; it sends nobody to bring a node back or replace one.
func TestADeclarationReadOnAMemberStillCommittedDownSaysItWaitsForItsOwnActivation(t *testing.T) {
	fetcher, self, _, slot := bug1055Rig(t, true)
	_, err := fetcher.Lookup(context.Background(), testDB, bug1042Bucket, 1)
	if !errors.Is(err, ErrDeclUnavailable) {
		t.Fatalf("err = %v, want ErrDeclUnavailable", err)
	}
	if code := refetchCode(err); code != cluster.CodeDeclUnavailable {
		t.Fatalf("code = %v, want DECL_UNAVAILABLE", code)
	}
	text := err.Error()
	for _, want := range []string{
		"this node (" + self + ")", fmt.Sprintf("slot %d", slot), `database "` + u38DBName + `"`,
		"as down", "active again", "Nothing was done", "Retry in a few seconds", "'nodes'",
	} {
		if !strings.Contains(text, want) {
			t.Errorf("the refusal lacks %q:\n%s", want, text)
		}
	}
	for _, banned := range []string{"no live owner", "bring it back", "replace-node"} {
		if strings.Contains(text, banned) {
			t.Errorf("the refusal has %q, which is not what this node is waiting for:\n%s", banned, text)
		}
	}
	if token := refusalPlaceholder.FindString(text); token != "" {
		t.Errorf("the refusal left %s unfilled:\n%s", token, text)
	}
}

// TestADeclarationReadWhoseOnlyCopyIsAnotherDownMemberStillSaysANodeIsDown is the guard, which
// passes before and after: when the member committed down is another one, the reader is told a
// node is down and how to bring it back, and the asking node is not blamed.
func TestADeclarationReadWhoseOnlyCopyIsAnotherDownMemberStillSaysANodeIsDown(t *testing.T) {
	fetcher, self, holder, slot := bug1055Rig(t, false)
	if self == holder {
		t.Fatalf("the asking member %s is the holder", self)
	}
	_, err := fetcher.Lookup(context.Background(), testDB, bug1042Bucket, 1)
	if !errors.Is(err, ErrDeclUnavailable) {
		t.Fatalf("err = %v, want ErrDeclUnavailable", err)
	}
	text := err.Error()
	for _, want := range []string{fmt.Sprintf("no live owner for slot %d", slot), "Run 'nodes'", "replace-node"} {
		if !strings.Contains(text, want) {
			t.Errorf("the refusal lacks %q:\n%s", want, text)
		}
	}
	if strings.Contains(text, "this node (") {
		t.Errorf("the refusal blames the asking node, which is active:\n%s", text)
	}
}
