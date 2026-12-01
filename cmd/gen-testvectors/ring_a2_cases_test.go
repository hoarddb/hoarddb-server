package main

import (
	"regexp"
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"

	hc "github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
)

// ringRequestOf is the request payload bytes of the named ring row.
func ringRequestOf(t *testing.T, name string) []byte {
	t.Helper()
	for _, row := range ringGroupVectors(t) {
		if row.Name == name {
			return ringVectorBytes(t, name, row.Request.PayloadHex)
		}
	}
	t.Fatalf("no ring row is named %q: add it to cmd/gen-testvectors (ring_a2_cases.go) and run 'make vectors'", name)
	return nil
}

// TestMembershipRowsCarryTheKeyID: the Go driver's JoinWithKey and ReplaceNodeWithKey (cut-over gap A7) are held to a
// join with key_id and a replace with accept_loss and key_id, which next's other membership rows do not carry.
func TestMembershipRowsCarryTheKeyID(t *testing.T) {
	join, err := wire.DecodeRingAdmin(ringRequestOf(t, "ring admin: join with a key id"))
	if err != nil || join.Cmd != wire.AdminJoin || join.KeyID == "" || join.AcceptLoss {
		t.Fatalf("the join row decodes to %+v (%v): it needs a key id and no accept_loss", join, err)
	}
	wellFormed := regexp.MustCompile(`^SHA256:[0-9a-f]{64}$`)
	if !wellFormed.MatchString(join.KeyID) {
		t.Fatalf("the join row's key id %q is not the SHA256:<64 hex> form a node prints: a row must not teach a malformed id", join.KeyID)
	}
	replace, err := wire.DecodeRingAdmin(ringRequestOf(t, "ring admin: replace_node with a key id and accepting the loss"))
	if err != nil || replace.Cmd != wire.AdminReplaceNode || replace.KeyID == "" || !replace.AcceptLoss {
		t.Fatalf("the replace row decodes to %+v (%v): it needs a key id and accept_loss", replace, err)
	}
	if !wellFormed.MatchString(replace.KeyID) {
		t.Fatalf("the replace row's key id %q is not the SHA256:<64 hex> form", replace.KeyID)
	}
}

// TestHeapPushRowCarriesPriorityEntryAndElement: the Go driver's PushHeap (cut-over gap A8) is held to a store verb
// push on a heapStore field whose arg is {p, e, v}.
func TestHeapPushRowCarriesPriorityEntryAndElement(t *testing.T) {
	request, err := wire.DecodeRingKeyed(ringRequestOf(t, "ring store: push to a heapStore"))
	if err != nil || len(request.Op.Fields) != 1 || request.Op.Class != hc.OpStoreVerb || request.Op.Fields[0].Verb != hc.VerbPush {
		t.Fatalf("the heap push row decodes to %+v (%v): it needs one store verb push", request.Op, err)
	}
	var arg struct {
		P int64  `bson:"p"`
		E string `bson:"e"`
		V []byte `bson:"v"`
	}
	if err := bson.Unmarshal(request.Op.Fields[0].Value, &arg); err != nil || arg.P != 7 || arg.E != "job-1" || len(arg.V) == 0 {
		t.Fatalf("the heap push arg is %+v (%v): it needs p 7, e job-1 and an element", arg, err)
	}
}
