package wire

import (
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
)

// BUG-1188 part 2: the owner has never read this bucket's declaration and is one publish behind the
// entry node. The entry node built the write under the declaration version testSeen+1, which adds
// field 4; the owner's refetch returns that declaration as a pending table and its own published
// version is still testSeen. The re-admission used to replace the request's seen with the owner's,
// so the fence judged the write under the older table and refused the new field as not declared.

// lateFieldRequest is a write built under the declaration after an alter that added field 4.
func lateFieldRequest(fx *fixture, id string) WriteRequest {
	fx.schema.cold = true
	fx.schema.decl.Pending = &machine.Pending{Version: testSeen + 1, Table: machine.FieldTable{NextFieldID: 5, Entries: []machine.FieldEntry{
		{ID: 1, Type: "any", Name: "_id_"}, {ID: 2, Type: "string", Name: "Name"}, {ID: 3, Type: "int", Name: "Age"}, {ID: 4, Type: "string", Name: "Late"},
	}}}
	req := fx.request(testSlot, id)
	req.FromNode, req.FrameEpoch = true, testEpoch
	req.Op.DeclVersion, req.Op.SchemaVersionSeen = testSeen+1, testSeen+1
	req.Op.Fields = append(req.Op.Fields, cluster.FieldOp{FieldID: 4, Value: []byte{0x02, 2, 0, 0, 0, 'x', 0}})
	return req
}

// TestAColdOwnerBehindTheWritersDeclarationWaitsForItsPublish: the owner publishes the alter a moment
// after the write arrives, and the write is ordered under the declaration it was built against.
func TestAColdOwnerBehindTheWritersDeclarationWaitsForItsPublish(t *testing.T) {
	fx := newFixture(t)
	req := lateFieldRequest(fx, "p1")
	fx.schema.beforeView = func(n int, s *fakeSchema) {
		if s.refetches > 0 && n >= 8 {
			s.published = testSeen + 1
		}
	}
	answer, err := fx.w.Write(t.Context(), req)
	if err != nil {
		t.Fatalf("a write built under the alter was refused while the cold owner caught up: %v", err)
	}
	if answer.Pos.Seq != 1 || len(fx.logged()) != 1 {
		t.Fatalf("position %s, %d log entries, want 1:1", answer.Pos, len(fx.logged()))
	}
}

// TestAColdOwnerThatNeverPublishesTheWritersDeclarationIsUnavailableNotUndeclared: past the bound the
// refusal is the schema-lag class, never "field not declared", and nothing is logged.
func TestAColdOwnerThatNeverPublishesTheWritersDeclarationIsUnavailableNotUndeclared(t *testing.T) {
	fx := newFixture(t)
	previous := ownerBehindWait
	ownerBehindWait = 30 * time.Millisecond
	t.Cleanup(func() { ownerBehindWait = previous })
	_, err := fx.w.Write(t.Context(), lateFieldRequest(fx, "p1"))
	if err == nil || codeOf(t, err) == cluster.CodeFieldType {
		t.Fatalf("err = %v, want the schema-lag refusal and not FIELD_TYPE: the field is declared, the owner is behind", err)
	}
	if len(fx.logged()) != 0 {
		t.Fatal("the refused write reached the log")
	}
}
