package wire

import (
	"context"
	"sync"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster/machine"
)

// TestADropStepAnsweredUnknownIsRepeated: every step of a drop is a read-modify-write checked at
// the owner under the pair's lock, so an owner that answers one step unknown (it is stopping, it
// lost ownership, its lease lapsed) is asked again, and the drop finishes without the caller
// seeing the unknown outcome. Both halves of unknown are covered: the step applied before the
// answer, and the step never applied.
//
// [RED on the base: the drop returns "the swept bitmap ... has an unknown outcome" (BUG-1156)]
func TestADropStepAnsweredUnknownIsRepeated(t *testing.T) {
	for _, row := range []struct {
		name    string
		kind    RewriteKind
		applied bool
	}{
		{name: "the swept bitmap applied, then answered unknown", kind: RewriteDropSwept, applied: true},
		{name: "the swept bitmap answered unknown without applying", kind: RewriteDropSwept},
		{name: "the dropping marker applied, then answered unknown", kind: RewriteDropMarker, applied: true},
		{name: "the reverse-index marker answered unknown without applying", kind: RewriteDropReverseUpsert},
		{name: "the declaration delete applied, then answered unknown", kind: RewriteDropDeclarationDelete, applied: true},
		{name: "the reverse-index delete answered unknown without applying", kind: RewriteDropReverseDelete},
	} {
		t.Run(row.name, func(t *testing.T) {
			rig := newU42Rig(t)
			orderKeys := rig.keys(rig.orderBucket())
			var once sync.Once
			config := rig.drop.cfg
			var answered bool
			inner := rig.sender
			config.Sender = senderFunc(func(ctx context.Context, req WriteRequest) (WriteAnswer, error) {
				hit := false
				if req.RewriteSpec != nil && req.RewriteSpec.Kind == row.kind {
					once.Do(func() { hit = true })
				}
				if !hit {
					return inner.Write(ctx, req)
				}
				answered = true
				if !row.applied {
					return WriteAnswer{Outcome: machine.OutcomeUnknown}, nil
				}
				answer, err := inner.Write(ctx, req)
				if err != nil {
					return answer, err
				}
				answer.Outcome = machine.OutcomeUnknown
				return answer, nil
			})
			rig.drop = NewDropBucket(config)
			if err := rig.drop.Run(context.Background(), rig.dbID, "User"); err != nil {
				t.Fatalf("the drop whose %s step was answered unknown once failed: %v", row.name, err)
			}
			if !answered {
				t.Fatalf("the drop never sent a step of kind %d", row.kind)
			}
			rig.wantGone(orderKeys)
		})
	}
}

// senderFunc adapts a function to Sender.
type senderFunc func(ctx context.Context, req WriteRequest) (WriteAnswer, error)

func (f senderFunc) Write(ctx context.Context, req WriteRequest) (WriteAnswer, error) {
	return f(ctx, req)
}
