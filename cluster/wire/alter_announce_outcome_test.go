package wire

import (
	"context"
	"sync/atomic"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
	"github.com/hoarddb/hoarddb-server/transport"
)

// bumpFlag commits the bump for real and then raises its flag.
type bumpFlag struct {
	SchemaBumper
	bumped *atomic.Bool
}

func (b bumpFlag) BumpSchema(ctx context.Context, dbID uint64, from, to int64, note cluster.BumpNote) error {
	err := b.SchemaBumper.BumpSchema(ctx, dbID, from, to, note)
	if err == nil {
		b.bumped.Store(true)
	}
	return err
}

// hiddenPending reads the declaration and, once hide is set, leaves its pending table out.
type hiddenPending struct {
	DeclarationSource
	hide *atomic.Bool
}

func (h hiddenPending) Read(ctx context.Context, dbID uint64, name string) (machine.Declaration, []byte, bool, error) {
	decl, swept, found, err := h.DeclarationSource.Read(ctx, dbID, name)
	if h.hide.Load() {
		decl.Pending = nil
	}
	return decl, swept, found, err
}

// TestAnAlterWhoseAnnounceBumpCommittedIsUnknownWhenALaterAttemptIsHeld: a repeat that finds its change in
// force runs no write, so the announce bump is its first committed step. The confirm after it reads a
// declaration without the table (the fixture hides the pending table once the bump committed), so a second
// attempt runs and its declaration write is held, which on its own says not_applied. The bump already
// committed: unknown.
//
// [RED when the committedStep after the announce bump is removed: the hold's not_applied stands]
func TestAnAlterWhoseAnnounceBumpCommittedIsUnknownWhenALaterAttemptIsHeld(t *testing.T) {
	node, _ := u30iFresh(t)
	ctx := context.Background()
	base := node.alterer.cfg
	node.alterer = NewAlterBucket(base)
	if _, err := node.CreateBucket(ctx, u30iDB, "Announced", Field{Name: "Name", Type: "string"}); err != nil {
		t.Fatal(err)
	}
	request := RingAdminRequest{Cmd: AdminAlterBucket, Database: u30iDB, Bucket: "Announced", Add: []RingAdminField{{Name: "Extra", Type: "string"}}, Drop: []string{}}
	if reply := adminFrame(t, node, request); reply.Opcode != transport.OpRingReply {
		t.Fatalf("the first alter answered %s %x", reply.Opcode, reply.Payload)
	}
	var bumped atomic.Bool
	config := base
	config.Bumper = bumpFlag{SchemaBumper: base.Bumper, bumped: &bumped}
	config.Declarations = hiddenPending{DeclarationSource: base.Declarations, hide: &bumped}
	config.Sender = &outcomeSender{inner: nodeSender{node: node}, script: heldAt(0)}
	node.alterer = NewAlterBucket(config)
	requireOutcome(t, adminFrame(t, node, request), "unknown")
	if !bumped.Load() {
		t.Fatal("the repeat committed no bump, so the fixture did not reach the announce path")
	}
}
