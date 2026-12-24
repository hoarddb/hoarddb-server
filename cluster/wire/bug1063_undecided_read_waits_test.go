package wire

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// BUG-1063: a restarted node that has applied its log but whose ownership check has not yet seen
// that state (the undecided window of BUG-0813) refused a DDL declaration read with Held:0: no
// barrier is open, so the BUG-1062 wait found nothing to park on. The window ends by itself, so a
// DDL read waits for it.

// TestADdlDeclarationReadWaitsOutTheUndecidedWindowOfARestart: the undecided cause holds for
// 150 ms with no barrier open; the read must come back a clean miss, not UNAVAILABLE.
func TestADdlDeclarationReadWaitsOutTheUndecidedWindowOfARestart(t *testing.T) {
	rig := newBug0988Rig(t)
	rig.endBarrier()
	var decided atomic.Bool
	time.AfterFunc(150*time.Millisecond, func() { decided.Store(true) })
	cause := func() string {
		if decided.Load() {
			return ""
		}
		return restartUndecidedCause(true, false)
	}
	rig.sender.node.undecidedProbe = cause
	decls := bug1062Declarations(rig)
	decls.miss = func(uint16, uint64) *cluster.Error {
		if cause() == "" {
			return nil
		}
		return &cluster.Error{Code: cluster.CodeUnavailable, Message: "B cannot yet say whether a bucket document exists: " + cause()}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_, found, err := decls.ReadDeclaration(ctx, cluster.Member{ID: "B"}, bug1062Read(t, rig, true))
	if err != nil || found {
		t.Fatalf("a DDL read inside the undecided window answered found %v, err %v; want a clean miss once the window ends", found, err)
	}
}

// TestAWriteInsideTheUndecidedWindowOfARestartWaitsItOut: the reverse-index insert of a create is a
// Sender.Write; inside the undecided window no barrier is open, so the BUG-0988 parking found
// nothing to park on and the write was refused "this node restarted and does not know yet which
// pairs it owns". The window ends by itself, so the write waits for it.
func TestAWriteInsideTheUndecidedWindowOfARestartWaitsItOut(t *testing.T) {
	rig := newBug0988Rig(t)
	rig.endBarrier()
	rig.node.pairs.With(rig.slot, testDB, func(p *cluster.Pair) { p.Flags &^= flagReplayed })
	var decided atomic.Bool
	time.AfterFunc(150*time.Millisecond, func() {
		rig.node.pairs.With(rig.slot, testDB, func(p *cluster.Pair) { p.Flags |= flagReplayed })
		decided.Store(true)
	})
	rig.sender.node.undecidedProbe = func() string {
		if decided.Load() {
			return ""
		}
		return restartUndecidedCause(true, false)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	got := rig.result(rig.start(ctx, "k1", 1, 0))
	if got.err != nil || got.answer.Held {
		t.Fatalf("a write inside the undecided window answered held %v (%s), err %v; want it ordered once the window ends", got.answer.Held, got.answer.HoldCause, got.err)
	}
}
