package wire

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/storage"
	"github.com/hoarddb/hoarddb-server/transport"
)

// serveCatchUpBytes sends body as a CATCHUP_REQ from requester to the fixture's serving node n1, over
// a log whose read never ends until stopAfter. It returns what serveCatchUp returned and how long it
// took. The body is raw bytes so a test names the kind byte itself.
func (c *catchUpPinNode) serveCatchUpBytes(slot uint16, requester string, body []byte, stopAfter time.Duration) (time.Duration, error) {
	c.t.Helper()
	repl := c.node.cl.repl
	repl.cfg.Pairs.With(slot, t2DB, func(pair *cluster.Pair) { pair.AppliedPos = cluster.Position{Epoch: 3, Seq: 9} })
	stop := make(chan struct{})
	repl.cfg.Log = &endlessLog{Log: repl.cfg.Log, stop: stop, other: storage.PositionKey(slot+1, t2DB, storage.LogPosition(cluster.Position{Epoch: 3, Seq: 1}))}
	timer := time.AfterFunc(stopAfter, func() { close(stop) })
	defer timer.Stop()
	env := transport.Envelope{Epoch: 3, Slot: slot, DBID: t2DB}
	started := time.Now()
	_, err := c.node.serveCatchUp(context.WithoutCancel(c.t.Context()), transport.Handshake{NodeID: requester}, env, body)
	return time.Since(started), err
}

// catchUpBodyOf is the 25-byte form of CATCHUP_REQ with kind as its last byte.
func catchUpBodyOf(kind byte) []byte {
	return append(EncodeCatchUpReqBody(CatchUpRequest{From: cluster.Position{Epoch: 3, Seq: 1}}), kind)
}

// TestACopyServingAnotherCopysCatchUpReadsForTheServeBound is BUG-1027: a copy that is not the pair's
// owner serves a copy's catch-up (the source chooser picks the copy with the highest position), and
// the read is bounded by catchUpServeTimeout, which the copy waits for, not by linkCallTimeout.
// [BREAK: catchUpReadBound ignores the kind]
func TestACopyServingAnotherCopysCatchUpReadsForTheServeBound(t *testing.T) {
	c := newCatchUpPinNode(t)
	slot := c.slotOwnedBy("n2", "n2", t2DB) // n1, the serving node, holds the pair as a copy
	took, err := c.serveCatchUpBytes(slot, "n2", catchUpBodyOf(byte(CatchUpKindCopy)), linkCallTimeout+time.Second)
	if !errors.Is(err, errEndlessLogStopped) {
		t.Fatalf("a copy's read for a copy's catch-up ended after %s with %v, want it read until the log ended at %s", took.Round(time.Millisecond), err, linkCallTimeout+time.Second)
	}
}

// TestAShortCatchUpKeepsTheLinkBoundOnTheOwner: the handoff's catch-up is served by the old owner
// before it has applied the commit, inside a 250 ms caller budget, so the read stays at
// linkCallTimeout even where the node believes it is the owner.
// [BREAK: rule 3 falls through to the owner rule]
func TestAShortCatchUpKeepsTheLinkBoundOnTheOwner(t *testing.T) {
	c := newCatchUpPinNode(t)
	slot := c.slotOwnedBy("n1", "n2", t2DB)
	took, err := c.serveCatchUpBytes(slot, "n2", catchUpBodyOf(byte(CatchUpKindShort)), catchUpServeTimeout+linkCallTimeout)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("a short catch-up served by the owner ended with %v after %s, want its own deadline", err, took.Round(time.Millisecond))
	}
	if took < linkCallTimeout/2 || took > linkCallTimeout+time.Second {
		t.Fatalf("a short catch-up was read for %s, want about %s", took.Round(time.Millisecond), linkCallTimeout)
	}
}

// TestACatchUpRequestWithoutAKindKeepsTodaysBound: the 24-byte form of a sender below cluster version
// 8 is served by today's rule, so the owner reads for its copy past the link bound and a non-owner is
// cut at it. [GUARD: the unstated kind takes another rule]
func TestACatchUpRequestWithoutAKindKeepsTodaysBound(t *testing.T) {
	body := EncodeCatchUpReqBody(CatchUpRequest{From: cluster.Position{Epoch: 3, Seq: 1}})
	t.Run("the owner", func(t *testing.T) {
		c := newCatchUpPinNode(t)
		slot := c.slotOwnedBy("n1", "n2", t2DB)
		took, err := c.serveCatchUpBytes(slot, "n2", body, linkCallTimeout+time.Second)
		if !errors.Is(err, errEndlessLogStopped) {
			t.Fatalf("the owner's read without a kind ended after %s with %v, want it read past %s", took.Round(time.Millisecond), err, linkCallTimeout)
		}
	})
	t.Run("a non-owner", func(t *testing.T) {
		c := newCatchUpPinNode(t)
		slot := c.slotOwnedBy("n2", "n2", t2DB)
		took, err := c.serveCatchUpBytes(slot, "n2", body, catchUpServeTimeout)
		if !errors.Is(err, context.DeadlineExceeded) || took > linkCallTimeout+time.Second {
			t.Fatalf("a non-owner's read without a kind ended with %v after %s, want its deadline at %s", err, took.Round(time.Millisecond), linkCallTimeout)
		}
	})
}

// TestTheCatchUpReadBoundNeverCutsALongCallerOrOutlastsAShortOne is the invariant of BUG-1027: a
// source reads for no less than a copy-queue caller waits and no longer than a handoff or seed-round
// caller waits, whoever the source is. The oracle is written from the caller's side (what it waits),
// not from the server's rule, and every combination of kind, ownership and seed pin is run.
// [BREAK: catchUpReadBound ignores the kind] [BREAK: the pin check moves below the kind check]
func TestTheCatchUpReadBoundNeverCutsALongCallerOrOutlastsAShortOne(t *testing.T) {
	c := newCatchUpPinNode(t)
	ownedByServer := c.slotOwnedBy("n1", "n2", t2DB)
	ownedByOther := c.slotOwnedBy("n2", "n2", t2DB)
	pinned := c.slotOwnedBy("n1", "n2", t2DB+1) // a slot of another database, pinned for the requester below
	c.pin("n2", pinned, t2DB+1, 7)
	for _, kind := range []CatchUpKind{CatchUpKindUnstated, CatchUpKindCopy, CatchUpKindShort} {
		for _, tc := range []struct {
			name string
			slot uint16
			db   uint64
		}{{"owner", ownedByServer, t2DB}, {"non-owner", ownedByOther, t2DB}, {"seed pin holder", pinned, t2DB + 1}} {
			got := c.node.catchUpReadBound(CatchUpRequest{Slot: tc.slot, DB: tc.db, Node: "n2", Kind: kind})
			var want time.Duration
			switch {
			case tc.name == "seed pin holder", kind == CatchUpKindShort:
				want = linkCallTimeout // the pinned round and the handoff are waited for 2 s or less
			case kind == CatchUpKindCopy, kind == CatchUpKindUnstated && tc.name == "owner":
				want = catchUpServeTimeout // a copy-queue caller waits 12 s; today's owner rule for the old form
			default:
				want = linkCallTimeout // the old form served by a non-owner
			}
			if got != want {
				t.Errorf("kind %d, %s: the read is bounded by %s, want %s", kind, tc.name, got, want)
			}
		}
	}
}
