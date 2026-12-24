package wire

import (
	"context"
	"errors"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/storage"
)

// refusedPinnedFromMember is the receiver's re-check of a SLOT_LIST or FORWARD_READ that carries a
// dump snapshot: a member sends one only at cluster version 8, so one that arrives below it is
// refused with RequireFeature's text and nothing is read. Nil for a plain read.
func (n *Node) refusedPinnedFromMember(snapshot [16]byte) *cluster.Error {
	if snapshot == ([16]byte{}) {
		return nil
	}
	err := cluster.RequireFeature(n.raft.ClusterVersion(), cluster.FeatureDumpSnapshot)
	var refusal *cluster.Error
	if errors.As(err, &refusal) {
		return refusal
	}
	return nil
}

// readPin is one pinned read's hold on this node's pin: the registry, the pin, the snapshot lent to
// the read and its release. The zero readPin is an unpinned read.
type readPin struct {
	pins     *DumpPins
	pin      *dumpPin
	snapshot storage.KVSnapshot
	release  func()
}

// pinFor acquires the pin a pinned read names on this node: refused when this node holds none,
// for another user at the entry and outside its databases, or with the end's refusal when it
// must end now. A member's frame skips the user check, its entry having made it. A node with no
// registry holds no pin.
func pinFor(pins *DumpPins, self string, req ReadRequest) (readPin, error) {
	if !req.Pinned() {
		return readPin{}, nil
	}
	if pins == nil {
		return readPin{}, dumpPinEnded(self, req.Snapshot, dumpPinEnd{})
	}
	pin, snapshot, release, err := pins.acquire(req.Snapshot, req.DBID, req.User, req.FromNode)
	if err != nil {
		return readPin{}, err
	}
	if hook := dumpPinAfterAcquire.Load(); hook != nil {
		(*hook)()
	}
	return readPin{pins: pins, pin: pin, snapshot: snapshot, release: release}, nil
}

// done ends the read's use of the pin; a second call does nothing.
func (p readPin) done() {
	if p.release != nil {
		p.release()
	}
}

// confirm is the last check of a pinned read, after the gate's last look: nil for an unpinned one.
func (p readPin) confirm() error {
	if p.pin == nil {
		return nil
	}
	return p.pins.confirm(p.pin)
}

// held refuses a pinned read the gate found held, ending the pin (DumpPins.heldAt).
func (p readPin) held(slot uint16, db uint64) error {
	return p.pins.heldAt(p.pin, slot, db)
}

// pinsOf is the registry a Reader or a SlotScanner reads through, nil when it has none.
func pinsOf(pins func() *DumpPins) *DumpPins {
	if pins == nil {
		return nil
	}
	return pins()
}

// readWall is the wall clock an expire time is judged at for a read on snapshot: the pin's open
// for a pinned read, else clock.
func readWall(snapshot storage.KVSnapshot, clock func() int64) int64 {
	if pinned, ok := snapshot.(pinnedSnapshot); ok {
		return pinned.wall
	}
	return clockOrSystem(clock)()
}

// pinRead is what an entry adds to a read it sends through a dump snapshot: the session id and
// the session user the pin's own is checked against. The zero pinRead is an unpinned read.
type pinRead struct {
	snapshot [16]byte
	user     string
}

// pinReadOf is the pinRead of a client read that carries options, with the session's user.
func pinReadOf(ctx context.Context, options RingReadOptions) pinRead {
	if !options.Pinned() {
		return pinRead{}
	}
	return pinRead{snapshot: options.Snapshot, user: ringDumpUser(ctx)}
}

// onto returns req read through the pin.
func (p pinRead) onto(req ReadRequest) ReadRequest {
	req.Snapshot, req.User = p.snapshot, p.user
	return req
}

// dumpPins is the node's dump snapshot registry, nil on a node that is not a ring member.
func (n *Node) dumpPins() *DumpPins {
	if n.cl == nil {
		return nil
	}
	return n.cl.dumps
}
