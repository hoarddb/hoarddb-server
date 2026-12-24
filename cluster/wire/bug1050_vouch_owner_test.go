package wire

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
	"github.com/hoarddb/hoarddb-server/storage"
	"github.com/hoarddb/hoarddb-server/store"
	"github.com/hoarddb/hoarddb-server/transport"
)

// vouchOwnerWait is how long a test waits for an answer that must not come yet, and for one that must.
const (
	vouchOwnerQuiet = 150 * time.Millisecond
	vouchOwnerLimit = 10 * time.Second
)

// vouchOwner is a node that owns the declaration of User, with the frame of a read of it.
type vouchOwner struct {
	t     *testing.T
	node  *Node
	dbID  uint64
	slot  uint16
	encID []byte
}

func newVouchOwner(t *testing.T) *vouchOwner {
	t.Helper()
	rig := newU40Rig(t)
	encID, err := store.EncodeComponent("User")
	if err != nil {
		t.Fatal(err)
	}
	return &vouchOwner{
		t: t, node: rig.node, dbID: rig.dbID, encID: encID,
		slot: storage.SlotOf(storage.PlacementKey(u30iDB, "_buckets", encID)),
	}
}

func (o *vouchOwner) published() int64 { return o.node.topology.Published(o.dbID) }

// frame is the FORWARD_READ of the declaration: sub-kind 4 asking for asked, or sub-kind 1.
func (o *vouchOwner) frame(vouched bool, asked int64) (transport.Envelope, []byte) {
	o.t.Helper()
	body, err := EncodeForwardReadBody(ForwardReadBody{Stored: !vouched, Vouched: vouched, Asked: asked,
		Req: ReadRequest{BucketID: store.BucketsBucketID, ID: "User", EncID: o.encID, Hop: 1}})
	if err != nil {
		o.t.Fatal(err)
	}
	return transport.Envelope{Slot: o.slot, DBID: o.dbID, Epoch: uint64(o.node.topology.Committed())}, body
}

// vouchedAnswer is a decoded reply of either sub-kind (vouched is machine.NoVouch for sub-kind 1).
type vouchedAnswer struct {
	stored  map[uint16][]byte
	found   bool
	vouched int64
	err     error
}

func (o *vouchOwner) serve(vouched bool, asked int64) vouchedAnswer {
	env, body := o.frame(vouched, asked)
	reply, err := o.node.serveForwardRead(context.Background(), env, body)
	if err != nil {
		return vouchedAnswer{err: err}
	}
	if !vouched {
		stored, found, err := DecodeForwardReadStored(reply.Body)
		return vouchedAnswer{stored: stored, found: found, vouched: machine.NoVouch, err: err}
	}
	stored, found, answered, err := DecodeForwardReadVouched(reply.Body)
	return vouchedAnswer{stored: stored, found: found, vouched: answered, err: err}
}

// serveAsync runs serve and delivers its answer on the channel.
func (o *vouchOwner) serveAsync(vouched bool, asked int64) <-chan vouchedAnswer {
	answers := make(chan vouchedAnswer, 1)
	go func() { answers <- o.serve(vouched, asked) }()
	return answers
}

// holdPair runs a section on the declaration's pair that stays open until the returned release is called.
func (o *vouchOwner) holdPair(inSection func()) (release func()) {
	entered, leave, left := make(chan struct{}), make(chan struct{}), make(chan struct{})
	go func() {
		defer close(left)
		o.node.pairs.With(o.slot, o.dbID, func(*cluster.Pair) {
			if inSection != nil {
				inSection()
			}
			close(entered)
			<-leave
		})
	}()
	<-entered
	var released atomic.Bool
	release = func() {
		if released.CompareAndSwap(false, true) {
			close(leave)
			<-left
		}
	}
	o.t.Cleanup(release)
	return release
}

func (o *vouchOwner) mustAnswerAtOnce(answers <-chan vouchedAnswer, what string) vouchedAnswer {
	o.t.Helper()
	select {
	case answer := <-answers:
		if answer.err != nil {
			o.t.Fatalf("%s: %v", what, answer.err)
		}
		return answer
	case <-time.After(vouchOwnerLimit):
		o.t.Fatalf("%s did not answer while the declaration's pair section was held", what)
		return vouchedAnswer{}
	}
}

// TestTheOwnerVouchesAtItsPublishedVersionUnderThePairLock: the vouch and the
// read are one section.
func TestTheOwnerVouchesAtItsPublishedVersionUnderThePairLock(t *testing.T) {
	owner := newVouchOwner(t)
	published := owner.published()
	release := owner.holdPair(nil)

	// Below asked: at once, while the section is held, naming what it has applied and no more.
	behind := owner.mustAnswerAtOnce(owner.serveAsync(true, published+1), "a vouched read asking for a version above the owner's")
	if behind.found || len(behind.stored) != 0 || behind.vouched != published {
		t.Errorf("at-once answer = found %v, %d fields, vouched %d; want a miss with no fields, vouched %d (below asked %d)",
			behind.found, len(behind.stored), behind.vouched, published, published+1)
	}
	// Sub-kind 1 never takes the pair's lock.
	plain := owner.mustAnswerAtOnce(owner.serveAsync(false, 0), "the sub-kind 1 read")
	if !plain.found {
		t.Error("the sub-kind 1 read found no declaration")
	}

	// At or below the published version the read waits for the section, then vouches for it.
	answers := owner.serveAsync(true, published)
	select {
	case answer := <-answers:
		t.Fatalf("a vouched read at the published version answered while the pair's section was held: %+v", answer)
	case <-time.After(vouchOwnerQuiet):
	}
	release()
	vouched := owner.mustAnswerAtOnce(answers, "the vouched read after the section ended")
	if !vouched.found || vouched.vouched != published {
		t.Errorf("vouched answer = found %v, vouched %d; want the declaration vouched at %d", vouched.found, vouched.vouched, published)
	}
}

// TestTheVouchedSnapshotIsTakenInsideTheHold: a table staged by a section that was running when the read
// arrived is in the answer, because the snapshot is taken only once the section has ended.
func TestTheVouchedSnapshotIsTakenInsideTheHold(t *testing.T) {
	stagedField := uint16(900)
	owner := newVouchOwner(t)
	published := owner.published()
	release := owner.holdPair(nil)
	answers := owner.serveAsync(true, published)
	select {
	case answer := <-answers:
		t.Fatalf("the read answered inside the section: %+v", answer)
	case <-time.After(vouchOwnerQuiet):
	}

	// The section stages its table after the read is already waiting for it.
	batch := owner.node.kv.NewBatch()
	key := storage.Key(owner.slot, owner.dbID, store.BucketsBucketID, storage.NSDocuments, owner.encID, []byte{byte(stagedField >> 8), byte(stagedField)})
	if err := batch.Set(key, []byte("staged")); err != nil {
		t.Fatal(err)
	}
	if err := batch.Commit(true); err != nil {
		t.Fatal(err)
	}
	release()

	answer := owner.mustAnswerAtOnce(answers, "the vouched read after the section ended")
	if string(answer.stored[stagedField]) != "staged" {
		t.Errorf("the answer lacks the table staged inside the hold: fields %v", answer.stored)
	}
}

// fakeHeldPairs is a PairSet whose pair is dropped and made again: WithHeld refuses while a replacement
// entry is in the map, which is how a section that began on the old entry looks to a late reader.
type fakeHeldPairs struct {
	refusals int // WithHeld refuses this many times, then runs fn
	absent   bool
	held     int
	asked    int
}

func (p *fakeHeldPairs) WithHeld(_ uint16, _ uint64, fn func(*cluster.Pair)) bool {
	p.asked++
	if p.held < p.refusals {
		p.held++
		return false
	}
	fn(&cluster.Pair{})
	return true
}

func (p *fakeHeldPairs) Holds(uint16, uint64) bool { return !p.absent }

func (o *vouchOwner) readerOver(pairs heldPairs) *LocalDeclarationReader {
	return NewLocalDeclarationReader(o.node.kv, o.node.cfg.NodeID, "").WithVouch(pairs, func(uint64) int64 { return o.published() }, nil)
}

func (o *vouchOwner) read(reader *LocalDeclarationReader, asked int64) (VouchedRead, error) {
	return reader.ReadVouched(context.Background(), cluster.Member{ID: o.node.cfg.NodeID},
		DeclarationRead{DBID: o.dbID, Slot: o.slot, EncodedID: o.encID}, asked)
}

// TestTheOwnerAnswersAPairItDoesNotHoldWithoutALock: with no entry for the pair the answer is a plain
// snapshot, and it creates no entry.
func TestTheOwnerAnswersAPairItDoesNotHoldWithoutALock(t *testing.T) {
	owner := newVouchOwner(t)
	pairs := &fakeHeldPairs{refusals: 1 << 30, absent: true}
	answer, err := owner.read(owner.readerOver(pairs), owner.published())
	if err != nil {
		t.Fatal(err)
	}
	if !answer.Found || answer.Vouched != owner.published() {
		t.Errorf("answer = found %v vouched %d, want the declaration vouched at %d", answer.Found, answer.Vouched, owner.published())
	}
	if pairs.asked != 1 {
		t.Errorf("a pair absent from the map was locked for %d times, want one look at WithHeld and no retry", pairs.asked)
	}

	// The real set: a pair this node never held stays unheld after the read.
	freshSlot := owner.slot + 1
	read := DeclarationRead{DBID: owner.dbID, Slot: freshSlot, EncodedID: owner.encID}
	if _, err := owner.readerOver(owner.node.pairs).ReadVouched(context.Background(), cluster.Member{ID: owner.node.cfg.NodeID}, read, owner.published()); err != nil {
		t.Fatal(err)
	}
	if owner.node.pairs.Holds(freshSlot, owner.dbID) {
		t.Error("a vouched read created an entry for a pair the node does not hold")
	}
}

// TestADroppedAndRecreatedPairIsReadAgain: an entry that was dropped and made again is looked up again,
// and a pair that never settles ends in UNAVAILABLE after a bounded number of tries.
func TestADroppedAndRecreatedPairIsReadAgain(t *testing.T) {
	owner := newVouchOwner(t)

	pairs := &fakeHeldPairs{refusals: 3}
	answer, err := owner.read(owner.readerOver(pairs), owner.published())
	if err != nil || !answer.Found {
		t.Fatalf("a pair recreated three times: found %v, %v", answer.Found, err)
	}
	if pairs.asked != 4 {
		t.Errorf("WithHeld was tried %d times, want 4 (three refusals, then the held section)", pairs.asked)
	}

	stuck := &fakeHeldPairs{refusals: 1 << 30}
	_, err = owner.read(owner.readerOver(stuck), owner.published())
	var refusal *cluster.Error
	if !errors.As(err, &refusal) || refusal.Code != cluster.CodeUnavailable {
		t.Fatalf("a pair that never settles gave %v, want UNAVAILABLE", err)
	}
	if stuck.asked != vouchedHoldRetries {
		t.Errorf("WithHeld was tried %d times, want the bound of %d", stuck.asked, vouchedHoldRetries)
	}
}
