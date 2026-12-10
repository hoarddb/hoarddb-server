package wire

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/store"
)

// BUG-1030: a read forwarded to the owner met the same race as a forwarded write (BUG-1028): the
// owner came from the gate's table read and the epoch from the node's identity at send time, so a
// membership round landing between them made the owner refuse the frame (STALE_EPOCH) or answer
// NOT_OWNER, and the read was never sent again. The whole pass, gate included, now runs again.

// racingOwner refuses the first refusals forwards the way an owner one membership round away
// does (every forward when refusals is negative), then answers as u36Forwarder does.
type racingOwner struct {
	u36Forwarder
	raceMu   sync.Mutex
	refusals int
	refusal  *cluster.Error
	sent     int
}

func (o *racingOwner) race() error {
	o.raceMu.Lock()
	defer o.raceMu.Unlock()
	o.sent++
	if o.refusals < 0 || o.sent <= o.refusals {
		return o.refusal
	}
	return nil
}

func (o *racingOwner) sends() int {
	o.raceMu.Lock()
	defer o.raceMu.Unlock()
	return o.sent
}

func (o *racingOwner) ForwardRead(ctx context.Context, owner string, req ReadRequest) (Document, error) {
	if err := o.race(); err != nil {
		return Document{}, err
	}
	return o.u36Forwarder.ForwardRead(ctx, owner, req)
}

func (o *racingOwner) ForwardFieldRead(ctx context.Context, owner string, forwarded FieldForward) (FieldAnswer, error) {
	if err := o.race(); err != nil {
		return FieldAnswer{}, err
	}
	return o.u36Forwarder.ForwardFieldRead(ctx, owner, forwarded)
}

// racedReadCopy is a reader on a node that does not own the world's slot, forwarding to owner.
func racedReadCopy(world *u36World, owner ReadForwarder) *Reader {
	copyTopo := &fakeTopology{committed: testEpoch, self: "n2", members: 3, table: world.fx.topo.table, dbRow: world.fx.topo.dbRow}
	gate := NewReadGate(ReadGateConfig{Topology: copyTopo, Pairs: &cluster.PairSet{}, Clock: fixedClock{}, Lease: world.fx.lease, Schema: world.fx.schema, Slots: world.states})
	return NewReader(ReaderConfig{Gate: gate, KV: world.fx.kv, Holder: world.barrier, PeerReachable: func(uint16, uint64) bool { return true }, Forward: owner, Self: "n2"})
}

func racedReadRefusals() map[string]*cluster.Error {
	return map[string]*cluster.Error{
		"owner fenced the frame": {Code: cluster.CodeStaleEpoch, Message: "the request was forwarded to n1, which is at another epoch than this node"},
		"owner is not the owner": {Code: cluster.CodeNotOwner, Message: "node n1 is not the owner of the slot at its epoch"},
	}
}

// TestAForwardedReadThatRacedAMembershipChangeIsSentAgain: the first two forwards meet the race
// and the third is answered. [BREAK: drop the resend loop in routeRead]
func TestAForwardedReadThatRacedAMembershipChangeIsSentAgain(t *testing.T) {
	for name, refusal := range racedReadRefusals() {
		t.Run(name, func(t *testing.T) {
			world := newU36World(t)
			owner := &racingOwner{refusals: 2, refusal: refusal}
			reader := racedReadCopy(world, owner)
			doc, err := reader.Get(context.Background(), world.slot, testDB, testBucket, world.encID("p1"))
			if err != nil || doc.ServedBy != "n1" || owner.sends() != 3 {
				t.Errorf("after %d forwards the read answered served by %q, err %v; want the third forward's answer", owner.sends(), doc.ServedBy, err)
			}
		})
	}
}

// TestAForwardedFieldReadThatRacedAMembershipChangeIsSentAgain: the same for a store read.
func TestAForwardedFieldReadThatRacedAMembershipChangeIsSentAgain(t *testing.T) {
	for name, refusal := range racedReadRefusals() {
		t.Run(name, func(t *testing.T) {
			world := newU36World(t)
			owner := &racingOwner{refusals: 2, refusal: refusal}
			reader := racedReadCopy(world, owner)
			req := ReadRequest{Slot: world.slot, DBID: testDB, BucketID: testBucket, EncID: world.encID("p1")}
			total, err := reader.CountField(context.Background(), FieldRead{Request: req, FieldID: 4, Engine: store.FieldFIFO})
			if err != nil || total != 42 || owner.sends() != 3 {
				t.Errorf("after %d forwards the count answered %d, err %v; want the third forward's answer", owner.sends(), total, err)
			}
		})
	}
}

// TestAForwardedReadRefusedAfterTheRaceWaitSaysRetry: a race that outlasts the wait is still
// refused, inside the wait's bound, with the owner's own refusal and no marker, and the words say
// to retry, not to refresh the topology.
func TestAForwardedReadRefusedAfterTheRaceWaitSaysRetry(t *testing.T) {
	previous := forwardRaceWait
	forwardRaceWait = 150 * time.Millisecond
	t.Cleanup(func() { forwardRaceWait = previous })
	world := newU36World(t)
	fenced := clientFacing(&cluster.Error{Code: cluster.CodeEpochFenced, Message: "frame at epoch 4, committed 5"}, "n1")
	var refusal *cluster.Error
	if !errors.As(fenced, &refusal) {
		t.Fatalf("clientFacing gave %v, want a cluster error", fenced)
	}
	owner := &racingOwner{refusals: -1, refusal: refusal}
	reader := racedReadCopy(world, owner)
	start := time.Now()
	_, err := reader.Get(context.Background(), world.slot, testDB, testBucket, world.encID("p1"))
	var marker *racedForward
	if err == nil || errors.As(err, &marker) || !strings.Contains(err.Error(), "Retry in a moment") || strings.Contains(strings.ToLower(err.Error()), "refresh the topology") {
		t.Errorf("err = %v, want the owner's own refusal, unmarked, saying to retry", err)
	}
	if owner.sends() < 2 {
		t.Errorf("%d forwards, want the read sent again before it was refused", owner.sends())
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Errorf("the resends ran for %s, want them to end near the 150 ms wait", elapsed)
	}
}

// TestAReadRefusalThatIsNotARaceIsNotSentAgain: UNAVAILABLE (every copy down) is not marked.
func TestAReadRefusalThatIsNotARaceIsNotSentAgain(t *testing.T) {
	world := newU36World(t)
	owner := &racingOwner{refusals: -1, refusal: &cluster.Error{Code: cluster.CodeUnavailable, Message: "owner unreachable"}}
	reader := racedReadCopy(world, owner)
	_, err := reader.Get(context.Background(), world.slot, testDB, testBucket, world.encID("p1"))
	if err == nil || owner.sends() != 1 {
		t.Errorf("%d forwards, err %v; want one forward and the refusal", owner.sends(), err)
	}
}
