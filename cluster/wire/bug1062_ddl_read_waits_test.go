package wire

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/store"
)

// BUG-1062: the declaration existence read inside create, alter and drop bucket waits on the
// slot's hold instead of answering UNAVAILABLE (BUG-0988's promise: a create after a restart
// needs no retry), while a client's own read under the same hold still answers UNAVAILABLE
// (BUG-0981). The rig is the new owner B of a moved slot with its barrier open.

// bug1062Declarations is the declaration reader of node B in the rig: its own store, and a miss
// refused for as long as the rig's barrier is open, as Node.missRefusal refuses it for a held pair.
func bug1062Declarations(rig *bug0988Rig) networkDeclarations {
	return networkDeclarations{
		self:  "B",
		local: NewLocalDeclarationReader(rig.fx.kv, "B", ""),
		miss: func(slot uint16, db uint64) *cluster.Error {
			if !rig.node.h.barrierOpen(slot, db) {
				return nil
			}
			return &cluster.Error{Code: cluster.CodeUnavailable, Message: "B cannot yet say whether a bucket document exists in slot: the previous owner has not yet been proved stopped"}
		},
		wait: rig.sender.node.awaitMissHold,
	}
}

func bug1062Read(t *testing.T, rig *bug0988Rig, wait bool) DeclarationRead {
	t.Helper()
	encoded, err := store.EncodeComponent("Ghost")
	if err != nil {
		t.Fatal(err)
	}
	return DeclarationRead{DBID: testDB, DBName: "db", Slot: rig.slot, EncodedID: encoded, WaitOnHold: wait}
}

type bug1062Result struct {
	found bool
	err   error
	took  time.Duration
}

func bug1062Start(ctx context.Context, rig *bug0988Rig, read DeclarationRead) <-chan bug1062Result {
	done := make(chan bug1062Result, 1)
	go func() {
		began := time.Now()
		_, found, err := bug1062Declarations(rig).ReadDeclaration(ctx, cluster.Member{ID: "B"}, read)
		done <- bug1062Result{found, err, time.Since(began)}
	}()
	return done
}

// TestADdlDeclarationReadWaitsOnTheHoldAndThenAnswers: while the barrier is open the read is
// parked; once it ends the read answers a final miss, not UNAVAILABLE. Before the fix the read
// came back UNAVAILABLE at once.
func TestADdlDeclarationReadWaitsOnTheHoldAndThenAnswers(t *testing.T) {
	rig := newBug0988Rig(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	done := bug1062Start(ctx, rig, bug1062Read(t, rig, true))
	deadline := time.Now().Add(5 * time.Second)
	for rig.parked() != 1 {
		select {
		case got := <-done:
			t.Fatalf("a DDL read that met an open hold returned instead of waiting: found %v, err %v", got.found, got.err)
		default:
		}
		if time.Now().After(deadline) {
			t.Fatal("the DDL read was not parked on the hold within 5 s")
		}
		time.Sleep(2 * time.Millisecond)
	}
	rig.endBarrier()
	select {
	case got := <-done:
		if got.err != nil || got.found {
			t.Fatalf("after the hold ended the DDL read answered found %v, err %v; want a clean miss", got.found, got.err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the parked DDL read never returned after the hold ended")
	}
	if parked := rig.parked(); parked != 0 {
		t.Fatalf("%d waiters still listed after the release", parked)
	}
}

// TestADdlDeclarationReadPastItsDeadlineAnswersTheUnavailableText: a hold that outlasts the read's
// deadline leaves the list and the read answers the BUG-0981 refusal, not the Handoff's text.
func TestADdlDeclarationReadPastItsDeadlineAnswersTheUnavailableText(t *testing.T) {
	rig := newBug0988Rig(t)
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	got := <-bug1062Start(ctx, rig, bug1062Read(t, rig, true))
	var refusal *cluster.Error
	if !errors.As(got.err, &refusal) || refusal.Code != cluster.CodeUnavailable || !strings.Contains(refusal.Message, "cannot yet say whether a bucket document exists") {
		t.Fatalf("a DDL read held past its deadline answered found %v, err %v; want the UNAVAILABLE text of a held miss", got.found, got.err)
	}
	if got.took < 100*time.Millisecond {
		t.Fatalf("refused after %s: the read did not wait for its deadline", got.took)
	}
	if parked := rig.parked(); parked != 0 {
		t.Fatalf("%d waiters still listed after the deadline", parked)
	}
}

// TestAClientDeclarationReadUnderTheSameHoldStillAnswersUnavailable is the control: a read that
// does not ask to wait is refused at once and parks nothing.
func TestAClientDeclarationReadUnderTheSameHoldStillAnswersUnavailable(t *testing.T) {
	rig := newBug0988Rig(t)
	got := <-bug1062Start(context.Background(), rig, bug1062Read(t, rig, false))
	var refusal *cluster.Error
	if !errors.As(got.err, &refusal) || refusal.Code != cluster.CodeUnavailable {
		t.Fatalf("a client's read under a hold answered found %v, err %v; want UNAVAILABLE", got.found, got.err)
	}
	if got.took > 2*time.Second || rig.parked() != 0 {
		t.Fatalf("a client's read waited %s and left %d parked; it must answer at once", got.took, rig.parked())
	}
}

// bug1062Capture records the DeclarationRead it was asked.
type bug1062Capture struct{ last DeclarationRead }

func (c *bug1062Capture) ReadDeclaration(_ context.Context, _ cluster.Member, read DeclarationRead) (map[uint16][]byte, bool, error) {
	c.last = read
	return nil, false, nil
}

func (c *bug1062Capture) ReadBucketName(context.Context, cluster.Member, DeclarationRead) (string, bool, error) {
	return "", false, nil
}

// TestOnlyTheFetcherReadForADdlAsksToWait: Fetcher.Read (create, alter, drop) sets WaitOnHold and
// Fetcher.Lookup (the client's read) does not.
func TestOnlyTheFetcherReadForADdlAsksToWait(t *testing.T) {
	rig := newBug0988Rig(t)
	capture := &bug1062Capture{}
	fetcher := NewFetcher(FetcherConfig{
		Topology: rig.fx.topo, Reader: capture,
		DatabaseName: func(uint64) (string, bool) { return "db", true },
		Published:    func(uint64) int64 { return 1 },
	})
	if _, _, found, err := fetcher.Read(context.Background(), testDB, "Ghost"); err != nil || found || !capture.last.WaitOnHold {
		t.Fatalf("Fetcher.Read: found %v, err %v, WaitOnHold %v; want a miss that asked to wait", found, err, capture.last.WaitOnHold)
	}
	capture.last = DeclarationRead{}
	if _, err := fetcher.Lookup(context.Background(), testDB, "Ghost", 1); !errors.Is(err, ErrBucketNotFound) || capture.last.WaitOnHold {
		t.Fatalf("Fetcher.Lookup: err %v, WaitOnHold %v; want not found, no wait", err, capture.last.WaitOnHold)
	}
}

// TestADdlReadReleasedToAnotherOwnerAnswersUnavailableNotAMiss: on the old owner A of a move to B
// the DDL read parks on the sending hold; when READY releases it, A no longer owns the slot, so
// its own store's miss says nothing about a bucket B may hold. The read must stay UNAVAILABLE
// (a retry is safe), never a clean miss that lets a create go ahead over an existing bucket.
func TestADdlReadReleasedToAnotherOwnerAnswersUnavailableNotAMiss(t *testing.T) {
	sender, slots := u33Sending(t)
	slot := slots[0]
	node := &Node{handoff: sender.h}
	decls := networkDeclarations{
		self:  "A",
		local: NewLocalDeclarationReader(newFixture(t).kv, "A", ""),
		// As Node.missRefusal after the release: a node that no longer sends or owns the pair
		// has no cause to refuse, so its miss reads as final.
		miss: func(slot uint16, db uint64) *cluster.Error {
			if u33Flags(sender.pairs, slot)&flagSending == 0 {
				return nil
			}
			return &cluster.Error{Code: cluster.CodeUnavailable, Message: "A cannot yet say whether a bucket document exists: its pair is handing over"}
		},
		wait: node.awaitMissHold,
	}
	encoded, err := store.EncodeComponent("Ghost")
	if err != nil {
		t.Fatal(err)
	}
	type answer struct {
		found bool
		err   error
	}
	done := make(chan answer, 1)
	go func() {
		_, found, err := decls.ReadDeclaration(context.Background(), cluster.Member{ID: "A"},
			DeclarationRead{DBID: u33DB, DBName: "db", Slot: slot, EncodedID: encoded, WaitOnHold: true})
		done <- answer{found, err}
	}()
	u33WaitParked(t, sender, slot, 1)
	u33Ready(t, sender, "B", 2, cluster.Position{Epoch: 1, Seq: 0}, slot)
	select {
	case got := <-done:
		var refusal *cluster.Error
		if got.found || !errors.As(got.err, &refusal) || refusal.Code != cluster.CodeUnavailable {
			t.Fatalf("a DDL read released to the new owner answered found %v, err %v; want UNAVAILABLE", got.found, got.err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the parked DDL read never returned after READY")
	}
}
