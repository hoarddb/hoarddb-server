package wire

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// BUG-1006: a database dropped while an operation is parked on a pair hold is answered with
// the release's empty owner, and Handoff.released reads that as every copy of the slot being
// down. The copies are not the reason: the database left the committed state, and no retry
// against 'nodes' can bring it back.

// bug1006Rig parks an operation on a restarted node's pair and then drops the database, with
// no live owner left for the slot at the dropped database's own RF.
func bug1006Rig(t *testing.T) (slot uint16, node *u33Node, db uint64) {
	t.Helper()
	db = u33DB
	before := u33State(5, 1, u33Active("A", "B"), int64(db))
	after := cluster.ClusterState{Epoch: 6, StateSeq: 6,
		Members:  []cluster.Member{u33Member("A", cluster.MemberActive), u33Member("B", cluster.MemberActive), u33Member("Z", cluster.MemberDown)},
		Settings: cluster.Settings{StepDownMs: 1500, HeartbeatMs: 600}}
	// A slot this node owns at the database's RF, whose only copy after the drop is Z, committed
	// down: the arrangement a handoff leaves when the old owner goes down and the database is
	// dropped before the pair settles.
	old, now := cluster.BuildTable(before), cluster.BuildTable(after)
	found := false
	for s := range uint16(barrierSlots) {
		if owner, ok := old.Owner(s, 1); !ok || owner.ID != "B" {
			continue
		}
		if copies := now.Copies(s, 1); len(copies) == 1 && copies[0].ID == "Z" {
			slot, found = s, true
			break
		}
	}
	if !found {
		t.Fatal("no slot is owned by B before the drop and copied by a down member after it")
	}
	node = newU33Node("B")
	node.h = NewHandoff(HandoffConfig{
		Self: "B", Pairs: node.pairs, Link: node.link, CatchUp: node.catch, Drain: node.drain,
		Clock: node.clock, Retry: u33Retry, Restarted: true,
	})
	node.h.MarkLoaded(1000) // the database is older than this process: a restart pair
	node.h.OnEpoch(before)
	if held, decided := node.h.RestartHold(slot, db, 1, 5); !held || !decided {
		t.Fatalf("RestartHold(%d) = %v %v, want an open hold", slot, held, decided)
	}
	return slot, node, db
}

// bug1006DroppedAnswer runs one operation that parks on the pair through the drop, and
// returns the refusal its caller is handed.
func bug1006DroppedAnswer(t *testing.T, read bool) (HoldRelease, error) {
	t.Helper()
	slot, node, db := bug1006Rig(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	type result struct {
		release HoldRelease
		parked  bool
		err     error
	}
	req := HeldRequest{Slot: slot, DB: db, RequestID: [16]byte{0x10, 0x06}, Deadline: 10 * time.Second, Read: read}
	done := make(chan result, 1)
	go func() {
		var got result
		var err error
		if read {
			got.release, err = node.h.Hold(ctx, req)
			got.parked = true
		} else {
			got.release, got.parked, err = node.h.HoldWrite(ctx, req)
		}
		got.err = err
		done <- got
	}()
	deadline := time.Now().Add(5 * time.Second)
	for {
		node.h.mu.Lock()
		hp := node.h.pairs[pairKey{slot, db}]
		parked := hp != nil && len(hp.waiters) == 1
		node.h.mu.Unlock()
		if parked {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the operation never parked on the pair")
		}
		time.Sleep(2 * time.Millisecond)
	}
	dropped := u33State(6, 1, []cluster.Member{
		u33Member("A", cluster.MemberActive), u33Member("B", cluster.MemberActive), u33Member("Z", cluster.MemberDown),
	}, int64(db))
	dropped.Databases = nil // the drop: the database leaves the committed state
	node.h.OnEpoch(dropped)

	select {
	case got := <-done:
		if !got.parked {
			t.Fatalf("the parked operation was answered parked %v, want true", got.parked)
		}
		return got.release, got.err
	case <-time.After(10 * time.Second):
		t.Fatal("the parked operation was never released")
		return HoldRelease{}, nil
	}
}

// TestAParkedWriteOnADroppedDatabaseIsToldTheDatabaseWasDropped: the released write must name
// the drop and the command that lists what exists, not every copy of the slot being down.
func TestAParkedWriteOnADroppedDatabaseIsToldTheDatabaseWasDropped(t *testing.T) {
	bug1006WantsTheDrop(t, false)
}

// TestAParkedReadOnADroppedDatabaseIsToldTheDatabaseWasDropped: the same answer for a read.
func TestAParkedReadOnADroppedDatabaseIsToldTheDatabaseWasDropped(t *testing.T) {
	bug1006WantsTheDrop(t, true)
}

func bug1006WantsTheDrop(t *testing.T, read bool) {
	t.Helper()
	release, err := bug1006DroppedAnswer(t, read)
	t.Logf("released operation: %+v err=%v", release, err)
	var refusal *cluster.Error
	if !errors.As(err, &refusal) || refusal.Code != cluster.CodeUnavailable {
		t.Fatalf("err = %v, want an UNAVAILABLE refusal naming the drop", err)
	}
	if !strings.Contains(refusal.Message, "dropped") {
		t.Fatalf("the refusal %q does not say the database was dropped", refusal.Message)
	}
	if !strings.Contains(refusal.Message, "show databases") {
		t.Fatalf("the refusal %q does not name 'show databases'", refusal.Message)
	}
	if strings.Contains(refusal.Message, "every copy") {
		t.Fatalf("the refusal %q still says every copy is down", refusal.Message)
	}
}
