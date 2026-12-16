package wire

import (
	"context"
	"errors"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
)

// TestADropsOwnSweepDoesNotFailOnTheSweptHook pins BUG-1152: a synchronous drop sweeps its
// slots with SweepBucket, and the last record of the bucket on this node runs the loop's swept
// hook (finishSwept). That hook's reads and deletes are bounded at linkCallTimeout, and under
// load one ran out; its error reached the drop's caller as a failed drop although the drop goes
// on to free the name itself, under the caller's own deadline. The hook's failure must keep the
// record for the loop and leave the drop's sweep a success.
func TestADropsOwnSweepDoesNotFailOnTheSweptHook(t *testing.T) {
	rig := newU43Rig(t)
	errHook := errors.New("the declaration's owner did not answer within its bound")
	calls := 0
	rig.sweep.setOnSwept(func(context.Context, uint64, uint64) error {
		calls++
		return errHook
	})
	decls := &bug1134Decls{
		reads:  map[string]int{},
		silent: map[string]bool{},
		names:  map[uint64]string{u43Bucket: "Person"},
		active: map[string]machine.Declaration{},
	}
	rig.sweep.deps.Declarations = decls
	rig.sweep.deps.BucketName = decls.bucketName
	rig.pairs.With(0, u43DB, func(*cluster.Pair) {})
	record := BucketRecord{Slot: 0, DBID: u43DB, BucketID: u43Bucket}.Key()
	rig.put(record)

	if err := rig.sweep.SweepBucket(context.Background(), 0, u43DB, u43Bucket); err != nil {
		t.Fatalf("the drop's own sweep of slot 0 failed on the background swept hook: %v", err)
	}
	if calls != 1 {
		t.Fatalf("the swept hook ran %d times, want once", calls)
	}
	if !rig.has(record) {
		t.Fatal("the record was dropped although the swept hook failed; the loop could not free the name later")
	}
}

// TestADropsOwnSweepDoesNotWaitOnTheLoopsJudgement is the other half of BUG-1152: before its
// first key delete, a record's sweep reads the bucket's name and declaration to refuse a damaged
// record that names a live bucket. Those reads are bounded at linkCallTimeout, and on the drop's
// own sweep one ran out and failed the drop. The drop has just committed the declaration as
// dropping under this id, so its sweep must not depend on reading it again.
func TestADropsOwnSweepDoesNotWaitOnTheLoopsJudgement(t *testing.T) {
	rig := newU43Rig(t)
	rig.sweep.setOnSwept(func(context.Context, uint64, uint64) error { return nil })
	decls := &bug1134Decls{
		reads:  map[string]int{},
		silent: map[string]bool{"Person": true},
		names:  map[uint64]string{u43Bucket: "Person"},
		active: map[string]machine.Declaration{},
	}
	rig.sweep.deps.Declarations = decls
	rig.sweep.deps.BucketName = func(context.Context, uint64, uint64) (string, bool, error) {
		return "", false, errors.New("the reverse document's owner did not answer within its bound")
	}
	rig.pairs.With(0, u43DB, func(*cluster.Pair) {})
	rig.put(BucketRecord{Slot: 0, DBID: u43DB, BucketID: u43Bucket}.Key())

	if err := rig.sweep.SweepBucket(context.Background(), 0, u43DB, u43Bucket); err != nil {
		t.Fatalf("the drop's own sweep of slot 0 failed on the loop's judgement of the record: %v", err)
	}
}

// TestALoopPassFreesTheNameAfterADropsOwnSweepKeptTheRecord checks the other end of the kept
// record (BUG-1152 verification): the loop's next pass runs the swept hook again and drops the
// record, so the name is not left refused.
func TestALoopPassFreesTheNameAfterADropsOwnSweepKeptTheRecord(t *testing.T) {
	rig := newU43Rig(t)
	failing := true
	calls := 0
	rig.sweep.setOnSwept(func(context.Context, uint64, uint64) error {
		calls++
		if failing {
			return errors.New("the declaration's owner did not answer within its bound")
		}
		return nil
	})
	decls := &bug1134Decls{
		reads:  map[string]int{},
		silent: map[string]bool{},
		names:  map[uint64]string{u43Bucket: "Person"},
		active: map[string]machine.Declaration{},
	}
	rig.sweep.deps.Declarations = decls
	rig.sweep.deps.BucketName = decls.bucketName
	rig.pairs.With(0, u43DB, func(*cluster.Pair) {})
	record := BucketRecord{Slot: 0, DBID: u43DB, BucketID: u43Bucket}.Key()
	rig.put(record)

	if err := rig.sweep.SweepBucket(context.Background(), 0, u43DB, u43Bucket); err != nil {
		t.Fatalf("the drop's own sweep failed: %v", err)
	}
	failing = false
	if err := rig.sweep.Drain(context.Background()); err != nil {
		t.Fatalf("the loop's pass over the kept record failed: %v", err)
	}
	if calls != 2 {
		t.Fatalf("the swept hook ran %d times, want twice (the drop's, then the loop's)", calls)
	}
	if rig.has(record) {
		t.Fatal("the loop's pass kept the record after the swept hook succeeded")
	}
}
