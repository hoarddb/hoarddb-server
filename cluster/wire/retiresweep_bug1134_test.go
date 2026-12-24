package wire

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
)

// bug1134Slots is how many held slots each dropped bucket has a 'b' record in; a three-member
// ring holds about 2,700 per bucket, and a few dozen show the same shape.
const bug1134Slots = 40

// bug1134Decls is a DeclarationSource that counts reads by name and fails every read of the names
// in silent, as a declaration owner that is silent but not committed down does once its lane's
// bound runs out. Each failed read stands for one full bound of waiting.
type bug1134Decls struct {
	mu     sync.Mutex
	reads  map[string]int
	silent map[string]bool
	names  map[uint64]string
	active map[string]machine.Declaration
}

func (d *bug1134Decls) Read(_ context.Context, _ uint64, name string) (machine.Declaration, []byte, bool, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.reads[name]++
	if d.silent[name] {
		return machine.Declaration{}, nil, false, errors.New("the declaration's owner did not answer within its bound")
	}
	decl, ok := d.active[name]
	return decl, nil, ok, nil
}

func (d *bug1134Decls) bucketName(_ context.Context, _ uint64, bucketID uint64) (string, bool, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	name, ok := d.names[bucketID]
	return name, ok, nil
}

func (d *bug1134Decls) readsOf(name string) int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.reads[name]
}

// bug1134Rig is a u43 rig with two dropped buckets, "Person" (u43Bucket) and "Other" (u43Other),
// each with a 'b' record in bug1134Slots held slots, so their records interleave in key order.
func bug1134Rig(t *testing.T, silent ...string) (*u43Rig, *bug1134Decls) {
	t.Helper()
	rig := newU43Rig(t)
	rig.sweep.setOnSwept(func(context.Context, uint64, uint64) error { return nil })
	decls := &bug1134Decls{
		reads:  map[string]int{},
		silent: map[string]bool{},
		names:  map[uint64]string{u43Bucket: "Person", u43Other: "Other"},
		active: map[string]machine.Declaration{},
	}
	for _, name := range silent {
		decls.silent[name] = true
	}
	rig.sweep.deps.Declarations = decls
	rig.sweep.deps.BucketName = decls.bucketName
	var keys [][]byte
	for slot := uint16(0); slot < bug1134Slots; slot++ {
		rig.pairs.With(slot, u43DB, func(*cluster.Pair) {})
		for _, bucket := range []uint64{u43Bucket, u43Other} {
			keys = append(keys, BucketRecord{Slot: slot, DBID: u43DB, BucketID: bucket}.Key())
		}
	}
	rig.put(keys...)
	return rig, decls
}

// TestASilentDeclarationOwnerDoesNotHoldTheSweepPerRecord: with "Person"'s declaration owner
// silent, one pass asks it once, keeps every one of Person's records for a later pass, and
// still sweeps every record of "Other". Before the fix the pass asked once per record, each a
// full bound of waiting, so Other waited bug1134Slots bounds (BUG-1134).
func TestASilentDeclarationOwnerDoesNotHoldTheSweepPerRecord(t *testing.T) {
	rig, decls := bug1134Rig(t, "Person")
	if err := rig.sweep.Drain(context.Background()); err == nil {
		t.Fatal("a pass that could not read Person's declaration reported success")
	}
	if got := decls.readsOf("Person"); got != 1 {
		t.Fatalf("the pass read the silent owner's declaration %d times, want once per pass", got)
	}
	for slot := uint16(0); slot < bug1134Slots; slot++ {
		if !rig.has(BucketRecord{Slot: slot, DBID: u43DB, BucketID: u43Bucket}.Key()) {
			t.Fatalf("Person's record in slot %d was dropped while its declaration was unreadable", slot)
		}
		if rig.has(BucketRecord{Slot: slot, DBID: u43DB, BucketID: u43Other}.Key()) {
			t.Fatalf("Other's record in slot %d was not swept in the pass", slot)
		}
	}

	// Once the owner answers, a later pass asks again and finishes Person.
	decls.mu.Lock()
	decls.silent = map[string]bool{}
	decls.mu.Unlock()
	if err := rig.sweep.Drain(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := decls.readsOf("Person"); got != 2 {
		t.Fatalf("Person's declaration was read %d times over two passes, want twice", got)
	}
	if rig.has(BucketRecord{Slot: 0, DBID: u43DB, BucketID: u43Bucket}.Key()) {
		t.Fatal("the later pass did not sweep Person once its declaration could be read")
	}
}

// TestTheSweepJudgesEachBucketOncePerPass: with both declarations readable, a pass reads each
// bucket's declaration once, not once per record.
func TestTheSweepJudgesEachBucketOncePerPass(t *testing.T) {
	rig, decls := bug1134Rig(t)
	if err := rig.sweep.Drain(context.Background()); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"Person", "Other"} {
		if got := decls.readsOf(name); got != 1 {
			t.Fatalf("%s's declaration was read %d times, want once per pass", name, got)
		}
	}
}

// TestALiveBucketIsNeverSweptOnACachedVerdict: a bucket whose declaration is active under the
// record's id keeps every record, and the refusal is also remembered only for the pass.
func TestALiveBucketIsNeverSweptOnACachedVerdict(t *testing.T) {
	rig, decls := bug1134Rig(t)
	decls.mu.Lock()
	decls.active["Person"] = machine.Declaration{BucketID: u43Bucket, State: machine.StateActive}
	decls.mu.Unlock()
	err := rig.sweep.Drain(context.Background())
	if !errors.Is(err, errLiveBucket) {
		t.Fatalf("Drain = %v, want errLiveBucket", err)
	}
	for slot := uint16(0); slot < bug1134Slots; slot++ {
		if !rig.has(BucketRecord{Slot: slot, DBID: u43DB, BucketID: u43Bucket}.Key()) {
			t.Fatalf("the live bucket's record in slot %d was swept", slot)
		}
	}
	if got := decls.readsOf("Person"); got != 1 {
		t.Fatalf("the live bucket's declaration was read %d times, want once per pass", got)
	}
}
