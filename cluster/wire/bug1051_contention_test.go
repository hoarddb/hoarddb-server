package wire

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// bug1051Barrier holds the first bump of every coordinator until all of them have arrived, so
// they all propose from one version and all but one lose: the worst start of a contended round.
type bug1051Barrier struct {
	node    *Node
	mu      sync.Mutex
	waiting int
	want    int
	release chan struct{}
}

func newBug1051Barrier(node *Node, coordinators int) *bug1051Barrier {
	return &bug1051Barrier{node: node, want: coordinators, release: make(chan struct{})}
}

// first is called once by each coordinator, before its first bump.
func (b *bug1051Barrier) first() {
	b.mu.Lock()
	b.waiting++
	if b.waiting == b.want {
		close(b.release)
	}
	b.mu.Unlock()
	<-b.release
}

// bug1051Contender is one coordinator's bumper behind the shared barrier.
type bug1051Contender struct {
	barrier *bug1051Barrier
	once    sync.Once
}

func (c *bug1051Contender) BumpSchema(ctx context.Context, dbID uint64, from, to int64, note cluster.BumpNote) error {
	c.once.Do(c.barrier.first)
	return c.barrier.node.BumpSchema(ctx, dbID, from, to, note)
}

const bug1051Contenders = 12

func bug1051Buckets(t *testing.T, node *Node) []string {
	t.Helper()
	names := make([]string, bug1051Contenders)
	for i := range names {
		names[i] = fmt.Sprintf("Contended%02d", i)
		if _, err := node.CreateBucket(context.Background(), u30iDB, names[i], Field{Name: "Total", Type: "int"}); err != nil {
			t.Fatal(err)
		}
	}
	return names
}

// TestTwelveDropsOfDifferentBucketsAtOnceAllFinish (BUG-1051 review): every drop commits a bump
// of its own, and one bump commits per version, so twelve drops of twelve buckets of one
// database lose to each other eleven times in the worst case. Losing a bump to another bucket
// is progress of the database, not a reason to give up: all twelve must finish.
func TestTwelveDropsOfDifferentBucketsAtOnceAllFinish(t *testing.T) {
	node, _ := u30iFresh(t)
	// The drops run to their end themselves; the loop must not free names behind them.
	node.retire.setOnSwept(nil)
	dbID, err := node.database(context.Background(), u30iDB)
	if err != nil {
		t.Fatal(err)
	}
	names := bug1051Buckets(t, node)
	barrier := newBug1051Barrier(node, len(names))
	errs := make([]error, len(names))
	var wg sync.WaitGroup
	for i, name := range names {
		config := node.dropper.cfg
		config.Bumper = &bug1051Contender{barrier: barrier}
		drop := NewDropBucket(config)
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs[i] = drop.Run(context.Background(), dbID, name)
		}()
	}
	wg.Wait()
	failed := 0
	for i, err := range errs {
		if err != nil {
			failed++
			t.Errorf("drop of %s: %v", names[i], err)
		}
	}
	if failed > 0 {
		t.Fatalf("%d of %d drops of different buckets of one database gave up", failed, len(names))
	}
}

// TestTwelveAltersOfDifferentBucketsAtOnceAllFinish (BUG-1051 review): the same load for the
// alter, from coordinators that share no queue, as twelve nodes would be.
func TestTwelveAltersOfDifferentBucketsAtOnceAllFinish(t *testing.T) {
	node, _ := u30iFresh(t)
	dbID, err := node.database(context.Background(), u30iDB)
	if err != nil {
		t.Fatal(err)
	}
	names := bug1051Buckets(t, node)
	barrier := newBug1051Barrier(node, len(names))
	errs := make([]error, len(names))
	var wg sync.WaitGroup
	for i, name := range names {
		config := node.alterer.cfg
		config.Queue, config.Bumper = nil, &bug1051Contender{barrier: barrier}
		alter := NewAlterBucket(config)
		wg.Add(1)
		go func() {
			defer wg.Done()
			table, err := alter.Run(context.Background(), dbID, name, u40Add("Note", "string"))
			if err == nil && !u40Has(table, "Note") {
				err = fmt.Errorf("acknowledged with a table that lacks Note: %+v", table.Entries)
			}
			errs[i] = err
		}()
	}
	wg.Wait()
	failed := 0
	for i, err := range errs {
		if err != nil {
			failed++
			t.Errorf("alter of %s: %v", names[i], err)
		}
	}
	if failed > 0 {
		t.Fatalf("%d of %d alters of different buckets of one database gave up", failed, len(names))
	}
}

// bug1051UndoingBumper loses the alter's first bump to another bucket's, and then lets another
// node's alter drop the field this alter added, so the alter has to build its table again.
type bug1051UndoingBumper struct {
	bug1051Bumper
	undo func()
}

func (b *bug1051UndoingBumper) BumpSchema(ctx context.Context, dbID uint64, from, to int64, note cluster.BumpNote) error {
	first := b.calls == 0
	err := b.bug1051Bumper.BumpSchema(ctx, dbID, from, to, note)
	if first {
		b.undo()
	}
	return err
}

// TestAnIdOwedFromARefusedBumpRidesTheRebuiltAltersBump (BUG-1051 review): an alter drops City
// and adds Email; another bucket's bump takes its version, so the note that retires City was
// refused. Before the alter reads again another node drops Email, so the alter builds a second
// table that adds Email back and retires nothing new. Its bump commits, and it must still carry
// City: the id is owed from the refused note, and no other bump will ever name it.
func TestAnIdOwedFromARefusedBumpRidesTheRebuiltAltersBump(t *testing.T) {
	r := newU40Rig(t)
	bug1051HoldSweep(t, r.node)
	ctx := context.Background()
	var city uint16
	for _, entry := range r.declaration().Fields.Entries {
		if entry.Name == "City" {
			city = entry.ID
		}
	}
	if city == 0 {
		t.Fatal("the fixture's bucket User declares no field City")
	}
	other := r.anotherNode()
	bumper := &bug1051UndoingBumper{bug1051Bumper: bug1051Bumper{node: r.node}}
	bumper.undo = func() {
		if _, err := other.Run(ctx, r.dbID, "User", AlterChange{Drop: []string{"Email"}}); err != nil {
			t.Errorf("the other node's alter that drops Email: %v", err)
		}
	}
	config := r.node.alterer.cfg
	config.Sender, config.Bumper, config.Queue = r.sender, bumper, nil
	table, err := NewAlterBucket(config).Run(ctx, r.dbID, "User", AlterChange{Drop: []string{"City"}, Add: []FieldEntry{{Name: "Email", Type: "string"}}})
	if err != nil {
		t.Fatalf("the alter: %v", err)
	}
	if u40Has(table, "City") || !u40Has(table, "Email") {
		t.Fatalf("the alter was acknowledged with %+v, want Email and no City", table.Entries)
	}
	if len(bumper.refused) != 1 || !slices.Contains(bumper.refused[0].Retired, city) {
		t.Fatalf("refused notes %+v, want one that retires City (id %d): the test needs the first bump lost", bumper.refused, city)
	}
	if !slices.ContainsFunc(bumper.committed, func(note cluster.BumpNote) bool { return slices.Contains(note.Retired, city) }) {
		t.Fatalf("the alter that dropped City (field id %d) was acknowledged after %d bump calls and no bump it committed carries the id (committed %+v, refused %+v): the field's keys are never swept",
			city, bumper.calls, bumper.committed, bumper.refused)
	}
	if got := bug1051RetireRecords(t, r.node, city); got == 0 {
		t.Fatal("the node holds no retired-field record for City")
	}
}
