package wire

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/storage"
)

// bug1051Bumper is two alters of two buckets of one database meeting: another bucket's bump
// commits just ahead of this alter's own, which the cluster state then refuses. It keeps the
// note of every bump that committed and of every bump that was refused.
type bug1051Bumper struct {
	node      *Node
	calls     int
	committed []cluster.BumpNote
	refused   []cluster.BumpNote
}

func (b *bug1051Bumper) BumpSchema(ctx context.Context, dbID uint64, from, to int64, note cluster.BumpNote) error {
	b.calls++
	if b.calls == 1 {
		if err := b.node.BumpSchema(ctx, dbID, from, to, cluster.BumpNote{}); err != nil {
			return err
		}
		b.committed = append(b.committed, cluster.BumpNote{})
	}
	if err := b.node.BumpSchema(ctx, dbID, from, to, note); err != nil {
		b.refused = append(b.refused, note)
		return err
	}
	b.committed = append(b.committed, note)
	return nil
}

// TestAnAlterWhoseVersionAnotherBumpTookAnnouncesTheFieldItDropped (BUG-1051): an alter that
// drops a field delivers the field's id to every node in the note of its bump, and the note is
// what makes a node write the records its sweep works from. When another bucket's bump takes the
// version, the alter's table is in force and the alter is acknowledged, so the id must still be
// announced by a committed bump and this node must hold a retired-field record for it.
func TestAnAlterWhoseVersionAnotherBumpTookAnnouncesTheFieldItDropped(t *testing.T) {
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
	bumper := &bug1051Bumper{node: r.node}
	config := r.node.alterer.cfg
	config.Sender, config.Bumper = r.sender, bumper
	config.Sleep = func(context.Context, time.Duration) error { return nil }
	acknowledged, err := NewAlterBucket(config).Run(ctx, r.dbID, "User", AlterChange{Drop: []string{"City"}})
	if err != nil {
		t.Fatalf("the alter: %v", err)
	}
	if u40Has(acknowledged, "City") {
		t.Fatalf("the alter was acknowledged with City still declared: %+v", acknowledged.Entries)
	}
	if len(bumper.refused) == 0 {
		t.Fatalf("the alter's own bump was not refused after %d bump calls: the test needs another bucket's bump to take the version", bumper.calls)
	}

	prefix := storage.NodeKey(storage.NSReclaim, []byte{reclaimRetireKind})
	snapshot := r.node.kv.NewSnapshot()
	defer snapshot.Discard()
	iter := snapshot.NewIterator(storage.IterOptions{Lower: prefix, Upper: storage.PrefixEnd(prefix)})
	defer iter.Close()
	records := 0
	for iter.Seek(prefix); iter.Valid(); iter.Next() {
		if record, err := DecodeRetireKey(iter.Key()); err == nil && record.FieldID == city {
			records++
		}
	}
	if err := iter.Err(); err != nil {
		t.Fatalf("reading the retired-field records: %v", err)
	}
	announced := slices.ContainsFunc(bumper.committed, func(note cluster.BumpNote) bool { return slices.Contains(note.Retired, city) })
	if !announced || records == 0 {
		t.Fatalf("the alter that dropped City (field id %d) was acknowledged after %d bump calls, and no committed bump carries the id (announced %v; committed notes %+v, refused notes %+v) and the node holds %d retired-field records for it: the field's keys are never swept",
			city, bumper.calls, announced, bumper.committed, bumper.refused, records)
	}
}
