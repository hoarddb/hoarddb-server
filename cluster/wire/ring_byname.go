package wire

import (
	"context"
	"errors"

	"github.com/hoarddb/hoarddb-bson/bson"
)

// currentByName judges a ring read that names fields by their names (a projection, an expansion) against
// ref's table. judge returns the refusal of a name that table lacks as an *undeclaredName; the node may
// simply be behind an acknowledged alter, so it then catches up with the cluster's committed schema (once
// per frame and database when memo is the frame's), resolves the bucket again and judges once more with
// the new table. judge builds everything derived from the table (the projection, the expansion plan), so
// nothing from the old one survives; the bucket it was last called with is returned for the rest of the
// request. A second refusal is true and is returned without its tag. A header version above the node's
// never gets here, because admitAhead has already caught the node up.
//
// Every caller reads, so a node that cannot catch up refuses in the words of a read (BUG-1186).
func (s *ringServer) currentByName(ctx context.Context, ref bucketRef, memo *admitMemo, judge func(current bucketRef) error) (bucketRef, error) {
	err := judge(ref)
	var tag *undeclaredName
	if !errors.As(err, &tag) {
		return ref, err
	}
	ran, catchUpErr := s.catchUpFrame(ctx, bucketRef{dbID: tag.dbID, db: tag.db, name: tag.bucket}, false, memo)
	if catchUpErr != nil {
		return ref, catchUpErr
	}
	if !ran {
		// This frame already caught the node up for the database, so the refusal is the table's own.
		return ref, bareRefusal(err)
	}
	fresh, lookup := s.node.bucket(ctx, ref.db, ref.name)
	if lookup != nil {
		return ref, lookup
	}
	if bucketMadeAgain(ref, fresh) {
		// The bucket was dropped and made again while the node caught up: the request named the old one.
		return ref, bareRefusal(err)
	}
	if memo != nil {
		memo.found[fresh.entry.Decl.BucketID] = fresh
	}
	return fresh, bareRefusal(judge(fresh))
}

// bucketMadeAgain reports that fresh is not the bucket ref was: it was dropped and made again under the
// same name while the node caught up, so fresh has another id. A request that named the old bucket must
// not be answered from the new one.
func bucketMadeAgain(ref, fresh bucketRef) bool {
	return fresh.entry.Decl.BucketID != ref.entry.Decl.BucketID
}

// filterNames judges the names of a list or count filter against b's table, as a slot owner will: a name
// the table lacks is tagged for a catch-up, and a store field is refused. An entry node runs it before a
// count fans out, so a name nobody declares costs one round on this node and not one on every owner; the
// owners keep their own judge for a name this node knows and one of them does not (BUG-1191).
func (b bucketRef) filterNames(filter []byte) error {
	if len(filter) == 0 {
		return nil
	}
	elements, err := bson.Raw(filter).Elements()
	if err != nil {
		// The owner words a filter that is not a document.
		return nil
	}
	for _, element := range elements {
		wanted := element.Value()
		typed := append([]byte{byte(wanted.Type)}, wanted.Value...)
		entry, found := entryNamed(b.table, element.Key())
		switch {
		case !found:
			return b.undeclaredIn(fieldNotDeclared(b.db, b.name, b.table, element.Key(), typed))
		case isStoreType(entry.Type):
			return fieldNotDeclared(b.db, b.name, b.table, element.Key(), typed)
		}
	}
	return nil
}
