package wire

import (
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster/machine"
)

// TestBucketMadeAgainIsNotTheSameBucket: a bucket dropped and made again under its name has a new id, and
// currentByName refuses to judge a request that named the old bucket by the new one. The race (a drop and
// create committed between the first judge and the second lookup) cannot be held open in the rig: a node
// behind a drop answers UNAVAILABLE before the request names a field, so the guard is pinned by its
// predicate. [BREAK: the predicate replaced by false]
func TestBucketMadeAgainIsNotTheSameBucket(t *testing.T) {
	refOf := func(id uint64) bucketRef {
		return bucketRef{entry: machine.Entry{Decl: machine.Declaration{BucketID: id}}}
	}
	if !bucketMadeAgain(refOf(7), refOf(8)) {
		t.Error("a bucket with another id was taken for the same bucket")
	}
	if bucketMadeAgain(refOf(7), refOf(7)) {
		t.Error("the same bucket was taken for another")
	}
}
