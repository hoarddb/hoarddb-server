package wire

import (
	"errors"
	"fmt"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// BUG-1065: a copy that applies a record of a bucket whose reverse-index document it lacks used to
// answer the miss from the other members' stores only when the owner said the document is absent.
// Since BUG-0981 the owner of a pair that is not proven current answers UNAVAILABLE instead of a
// miss, so the read of the other members' stores never ran and the catch-up of that very pair was
// refused until the pair it was applying was proven current, which it could not be: the pairs
// stayed held. missUnvouched is the shape that answer takes through Refetch.
func TestAMissAnOwnerCouldNotVouchForIsStillAnsweredFromTheOtherStores(t *testing.T) {
	unvouched := &cluster.Error{Code: cluster.CodeUnavailable, Message: "n2 cannot yet say whether a bucket document exists in slot 1887 of database \"solo\": a primary handoff for it is still open"}
	wrapped := fmt.Errorf("refetching bucket id %d: %w: reading the name of bucket id %d from n2: %w",
		7, ErrDeclUnavailable, 7, unvouched)
	cases := []struct {
		name string
		err  error
		want bool
	}{
		{"unvouched miss, as Refetch returns it", wrapped, true},
		{"unvouched miss alone", unvouched, true},
		{"a final miss is the other trigger and not this one", fmt.Errorf("%w: %w", ErrReverseMissing, ErrBucketNotFound), false},
		{"an owner that did not answer says nothing about the other stores", ErrDeclUnavailable, false},
		{"a coded refusal that is not UNAVAILABLE", &cluster.Error{Code: cluster.CodeNotFound, Message: "no such bucket"}, false},
		{"no failure", nil, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := missUnvouched(tc.err); got != tc.want {
				t.Fatalf("missUnvouched(%v) = %v, want %v", tc.err, got, tc.want)
			}
		})
	}
	if !errors.Is(wrapped, ErrDeclUnavailable) {
		t.Fatal("the fixture must keep the sentinel matchable, as the caller's errors.Is does")
	}
}
