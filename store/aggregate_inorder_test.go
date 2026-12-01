package store

import (
	"errors"
	"math"
	"testing"

	"github.com/hoarddb/hoarddb-server/storage/kvfault"
)

// TestCheckAggregatesInOrderFollowsTheApply: the ordered dry run applies each change's removal then
// its add, in index order, as a many-element apply does. A list that passes only with every removal
// first is refused at the element that overflows, with its index; the distinct keys a passing list
// touches are counted once each, at their actual lengths (GAP-47 §5.2 steps 5 and 6).
func TestCheckAggregatesInOrderFollowsTheApply(t *testing.T) {
	kv := kvfault.New()
	specs := aggTestSpecs()
	big := int64(math.MaxInt64 / 4)
	old := aggExpense(t, big, "USD")
	aggApply(t, kv, specs, func(agg *AggregateBatch) {
		for _, element := range [][]byte{old, aggExpense(t, big, "USD")} {
			if err := agg.Add(element, 1); err != nil {
				t.Fatal(err)
			}
		}
	})
	snap := kv.NewSnapshot()
	defer snap.Discard()

	// Index 0 adds 10 over 2^62 - 2 before index 1 removes old: refused at 0. Removals first would pass.
	refusedList := []AggregateChange{{Add: aggExpense(t, int64(10), "USD")}, {Remove: old, Add: aggExpense(t, int64(1), "USD")}}
	if err := CheckAggregates(snap, aggTestPrefix, specs, [][]byte{refusedList[0].Add, refusedList[1].Add}, [][]byte{old}); err != nil {
		t.Fatalf("the unordered check refused the list (%v); the case does not separate the orders", err)
	}
	_, err := CheckAggregatesInOrder(snap, aggTestPrefix, specs, refusedList)
	var refused *AggregateError
	if !errors.As(err, &refused) || !refused.Overflow || refused.Index != 0 {
		t.Fatalf("the ordered check = %v (%+v), want an overflow at index 0", err, refused)
	}

	// Index 0 replaces old, then index 1 adds: passes in apply order; adds first would overflow.
	passing := []AggregateChange{{Remove: old, Add: aggExpense(t, int64(10), "EUR")}, {Add: aggExpense(t, big-20, "USD")}}
	grown, err := CheckAggregatesInOrder(snap, aggTestPrefix, specs, passing)
	if err != nil {
		t.Fatalf("the ordered check refused a list that applies: %v", err)
	}
	// The plain sum, and the sum by and the count by under USD and under EUR: five keys.
	want := []([]byte){AggregateKey(aggTestPrefix, 1, nil)}
	for _, currency := range []string{"USD", "EUR"} {
		by := aggBy(t, currency)
		want = append(want, AggregateKey(aggTestPrefix, 2, by), AggregateKey(aggTestPrefix, 3, by))
	}
	wantBytes := int64(0)
	for _, key := range want {
		wantBytes += int64(len(key))
	}
	if total := grown[len(grown)-1]; total.Keys != len(want) || total.KeyBytes != wantBytes {
		t.Fatalf("the ordered check counts %d keys of %d bytes, want %d of %d", total.Keys, total.KeyBytes, len(want), wantBytes)
	}
	// The first change alone touches the plain sum, and the EUR sum by and count by it adds plus the
	// USD ones its removal moves.
	if first := grown[0]; first.Keys != 5 {
		t.Fatalf("after the first change the ordered check counts %d keys, want 5", first.Keys)
	}
}
