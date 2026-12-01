package server

import (
	"testing"

	dto "github.com/prometheus/client_model/go"

	"github.com/hoarddb/hoarddb-server/store"
)

// Dispatch 10a, step 10a.8 (R8-E; review B-1, M-6): a replica never
// acknowledges what it did not apply, live or from the log, and `migrate`
// re-seeds it.

// divergencesCounted reads hoarddb_replica_divergences_total.
func divergencesCounted(t *testing.T) float64 {
	t.Helper()
	var metric dto.Metric
	if err := replicaDivergences.Write(&metric); err != nil {
		t.Fatalf("reading the divergence counter: %v", err)
	}
	return metric.GetCounter().GetValue()
}

// TestLoggedOwnerOutcomeAnswersAppliedForWhatTheOwnerApplied (review B-1, N-1):
// the owner's word rebuilt from its state document.
func TestLoggedOwnerOutcomeAnswersAppliedForWhatTheOwnerApplied(t *testing.T) {
	st := store.BucketState{AppliedSeq: 20, FailedSeqs: []uint64{7}, LargeCommits: []uint64{25}}
	st.Refuse(5, true, 0)
	st.Refuse(9, false, 0)
	for _, row := range []struct {
		seq  uint64
		want int32
		what string
	}{
		{3, ownerOutcomeApplied, "applied, at or below applied_seq"},
		{5, ownerOutcomeRefusedByConstraint, "refused by a constraint"},
		{9, ownerOutcomeUnknown, "refused for another reason"},
		{7, ownerOutcomeOwed, "a store failure replay owes"},
		{25, ownerOutcomeApplied, "a large commit above applied_seq"},
		{21, ownerOutcomeOwed, "above applied_seq, not applied or refused"},
	} {
		if got := loggedOwnerOutcome(st, row.seq); got != row.want {
			t.Errorf("sequence %d (%s): loggedOwnerOutcome = %d, want %d", row.seq, row.what, got, row.want)
		}
	}
	st.Refuse(30, false, 10)
	if refused, _ := st.RefusalAt(5); refused {
		t.Error("a refusal below the log's first sequence was kept")
	}
}
