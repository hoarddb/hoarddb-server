package server

import (
	"errors"
	"sync/atomic"
	"testing"

	dto "github.com/prometheus/client_model/go"

	"github.com/hoarddb/hoarddb-server/storage"
	"github.com/hoarddb/hoarddb-server/store"
)

// Spec §4.4 rule 5 (rev 5.2) and the build doc's SA-27 and SA-28: a write
// whose store apply fails is recorded, retried by replay, kept in the log until
// then, and applied beneath the mark only where that gives the replicas' result.

var errInjectedStoreFailure = errors.New("injected store failure")

// failNextApplyOn makes the store fail, once, the commit of the first apply on
// kv that match accepts — inside store.Apply, where the carry runs (build doc
// §1 trap 4). It returns the sequence it failed, 0 until it has fired.
func failNextApplyOn(t *testing.T, kv storage.KV, match func(seq uint64) bool) *atomic.Uint64 {
	t.Helper()
	var failedSeq atomic.Uint64
	var fired atomic.Bool
	hook := func(target storage.KV, _ uint16, _ uint64, seq uint64) error {
		if target != kv || !match(seq) || !fired.CompareAndSwap(false, true) {
			return nil
		}
		failedSeq.Store(seq)
		return errInjectedStoreFailure
	}
	store.ApplyFaultHook.Store(&hook)
	t.Cleanup(func() { store.ApplyFaultHook.Store(nil) })
	return &failedSeq
}

// anySeq matches every apply.
func anySeq(uint64) bool { return true }

// notReplayedCount reads hoarddb_apply_failures_not_replayed_total.
func notReplayedCount(t *testing.T) float64 {
	t.Helper()
	var metric dto.Metric
	if err := applyFailuresNotReplayed.Write(&metric); err != nil {
		t.Fatalf("reading the not-replayed counter: %v", err)
	}
	return metric.GetCounter().GetValue()
}
