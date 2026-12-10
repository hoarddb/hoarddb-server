package wire

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
)

func stoppingFixture(t *testing.T, level machine.Concern) (*fixture, uint16) {
	t.Helper()
	fx := newFixture(t)
	slot := fx.withCluster(2, level)
	fx.wcTimeout = 10 * time.Second
	fx.rebuildWriter(fx.pairs)
	return fx, slot
}

// TestAWriteIsRefusedSTOPPINGWhileTheNodeDrains: the flag refuses before the write takes effect, and
// it does not end the concern wait of a write that was already past it.
// [BREAK: Write does not read refusing, or BeginRefusing calls StopWaiting].
func TestAWriteIsRefusedSTOPPINGWhileTheNodeDrains(t *testing.T) {
	fx, slot := stoppingFixture(t, machine.ConcernOne)
	fx.mustWrite(slot, "before")
	positionBefore, loggedBefore := fx.pairs.Snapshot(slot, testDB).AppliedPos, len(fx.logged())
	queuedBefore := fx.repl.queuedCount()

	fx.w.BeginRefusing()
	_, err := fx.write(slot, "refused")
	if got := codeOf(t, err); got != cluster.CodeStopping {
		t.Fatalf("a write while refusing answered %v, want STOPPING", got)
	}
	for _, want := range []string{"This attempt was not written", "same request id", "'nodes'", "n1", "stop_drain_ms"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("the refusal %q does not contain %q", err.Error(), want)
		}
	}
	if got := fx.pairs.Snapshot(slot, testDB).AppliedPos; got != positionBefore {
		t.Errorf("the applied position moved from %s to %s", positionBefore, got)
	}
	if got := len(fx.logged()); got != loggedBefore {
		t.Errorf("the log grew from %d to %d entries", loggedBefore, got)
	}
	if got := fx.repl.queuedCount(); got != queuedBefore {
		t.Errorf("%d records were queued for the copies, want none new", got-queuedBefore)
	}

	fx.w.refusing.Store(false) // the restart: a fresh Writer answers the same request id
	if answer := fx.mustWrite(slot, "refused"); answer.Deduped {
		t.Error("the refused attempt took effect: its retry was answered Deduped")
	}
	if !fx.hasDocument(slot, "refused") {
		t.Error("the retry after the flag was cleared did not apply")
	}
}

// TestAWriteAlreadyWaitingForItsConcernKeepsWaitingWhenTheFlagGoesUp: BeginRefusing is not
// StopWaiting.
// [BREAK: BeginRefusing ends the concern waits].
func TestAWriteAlreadyWaitingForItsConcernKeepsWaitingWhenTheFlagGoesUp(t *testing.T) {
	fx, slot := stoppingFixture(t, machine.ConcernAll)
	fx.repl.awaitDelay = 300 * time.Millisecond
	waiting := make(chan struct{})
	fx.repl.onAwait = func() { close(waiting) }
	type result struct {
		answer WriteAnswer
		err    error
	}
	done := make(chan result, 1)
	go func() {
		answer, err := fx.write(slot, "waiter")
		done <- result{answer, err}
	}()
	<-waiting
	fx.w.BeginRefusing()
	got := <-done
	if got.err != nil || got.answer.Outcome != machine.OutcomeApplied || got.answer.CopiesConfirmed != 2 {
		t.Fatalf("the waiting write answered %+v, %v; want applied with 2 copies confirmed", got.answer, got.err)
	}
}

// TestOrderingCounterEndsAtOrderNotAtConclude: the counter is 1 inside the ordering section and 0
// while the write waits for its concern, which can last wc_timeout.
// [BREAK: Write decrements ordering in a defer at function return].
func TestOrderingCounterEndsAtOrderNotAtConclude(t *testing.T) {
	fx, slot := stoppingFixture(t, machine.ConcernAll)
	var enqueued, waited int64 = -1, -1
	fx.repl.onEnqueue = func() { enqueued = fx.w.ordering.Load() }
	fx.repl.onAwait = func() { waited = fx.w.ordering.Load() }
	fx.repl.awaitDelay = time.Millisecond
	fx.mustWrite(slot, "p1")
	if enqueued != 1 {
		t.Errorf("ordering was %d while the record was queued, want 1", enqueued)
	}
	if waited != 0 {
		t.Errorf("ordering was %d while the write waited for its concern, want 0", waited)
	}
	if got := fx.w.ordering.Load(); got != 0 {
		t.Errorf("ordering is %d after the write returned, want 0", got)
	}
	fx.w.BeginRefusing()
	if _, err := fx.write(slot, "p2"); err == nil {
		t.Fatal("setup: a write while refusing succeeded")
	}
	if got := fx.w.ordering.Load(); got != 0 {
		t.Errorf("ordering is %d after a refusal, want 0", got)
	}
}

// TestNoRecordIsEnqueuedAfterOrderingReturnsToZero: once the flag is up and ordering reads 0 no record
// is queued for the copies, however many writers are still arriving.
// [BREAK: the flag is read after the ordering section starts, or the counter is dropped early].
func TestNoRecordIsEnqueuedAfterOrderingReturnsToZero(t *testing.T) {
	fx, slot := stoppingFixture(t, machine.ConcernOne)
	var stop sync.WaitGroup
	quit := make(chan struct{})
	for writer := range 4 {
		stop.Add(1)
		go func() {
			defer stop.Done()
			for sequence := 0; ; sequence++ {
				select {
				case <-quit:
					return
				default:
				}
				req := fx.request(slot, fmt.Sprintf("w%d-%d", writer, sequence))
				req.RequestID = [16]byte{byte(writer), byte(sequence), byte(sequence >> 8), byte(sequence >> 16)}
				_, err := fx.w.Write(context.Background(), req)
				var refusal *cluster.Error
				if err != nil && (!errors.As(err, &refusal) || refusal.Code != cluster.CodeStopping) {
					t.Errorf("writer %d: %v", writer, err)
					return
				}
			}
		}()
	}
	for fx.repl.queuedCount() < 20 {
		time.Sleep(time.Millisecond) // sleep-lint: waits for the writers to have queued records
	}
	fx.w.BeginRefusing()
	for fx.w.ordering.Load() != 0 {
		time.Sleep(time.Millisecond) // sleep-lint: waits for the writes past the flag to leave the section
	}
	queued := fx.repl.queuedCount()
	time.Sleep(50 * time.Millisecond) // sleep-lint: the writers keep arriving and must all be refused
	close(quit)
	stop.Wait()
	if got := fx.repl.queuedCount(); got != queued {
		t.Fatalf("%d records were queued after ordering read 0", got-queued)
	}
}

// TestASystemWriteIsRefusedSTOPPING: the expiry sweep's write carries no request id and goes through
// Write like every client write, so it meets the flag and returns the refusal; the sweep leaves the
// entry for its next pass, as it does for any error from its remover.
// [BREAK: the flag is read after a system write is exempted].
func TestASystemWriteIsRefusedSTOPPING(t *testing.T) {
	fx, slot := stoppingFixture(t, machine.ConcernOne)
	fx.w.BeginRefusing()
	req := fx.request(slot, "x")
	req.RequestID, req.Op.System = [16]byte{}, true
	_, err := fx.w.Write(context.Background(), req)
	if got := codeOf(t, err); got != cluster.CodeStopping {
		t.Fatalf("a system write while refusing answered %v, want STOPPING", got)
	}
}

// TestAForwardedWriteIsRefusedSTOPPING: a write another node forwards to the owner meets the same
// check, so the forwarding node's client gets STOPPING too.
func TestAForwardedWriteIsRefusedSTOPPING(t *testing.T) {
	fx, slot := stoppingFixture(t, machine.ConcernOne)
	fx.w.BeginRefusing()
	req := fx.request(slot, "forwarded")
	req.FromNode, req.FrameEpoch = true, testEpoch
	_, err := fx.w.Write(context.Background(), req)
	if got := codeOf(t, err); got != cluster.CodeStopping {
		t.Fatalf("a forwarded write while refusing answered %v, want STOPPING", got)
	}
}

// TestAMultiOperationFrameStraddlingTheFlagAppliesEachOperationOnce: the operations of a frame are sent
// one by one, so the flag can go up between two of them. The one before it is applied, the ones after
// it are refused STOPPING and written nowhere, and the whole frame sent again under the same request
// ids after the restart answers the applied one Deduped and applies the rest, once each.
// [BREAK: Write reads refusing after the dedupe lookup, or BeginRefusing stops at the first operation]
func TestAMultiOperationFrameStraddlingTheFlagAppliesEachOperationOnce(t *testing.T) {
	fx, slot := stoppingFixture(t, machine.ConcernOne)
	frame := []string{"a", "bb", "ccc"}
	first, err := fx.write(slot, frame[0])
	if err != nil {
		t.Fatalf("the first operation of the frame: %v", err)
	}
	// The fixture's dedupe store is filled by hand: a node records an applied write's id as it applies it.
	firstRequest := fx.request(slot, frame[0])
	fx.dedupe.entries[machine.DedupeKey{RequestID: firstRequest.RequestID}] = &machine.DedupeEntry{Pos: first.Pos, Fingerprint: opFingerprint(firstRequest.Op)}
	fx.w.BeginRefusing()
	for _, id := range frame {
		_, err := fx.write(slot, id)
		if got := codeOf(t, err); got != cluster.CodeStopping {
			t.Fatalf("operation %q after the flag answered %v, want STOPPING (the applied one too: the check is before the dedupe)", id, got)
		}
	}
	if fx.hasDocument(slot, frame[1]) || fx.hasDocument(slot, frame[2]) {
		t.Fatal("an operation refused STOPPING was written")
	}

	fx.w.refusing.Store(false) // the restart: the same frame goes again under the same request ids
	for index, id := range frame {
		answer := fx.mustWrite(slot, id)
		if wantDeduped := index == 0; answer.Deduped != wantDeduped {
			t.Errorf("operation %q after the restart: Deduped is %v, want %v", id, answer.Deduped, wantDeduped)
		}
		if !fx.hasDocument(slot, id) {
			t.Errorf("operation %q is not applied after the frame was sent again", id)
		}
	}
	if got := len(fx.logged()); got != len(frame) {
		t.Errorf("the log holds %d entries, want %d: one per operation, none twice", got, len(frame))
	}
}
