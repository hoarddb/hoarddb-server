package wire

import (
	"context"
	"sync"
)

// A frame's operations on one pair used to wait for each other's acknowledgement, so a document and its
// elements paid one log flush per write even though the RF 1 write path lets a write to a document with
// pending writes queue behind them (the same-document group commit). runGroup starts each operation as soon as
// the one before it has its log entry appended, so they share flushes. Each still answers only once its own
// entry is durable and applied, and the pair applies its pending entries in position order, which is request
// order: the next operation's first section runs only after the previous one's.

type appendedSignalKey struct{}

// withAppendedSignal returns a context whose write calls appended once its entry is appended and queued.
func withAppendedSignal(ctx context.Context, appended func()) context.Context {
	return context.WithValue(ctx, appendedSignalKey{}, appended)
}

// signalAppended tells the frame that is waiting on this write that its entry is appended and queued. A write
// not sent by a frame has no signal.
func signalAppended(ctx context.Context) {
	if appended, ok := ctx.Value(appendedSignalKey{}).(func()); ok {
		appended()
	}
}

// runGroup runs one pair's operations in request order. Each starts once the one before it has its entry
// appended (signalAppended) or has answered, whichever comes first: a write that is forwarded, held, deduped
// or refused answers without an append, and a write on the locked path (RF above 1) never signals. An
// operation whose answer carries data (ringIrreversible) waits for every operation before it to answer, so
// what it returns is decided on applied state and its reply budget is charged as before. Each operation runs on
// a kept worker of s.batchWorkers, so its stack is not grown afresh.
func (s *ringServer) runGroup(ctx context.Context, frame ringBatchFrame, group []batchOp, answers []RingAnswer) {
	var wg sync.WaitGroup
	for _, op := range group {
		if ringIrreversible(op.keyed.Op) {
			wg.Wait()
		}
		appended := make(chan struct{})
		done := make(chan struct{})
		var once sync.Once
		opCtx := withAppendedSignal(ctx, func() { once.Do(func() { close(appended) }) })
		wg.Add(1)
		s.batchWorkers.run(func() {
			defer wg.Done()
			defer close(done)
			answers[op.index] = s.runBatchOp(opCtx, frame, op)
		})
		select {
		case <-appended:
		case <-done:
		}
	}
	wg.Wait()
}
