package wire

import (
	"sync/atomic"
	"time"
)

// batchWorkerIdle is how long a batch worker waits for its next operation before it exits. Long enough to carry
// a loader's next frame, short enough that a server which stops receiving frames returns to its goroutine count.
const batchWorkerIdle = 2 * time.Second

// batchWorkerPool runs the operations of RING_BATCH frames on kept goroutines. runGroup needs a goroutine per
// operation in flight, because a frame's operations on one pair wait for their shared flush together; a fresh
// goroutine grows its stack through the whole write path every time (runtime.copystack was about 13% of a seed's
// CPU on 2026-11-25), and a kept one has already grown it. Nothing bounds the pool but the operations in flight:
// a worker exists only while it runs an operation or waits idle for at most idle, then exits. No goroutine,
// memory or descriptor is kept per bucket.
type batchWorkerPool struct {
	// jobs is unbuffered: a send succeeds only when an idle worker is receiving.
	jobs chan func()
	idle time.Duration
	// started counts the workers ever started; tests read it to see reuse.
	started atomic.Int64
}

func newBatchWorkerPool(idle time.Duration) *batchWorkerPool {
	return &batchWorkerPool{jobs: make(chan func()), idle: idle}
}

// run hands job to an idle worker, or starts a worker for it when none is idle. It never waits for one.
func (p *batchWorkerPool) run(job func()) {
	select {
	case p.jobs <- job:
	default:
		p.started.Add(1)
		go p.work(job)
	}
}

// work runs job, then the jobs handed to it, until it has waited idle for p.idle: its exit path.
func (p *batchWorkerPool) work(job func()) {
	timer := time.NewTimer(p.idle)
	defer timer.Stop()
	for {
		job()
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		timer.Reset(p.idle)
		select {
		case job = <-p.jobs:
		case <-timer.C:
			return
		}
	}
}

// withBatchWorkerIdle sets how long a batch worker waits idle before it exits; tests shorten it.
func withBatchWorkerIdle(idle time.Duration) RingOption {
	return func(s *ringServer) { s.batchWorkers = newBatchWorkerPool(idle) }
}
