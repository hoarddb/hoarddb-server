package server

import (
	"bufio"
	"crypto/tls"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/config"
	"github.com/hoarddb/hoarddb-server/transport"
)

// QP-1's tests (query-pipelining spec §8 T-8, T-9, T-10, T-10b, T-10c) and the
// build doc's TestQuerySlotReleasedOnEveryPath.

// setQueryConcurrency sets the node's query slots on a test configuration.
// It is set after the clamp, so a test may use fewer than the four a
// configured value is clamped to.
func setQueryConcurrency(cfg *config.Config, slots int) {
	cfg.Query.Concurrency = slots
}

// fireWrittenHook is ServeFrame's part for a test that calls the admission
// wrapper directly: the written frame fires its hook.
func fireWrittenHook(frame *transport.Frame) {
	if hook := frame.TakeWrittenHook(); hook != nil {
		hook()
	}
}

// queryConn is a raw, logged-in driver connection that returns errors rather
// than failing the test, so many of them can run on their own goroutines.
type queryConn struct {
	conn *tls.Conn
	br   *bufio.Reader
}

func dialQueryConn(addr, user, password string) (*queryConn, error) {
	tlsCfg, err := transport.MakeClientTLSConfig("", "", transport.TrustPolicy{Insecure: &transport.InsecureTrust{Reason: "server test driver client"}}, addr)
	if err != nil {
		return nil, fmt.Errorf("client TLS config: %w", err)
	}
	conn, err := tls.Dial("tcp", addr, tlsCfg)
	if err != nil {
		return nil, fmt.Errorf("dialling %s: %w", addr, err)
	}
	qc := &queryConn{conn: conn, br: bufio.NewReader(conn)}
	payload, err := bson.Marshal(&LoginRequest{Username: user, Password: password})
	if err != nil {
		return nil, fmt.Errorf("encoding the login: %w", err)
	}
	if err := qc.send(transport.NewFrame(transport.OpAuth, payload)); err != nil {
		return nil, err
	}
	answer, err := qc.read()
	if err != nil {
		return nil, err
	}
	if answer.Opcode != transport.OpAuthOK {
		return nil, fmt.Errorf("login answered %s: %s", answer.Opcode, answer.Payload)
	}
	return qc, nil
}

func (c *queryConn) send(frame *transport.Frame) error {
	if _, err := c.conn.Write(frame.Encode()); err != nil {
		return fmt.Errorf("writing %s: %w", frame.Opcode, err)
	}
	return nil
}

func (c *queryConn) read() (*transport.Frame, error) {
	answer, err := transport.DecodeFrame(c.br)
	if err != nil {
		return nil, fmt.Errorf("reading an answer: %w", err)
	}
	return answer, nil
}

func mustDialQueryConn(t *testing.T, addr, user, password string) *queryConn {
	t.Helper()
	qc, err := dialQueryConn(addr, user, password)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = qc.conn.Close() })
	return qc
}

func queryFrame(t *testing.T, op transport.Opcode, request interface{}) *transport.Frame {
	t.Helper()
	payload, err := bson.Marshal(request)
	if err != nil {
		t.Fatalf("encoding %s: %v", op, err)
	}
	return transport.NewFrame(op, payload)
}

// peakSampler samples its probes at a fixed interval until stopped and keeps
// the largest value of each.
type peakSampler struct {
	stop  chan struct{}
	done  chan struct{}
	peaks []atomic.Int64
}

func startPeakSampler(probes ...func() int64) *peakSampler {
	return startPeakSamplerEvery(time.Millisecond, probes...)
}

// startPeakSamplerEvery is startPeakSampler with a sampling interval, for a
// probe that costs more than a millisecond to read.
func startPeakSamplerEvery(interval time.Duration, probes ...func() int64) *peakSampler {
	sampler := &peakSampler{stop: make(chan struct{}), done: make(chan struct{}), peaks: make([]atomic.Int64, len(probes))}
	go func() {
		defer close(sampler.done)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			for i, probe := range probes {
				if value := probe(); value > sampler.peaks[i].Load() {
					sampler.peaks[i].Store(value)
				}
			}
			select {
			case <-sampler.stop:
				return
			case <-ticker.C:
			}
		}
	}()
	return sampler
}

func (p *peakSampler) finish() []int64 {
	close(p.stop)
	<-p.done
	peaks := make([]int64, len(p.peaks))
	for i := range p.peaks {
		peaks[i] = p.peaks[i].Load()
	}
	return peaks
}

// pipelinedQueryLoad is T-10's and T-10b's client side: conns connections
// each pipeline one request per frame, and a reader answers each in turn,
// sleeping between reads when slow. abandon connections close after sending
// without reading, so their answers' writes fail on the server.
type pipelinedQueryLoad struct {
	addr, user, password string
	abandon              int
	// frames holds each connection's pipelined requests, built on the test
	// goroutine.
	frames    [][]*transport.Frame
	readDelay time.Duration
	// readAfter is how long each connection waits, after sending, before
	// its first read.
	readAfter time.Duration
}

// connect dials and logs in one connection per entry of frames. It is kept
// apart from the load because a login is an Argon2 derivation of 64 MiB
// (config Argon2Memory): 32 of them inside a measured window are 2 GiB of
// heap that has nothing to do with queries.
func (load pipelinedQueryLoad) connect() ([]*queryConn, error) {
	conns := make([]*queryConn, len(load.frames))
	for i := range conns {
		qc, err := dialQueryConn(load.addr, load.user, load.password)
		if err != nil {
			for _, opened := range conns[:i] {
				_ = opened.conn.Close()
			}
			return nil, fmt.Errorf("connection %d: %w", i, err)
		}
		conns[i] = qc
	}
	return conns, nil
}

// runOn sends each connection's frames and reads its answers, and returns
// every connection's error, joined: a failed send or read, an answer to
// nothing, or a second answer to one request. It closes the connections.
func (load pipelinedQueryLoad) runOn(conns []*queryConn) error {
	var wg sync.WaitGroup
	errs := make(chan error, len(conns))
	for conn, qc := range conns {
		wg.Add(1)
		go func(conn int, qc *queryConn) {
			defer wg.Done()
			// A close error after the answers are read changes no result.
			defer func() { _ = qc.conn.Close() }()
			frames := load.frames[conn]
			sent := map[[transport.RequestIDLen]byte]bool{}
			for _, frame := range frames {
				if err := qc.send(frame); err != nil {
					errs <- fmt.Errorf("connection %d: %w", conn, err)
					return
				}
				sent[frame.RequestID] = true
			}
			if conn < load.abandon {
				return
			}
			time.Sleep(load.readAfter)
			if err := qc.conn.SetReadDeadline(time.Now().Add(3 * time.Minute)); err != nil {
				errs <- err
				return
			}
			for range frames {
				time.Sleep(load.readDelay)
				answer, err := qc.read()
				if err != nil {
					errs <- fmt.Errorf("connection %d: %w", conn, err)
					return
				}
				if !sent[answer.RequestID] {
					errs <- fmt.Errorf("connection %d: an answer for a request it did not send, or a second answer for one it did", conn)
					return
				}
				delete(sent, answer.RequestID)
			}
		}(conn, qc)
	}
	wg.Wait()
	close(errs)
	return errors.Join(drain(errs)...)
}

func drain(errs <-chan error) []error {
	var all []error
	for err := range errs {
		all = append(all, err)
	}
	return all
}

// boundedLoadFrames is four pipelined scans per connection over the bucket:
// sorted and filtered, with pages near the 1 MiB ceiling and some over it.
func boundedLoadFrames(t *testing.T, conns int, database, bucket string) [][]*transport.Frame {
	t.Helper()
	all := make([][]*transport.Frame, conns)
	for conn := range all {
		for _, request := range []ScanRequest{
			{Database: database, Bucket: bucket, Sort: map[string]int{"n": -1}, Skip: conn * 10, Limit: 900},
			{Database: database, Bucket: bucket, Filter: map[string]interface{}{"group": "g1"}, Limit: 900},
			{Database: database, Bucket: bucket, Sort: map[string]int{"n": 1}, Limit: 1100},
			{Database: database, Bucket: bucket, Filter: map[string]interface{}{"group": "g2"}, Skip: 100, Limit: 700},
		} {
			all[conn] = append(all[conn], queryFrame(t, transport.OpScan, request))
		}
	}
	return all
}

// waitForZero polls probe until it reads 0, or fails after five seconds.
func waitForZero(t *testing.T, what string, probe func() int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for probe() != 0 {
		if time.Now().After(deadline) {
			t.Fatalf("%s is still %d five seconds after the last answer: a slot was not released", what, probe())
		}
		time.Sleep(5 * time.Millisecond)
	}
}

const (
	boundedSlots   = 4
	boundedCeiling = 1 << 20
)

// TestQueryMemoryBoundedAtCeiling is T-10, the boundedness test: S = 4 slots,
// C = 1 MiB, 32 connections × W = 4 pipelined sorted and filtered scans of a
// 20,000 × 1 KiB bucket, some pages over C, some connections abandoned.
func TestQueryMemoryBoundedAtCeiling(t *testing.T) {
	if testing.Short() {
		t.Skip("128 scans of a 20,000-document bucket")
	}
	qs, addr := newTCPEnabledServer(t, func(cfg *config.Config) {
		cfg.TCP.PipelineFrames = 4
		setQueryConcurrency(cfg, boundedSlots)
		setQueryCeiling(cfg, boundedCeiling)
		// Badger allocates a memtable's arena (about 1.3 x its size) on the Go
		// heap, so one more memtable allocated during the run adds 166 MiB to the
		// live heap at the 128 MiB default and 42 MiB at the floor. The bound
		// below has 64 MiB of slack, sized for the floor (a run under -race over
		// the full package measured 171.8 MiB at the default).
		cfg.Storage.MemtableMB = config.MinMemtableMB
	})
	createTestBucket(t, qs.core, "app", "retained", BucketTypeHash)
	seedRetentionBucket(t, qs.core, "app", "retained", 20000)

	var worstHighWater atomic.Int64
	budgetHook := func(_ string, _, highWater int64) {
		if highWater > worstHighWater.Load() {
			worstHighWater.Store(highWater)
		}
	}
	queryBudgetHook.Store(&budgetHook)
	t.Cleanup(func() { queryBudgetHook.Store(nil) })

	load := pipelinedQueryLoad{
		addr: addr, user: "admin", password: "test123", abandon: 4,
		frames: boundedLoadFrames(t, 32, "app", "retained"),
	}
	conns, err := load.connect()
	if err != nil {
		t.Fatal(err)
	}
	baseline := qs.core.queryRetainedBytes()
	slotSampler := startPeakSampler(func() int64 { return int64(qs.core.queryInFlight()) })
	byteSampler := startPeakSampler(func() int64 { return qs.core.queryRetainedBytes() })
	loadErr := load.runOn(conns)
	peaks := append(slotSampler.finish(), byteSampler.finish()...)
	if loadErr != nil {
		t.Fatalf("every request is answered exactly once: %v", loadErr)
	}

	if peaks[0] > boundedSlots {
		t.Errorf("%d queries held slots at once; at most %d may (QP-1)", peaks[0], boundedSlots)
	}
	if worstHighWater.Load() > boundedCeiling {
		t.Errorf("a query's budget held %d bytes, over the %d-byte ceiling", worstHighWater.Load(), boundedCeiling)
	}
	// The measured bytes are the retained elements, one copy of the role
	// table's three, so the reached bound is S × C.
	if bound := int64(boundedSlots * boundedCeiling); peaks[1]-baseline > bound {
		t.Errorf("queries held %.1f MiB at once; S = %d slots of C = %d MiB allow %.1f MiB (S × C): "+
			"query memory is not bounded by S × C", float64(peaks[1]-baseline)/(1<<20), boundedSlots, boundedCeiling>>20, float64(bound)/(1<<20))
	}
	waitForZero(t, "the query in-flight count", qs.core.queryInFlight)
}
