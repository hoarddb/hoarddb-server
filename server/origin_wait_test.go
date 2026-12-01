package server

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/hoarddb/hoarddb-server/transport"
)

// Spec §20.8.6, as the owner ruled on 2026-10-09: a copy behind its owner's
// base waits for the old owner's stream while that stream keeps bringing it
// forward. It is copied afresh after one write-concern timeout with no
// progress, or at ten write-concern timeouts from its first wait, whichever
// comes first.

// pushPace delays every replication push on the connections it wraps, and
// after deliver pushes (0: no limit) holds every later one until its context
// ends: a stream that drains slowly, and one that stops. Its state is shared
// by every connection the peer dials while it is in place.
type pushPace struct {
	delay   time.Duration
	deliver int64
	// held reads how many entries the replica behind the stream holds (-1:
	// none). When set, the pace records when a push raised it: the event the
	// follower's wait clock starts from (spec §20.8.6), which a frame that
	// carries none of the bucket's entries does not move.
	held func() int64

	delivered atomic.Int64
	mu        sync.Mutex
	first     time.Time
	last      time.Time
	advanced  time.Time
}

func (p *pushPace) wrap(inner peerConn) peerConn { return &pacedPushConn{peerConn: inner, pace: p} }

// lastAdvanced is when a push last raised the replica's count; zero if none
// did, or if the pace has no held reader.
func (p *pushPace) lastAdvanced() time.Time {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.advanced
}

// reserve claims one of the deliver slots, or reports that none is left. The
// claim is atomic: two pushes in flight at once cannot both take the last slot.
func (p *pushPace) reserve() bool {
	if p.delivered.Add(1) > p.deliver && p.deliver > 0 {
		p.delivered.Add(-1)
		return false
	}
	return true
}

type pacedPushConn struct {
	peerConn
	pace *pushPace
}

func (c *pacedPushConn) SendRequest(ctx context.Context, lane transport.Lane, op transport.Opcode, payload []byte) (*transport.Frame, error) {
	if op != transport.OpReplPush {
		return c.peerConn.SendRequest(ctx, lane, op, payload)
	}
	if !c.pace.reserve() {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	select {
	case <-time.After(c.pace.delay):
	case <-ctx.Done():
		c.pace.delivered.Add(-1)
		return nil, ctx.Err()
	}
	var before int64
	if c.pace.held != nil {
		before = c.pace.held()
	}
	frame, err := c.peerConn.SendRequest(ctx, lane, op, payload)
	if err != nil {
		c.pace.delivered.Add(-1)
		return frame, err
	}
	now := time.Now()
	c.pace.mu.Lock()
	if c.pace.first.IsZero() {
		c.pace.first = now
	}
	c.pace.last = now
	if c.pace.held != nil && c.pace.held() > before {
		c.pace.advanced = now
	}
	c.pace.mu.Unlock()
	return frame, nil
}
