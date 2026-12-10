package ringclient

import (
	"context"
	"errors"
	"math/rand/v2"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
	"github.com/hoarddb/hoarddb-server/transport"
)

// The retry of NO_QUORUM, LEASE_LAPSED and STOPPING (an owner decision of 2026-11-16: callers should ride out a brief election). Both refusals are brief
// and node-wide: a lease round that ran late, an election (BUG-0808, BUG-0899). The rule is the
// public Go driver's (ring_retry.go: ringRetryRule, resendsSpent, backoffDelay): a read, and a
// write that repeats to the same effect, is sent again under the same request id until the
// caller's deadline; a write that would apply again if the owner's dedupe window lost the
// first send is sent again once; the wait between sends is a random duration below a limit
// that starts at 100 ms and doubles to 5 s. Every other refusal is returned at once.

// repeatKind is how a request may be sent again after NO_QUORUM or LEASE_LAPSED.
type repeatKind uint8

const (
	// repeatUntilDeadline is a read, or a write that applies the same value or answers that
	// it already landed when it is sent twice.
	repeatUntilDeadline repeatKind = iota
	// repeatOnce is a write that applies again when sent twice outside the dedupe window: an
	// increment, a push, a pop, a take, a claim.
	repeatOnce
)

const (
	retryBackoffBase = 100 * time.Millisecond
	retryBackoffMax  = 5 * time.Second
	// retryNoticeEvery is how often Options.OnRetry is called while the refusals go on.
	retryNoticeEvery = 5 * time.Second
)

// keyedRepeatKind is the kind of one keyed request, by the driver's table.
func keyedRepeatKind(request wire.RingKeyedRequest) repeatKind {
	if request.Read != nil {
		return repeatUntilDeadline
	}
	return opRepeatKind(request.Op)
}

// opRepeatKind is the kind of one write operation. A class this client does not know is
// never assumed safe to repeat.
func opRepeatKind(op cluster.Op) repeatKind {
	switch op.Class {
	case cluster.OpInsert, cluster.OpUpsert, cluster.OpDelete, cluster.OpAck, cluster.OpRelease, cluster.OpExtend:
		return repeatUntilDeadline
	case cluster.OpStoreVerb:
		if len(op.Fields) == 1 && op.Fields[0].Verb == cluster.VerbPut {
			return repeatUntilDeadline
		}
	case cluster.OpUpdate:
		for _, field := range op.Fields {
			switch field.OpCode {
			case cluster.UpdateSet, cluster.UpdateUnset, cluster.UpdateRenameTo:
			default:
				return repeatOnce
			}
		}
		return repeatUntilDeadline
	}
	return repeatOnce
}

// batchRepeatKind is once when any operation is: the frame is sent again whole.
func batchRepeatKind(ops []cluster.Op) repeatKind {
	for _, op := range ops {
		if opRepeatKind(op) == repeatOnce {
			return repeatOnce
		}
	}
	return repeatUntilDeadline
}

// passesByItself reports whether err is a refusal that a later send may not get. DECL_UNAVAILABLE is
// not here: the Go driver retries it, and the ring commands that need it resend it themselves
// (cli/ringrestore_create.go:resendsCreate), so this client's rule stays the two codes it was written
// for.
func passesByItself(err error) bool {
	var refusal *Error
	return errors.As(err, &refusal) && (refusal.Code == cluster.CodeNoQuorum || refusal.Code == cluster.CodeLeaseLapsed || refusal.Code == cluster.CodeStopping)
}

// callRepeating is call that sends the same frame again on NO_QUORUM and LEASE_LAPSED, as
// kind allows. A context with no deadline gets the client's request timeout for the whole
// call, so the waiting is bounded. When the deadline ends the waiting the last refusal is
// returned: it names what the node is doing and the fix.
func (c *Client) callRepeating(ctx context.Context, kind repeatKind, op transport.Opcode, id [16]byte, payload []byte) ([]byte, error) {
	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		timeout := c.opts.RequestTimeout
		if timeout <= 0 {
			timeout = defaultRequestTimeout
		}
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}
	began := time.Now()
	var lastNotice time.Time
	for resends := 0; ; resends++ {
		reply, err := c.call(ctx, op, id, payload)
		if !passesByItself(err) || kind == repeatOnce && resends >= 1 {
			return reply, err
		}
		if c.opts.OnRetry != nil && (resends == 0 || time.Since(lastNotice) >= retryNoticeEvery) {
			lastNotice = time.Now()
			var limit time.Duration
			if deadline, ok := ctx.Deadline(); ok {
				limit = deadline.Sub(began)
			}
			var refusal *Error
			_ = errors.As(err, &refusal) // passesByItself held, so it is one
			c.opts.OnRetry(RetryNotice{Code: refusal.Code, Attempt: resends + 1, Elapsed: time.Since(began), Limit: limit})
		}
		wait := time.NewTimer(backoffDelay(resends + 1))
		select {
		case <-ctx.Done():
			wait.Stop()
			return nil, err
		case <-wait.C:
		}
	}
}

// backoffDelay is the wait before the next send after failures refusals in a row.
func backoffDelay(failures int) time.Duration {
	limit := retryBackoffBase
	for step := 1; step < failures && limit < retryBackoffMax; step++ {
		limit *= 2
	}
	return rand.N(min(limit, retryBackoffMax))
}
