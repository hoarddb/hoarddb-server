package wire

import (
	"context"
	"errors"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// forwardRaceWait is how long a write that raced a membership change is sent again (BUG-1028).
// The member that took the write and the owner it chose apply the same membership round from
// the same Raft log a few milliseconds apart, so the refusal that gap produces passes by itself;
// one that lasts past the wait is a real disagreement and the client is told so.
var forwardRaceWait = 2 * time.Second

const (
	forwardRaceStep    = 10 * time.Millisecond
	forwardRaceStepMax = 100 * time.Millisecond
)

// racedForward marks the refusal of a forwarded write or read that may have lost a race with a membership
// change: the owner's STALE_EPOCH (it fenced the frame's epoch) or NOT_OWNER (it is not the owner
// in the table it applied by now, and a forwarded write is never forwarded twice). The same
// codes also come from refusals that waiting does not change ("connect to the owner and run it
// there"), which never carry the marker, so only the refusal the owner itself sent is resent.
type racedForward struct{ cause error }

func (e *racedForward) Error() string { return e.cause.Error() }

func (e *racedForward) Unwrap() error { return e.cause }

// markRacedForward is err, marked when it is such a refusal. It is applied to the answer of
// WriteForwarder.ForwardWrite and to the send of a forwarded read (forwardRead), and to nothing else.
func markRacedForward(err error) error {
	var refusal *cluster.Error
	if errors.As(err, &refusal) && (refusal.Code == cluster.CodeStaleEpoch || refusal.Code == cluster.CodeNotOwner) {
		return &racedForward{cause: err}
	}
	return err
}

// unmarkRacedForward is err as the client reads it: the refusal itself, without the marker.
func unmarkRacedForward(err error) error {
	var marker *racedForward
	if errors.As(err, &marker) {
		return marker.cause
	}
	return err
}

// resendRacedForward runs send, one whole pass of a write or a read through this node (admission against
// the table as it is now, then the forward to the owner that table names), again while it fails
// with a racedForward, until forwardRaceWait or ctx ends. Sending the whole pass again, not only
// the frame, is the point: resending to the owner chosen before re-stamps the frame with a newer
// epoch and meets NOT_OWNER at an owner the newer table no longer names. The request id is
// unchanged, so a write that did land is answered from the owner's dedupe entry; a read takes no
// position, so sending it again applies nothing (BUG-1030). What it returns
// is the last answer with the marker removed.
func resendRacedForward[T any](ctx context.Context, send func() (T, error)) (T, error) {
	deadline := time.Now().Add(forwardRaceWait)
	step := forwardRaceStep
	for {
		answer, err := send()
		var marker *racedForward
		if !errors.As(err, &marker) || time.Now().Add(step).After(deadline) {
			return answer, unmarkRacedForward(err)
		}
		select {
		case <-ctx.Done():
			return answer, unmarkRacedForward(err)
		case <-time.After(step):
		}
		step = min(step*2, forwardRaceStepMax)
	}
}
