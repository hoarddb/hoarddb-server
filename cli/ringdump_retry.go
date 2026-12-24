package cli

import (
	"errors"
	"fmt"
	"time"

	"github.com/hoarddb/hoarddb-go/ring"
	ringwire "github.com/hoarddb/hoarddb-wire"
)

// ringDumpPageTries is how many times a dump asks for one data page in all when the ring
// refuses it because a slot moved or the reader's view is stale: the first call and the
// retries.
const ringDumpPageTries = 5

// ringDumpPageRetryWait is how long a dump waits between two attempts at a refused page: one
// driver view-refresh throttle plus a second. It is a variable only so a test can shorten
// it; a shipped run waits six seconds.
var ringDumpPageRetryWait = 6 * time.Second

// retryMovedPage runs one data-page call and retries it while the ring refuses it because
// a slot moved, its owner is down, or the driver's view of the owner is behind the cluster.
// what names the page in the failure text; call closes over the request, so every attempt asks
// for the same cursor.
//
// This is the only retry a dump makes, and it is a retry of a call that returned nothing:
// an entity already written to the file is never read again. Any other error is returned at
// once and untouched - a permission refusal, a lost document or a broken connection is not a
// membership change, and asking again would only repeat it.
func (r *ringDumpRun) retryMovedPage(what string, call func() error) error {
	for attempt := 1; ; attempt++ {
		// A keepalive learns of an ended snapshot before the reads reach that node.
		if err := r.session.endedError(); err != nil {
			return err
		}
		err := call()
		if err == nil {
			return nil
		}
		refusalCode, isRefusal := ringDumpPageRefusal(err)
		if !isRefusal {
			return err
		}
		if attempt >= ringDumpPageTries {
			// The text is a *RingError rather than the driver's error itself, because
			// ringFailure prints a refusal's own message and would hide the fix and the
			// count. Its Err keeps the refusal in the chain, so errors.As still finds it and
			// the exit stays the code's own class (8).
			reason := fmt.Sprintf("%s still answered %s after %d tries, %s apart. The ring is changing its members or an owner is down: run 'nodes' to see the members, then run the same dump again.",
				what, refusalCode, ringDumpPageTries, ringDumpPageWaitText())
			return &RingError{
				Code:    refusalCode.String(),
				Message: reason,
				Exit:    refusalCode.Exit(),
				Err:     fmt.Errorf("%s was refused %d times in a row: %w", what, ringDumpPageTries, err),
			}
		}
		if err := r.waitForPageRetry(); err != nil {
			return err
		}
	}
}

// ringRefusalCodeOf is the refusal code a ring refusal carries, and whether err is one at all.
// A setup or encoding failure is not a refusal, so it answers 0 and false; no caller branches on
// any other error value, so a non-refusal has no error to carry. The code is found through
// errors.As and never by a type assertion on the error itself: every admin call the dump makes
// is answered by ring/admin.go:Client.adminWithID, which wraps the refusal
// ("describe_bucket: BUCKET_DROPPING: ...").
func ringRefusalCodeOf(err error) (ringwire.Code, bool) {
	refusal, isRefusal := ringRefusalOf(err)
	if !isRefusal {
		return 0, false
	}
	return refusal.Code, true
}

// ringRefusalOf is the driver's refusal and whether err carries one at all: the two sites that
// quote the server's own words read the message off it, and everything else reads only the code.
func ringRefusalOf(err error) (*ring.Error, bool) {
	var refusal *ring.Error
	if !errors.As(err, &refusal) {
		return nil, false
	}
	return refusal, true
}

// ringDumpPageRefusal reports whether a page read was refused because the ring is moving the
// slot that holds it or the driver's view of the owner is stale, and with which code. It reads
// the code, never the text. The driver never resends NOT_OWNER or STALE_EPOCH by itself: it only
// asks its watcher for a fresh view, which the wait in waitForPageRetry outlasts.
func ringDumpPageRefusal(err error) (ringwire.Code, bool) {
	code, isRefusal := ringRefusalCodeOf(err)
	if !isRefusal {
		return 0, false
	}
	switch code {
	case ringwire.CodeStateMoved, ringwire.CodeOwnerDown, ringwire.CodeNotOwner, ringwire.CodeStaleEpoch:
		return code, true
	}
	return 0, false
}

// waitForPageRetry waits one retry interval. The select on the run's context is what makes
// Ctrl-C end the wait at once instead of at the end of the interval: the context error it
// returns sends the run down the interrupt path of r.fail.
func (r *ringDumpRun) waitForPageRetry() error {
	timer := time.NewTimer(ringDumpPageRetryWait)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-r.ctx.Done():
		return fmt.Errorf("waiting to retry a page the ring refused: %w", r.ctx.Err())
	}
}

// ringDumpPageWaitText is the wait as the refusal text says it: "6 seconds" for the shipped
// interval, and the duration's own text otherwise, so a test that shortens the wait is not told
// a figure the run never used.
func ringDumpPageWaitText() string {
	if ringDumpPageRetryWait == 6*time.Second {
		return "6 seconds"
	}
	return ringDumpPageRetryWait.String()
}
