package wire

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// ddlTransientBudget is how long a DDL statement keeps repeating itself while the node refuses it
// NO_QUORUM or LEASE_LAPSED (BUG-0871). Both clear with the next completed lease round, about one
// heartbeat, so a few seconds covers a slow round without hiding a majority that is really gone.
var ddlTransientBudget = 5 * time.Second

// ddlTransientFirstWait and ddlTransientMaxWait bound the pause between two tries; it doubles.
const (
	ddlTransientFirstWait = 50 * time.Millisecond
	ddlTransientMaxWait   = 500 * time.Millisecond
)

// transientDDLRefusal reports whether err is a refusal that passes by itself and that a
// repeatable statement may therefore be retried on: LEASE_LAPSED or NO_QUORUM, by code.
func transientDDLRefusal(err error) bool {
	var refusal *cluster.Error
	return errors.As(err, &refusal) && (refusal.Code == cluster.CodeNoQuorum || refusal.Code == cluster.CodeLeaseLapsed)
}

// retryTransientDDL runs attempt until it succeeds, fails with something else, or the budget or
// ctx ends. attempt must be safe to repeat: create bucket is (createRun resumes where an
// earlier run stopped). repeat is the statement the developer would type again. When the bound
// ends on a transient refusal, the refusal keeps its code and gains the command to repeat.
func retryTransientDDL[T any](ctx context.Context, repeat string, attempt func() (T, error)) (T, error) {
	deadline := time.Now().Add(ddlTransientBudget)
	wait := ddlTransientFirstWait
	for {
		result, err := attempt()
		if err == nil || !transientDDLRefusal(err) {
			return result, err
		}
		if time.Now().Add(wait).After(deadline) || ctx.Err() != nil {
			return result, fmt.Errorf("%w. The node repeated it for %s and the refusal did not clear. Run 'nodes' to see which voters are down, then run '%s' again once a majority answers: it is safe to repeat",
				err, ddlTransientBudget, repeat)
		}
		select {
		case <-time.After(wait):
		case <-ctx.Done():
		}
		wait = min(wait*2, ddlTransientMaxWait)
	}
}
