package cli

import (
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/hoarddb/hoarddb-server/ringclient"
)

// The words of the waiting notice, shared by the ringclient notice below and the driver notice
// (ringdial.go:withDriverRetryNotice) so a user reads the same lines whichever client waits.
const (
	retryFirstFormat = "Waiting for the cluster to serve (%s): retrying for up to %d s. %s\n"
	retryLaterFormat = "Still waiting for the cluster to serve (%s): %d s of %d s used. %s\n"
	retryStopText    = "Press Ctrl-C to stop; run 'nodes' to see which members are down."
)

// ringRetryNotice is the ringclient.Options.OnRetry of every ring dial. The client waits out a
// NO_QUORUM or a LEASE_LAPSED by itself, for up to its request timeout, and a command that
// printed nothing meanwhile would look hung (Developer-First rule 3: name what it waits for).
// The line goes to w, the stderr of the verb or session, so a report on stdout and the REPL's
// prompt line stay as they were; a dump's members share one writer, hence the lock.
func ringRetryNotice(w io.Writer) func(ringclient.RetryNotice) {
	var lock sync.Mutex
	return func(notice ringclient.RetryNotice) {
		lock.Lock()
		defer lock.Unlock()
		if notice.Attempt <= 1 {
			_, _ = fmt.Fprintf(w, retryFirstFormat, notice.Code, int(notice.Limit/time.Second), retryStopText)
			return
		}
		_, _ = fmt.Fprintf(w, retryLaterFormat, notice.Code, int(notice.Elapsed/time.Second), int(notice.Limit/time.Second), retryStopText)
	}
}
