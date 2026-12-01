package cli

import (
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/hoarddb/hoarddb-server/ringclient"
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
		const stop = "Press Ctrl-C to stop; run 'nodes' to see which members are down."
		if notice.Attempt <= 1 {
			_, _ = fmt.Fprintf(w, "Waiting for the cluster to serve (%s): retrying for up to %d s. %s\n", notice.Code, int(notice.Limit/time.Second), stop)
			return
		}
		_, _ = fmt.Fprintf(w, "Still waiting for the cluster to serve (%s): %d s of %d s used. %s\n", notice.Code, int(notice.Elapsed/time.Second), int(notice.Limit/time.Second), stop)
	}
}
