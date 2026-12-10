package cli

import (
	"bytes"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-go/ring"
	ringwire "github.com/hoarddb/hoarddb-wire"
)

// TestDriverRetryNoticeHasTheSameLines: the driver's OnRetry prints the waiting notice the
// verbs share (ringdial.go), so a user sees the words while a refusal that clears by itself is
// waited out. The line names the command 'nodes' in quotes, which TestOneGrammarForEveryQuotedFix
// parses.
// [BREAK: withDriverRetryNotice leaves OnRetry nil]
func TestDriverRetryNoticeHasTheSameLines(t *testing.T) {
	cases := []struct {
		attempt        int
		elapsed, limit time.Duration
		code           ringwire.Code
		want           string
	}{
		{1, 0, 30 * time.Second, ringwire.CodeNoQuorum,
			"Waiting for the cluster to serve (NO_QUORUM): retrying for up to 30 s. Press Ctrl-C to stop; run 'nodes' to see which members are down.\n"},
		{9, 10 * time.Second, 30 * time.Second, ringwire.CodeLeaseLapsed,
			"Still waiting for the cluster to serve (LEASE_LAPSED): 10 s of 30 s used. Press Ctrl-C to stop; run 'nodes' to see which members are down.\n"},
	}
	for _, row := range cases {
		var driver bytes.Buffer
		options := withDriverRetryNotice(ring.Options{}, &driver)
		if options.OnRetry == nil {
			t.Fatal("withDriverRetryNotice set no OnRetry")
		}
		options.OnRetry(ring.RetryNotice{Code: row.code, Attempt: row.attempt, Elapsed: row.elapsed, Limit: row.limit})
		if driver.String() != row.want {
			t.Errorf("attempt %d: the driver notice is %q, want %q", row.attempt, driver.String(), row.want)
		}
		if !strings.Contains(driver.String(), "run 'nodes' to see which members are down") {
			t.Errorf("attempt %d: the notice does not name the command that shows the members: %q", row.attempt, driver.String())
		}
	}
}
