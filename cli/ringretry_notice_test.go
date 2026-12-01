package cli

import (
	"bytes"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-go/ring"
	ringwire "github.com/hoarddb/hoarddb-wire"
	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/ringclient"
)

// TestARetryNoticeNamesWhatTheCommandWaitsFor: a refusal that clears by itself is waited out
// inside the client, and the command prints nothing while it does, so the notice says what is
// being waited for, for how long at most, and how to stop (Developer-First rule 3). It goes to
// the stream it is given (stderr), never to a report on stdout.
// [BREAK: ringRetryNotice returns nil]
func TestARetryNoticeNamesWhatTheCommandWaitsFor(t *testing.T) {
	var stderr bytes.Buffer
	notice := ringRetryNotice(&stderr)
	if notice == nil {
		t.Fatal("ringRetryNotice gave no callback")
	}
	notice(ringclient.RetryNotice{Code: cluster.CodeNoQuorum, Attempt: 1, Elapsed: 0, Limit: 30 * time.Second})
	want := "Waiting for the cluster to serve (NO_QUORUM): retrying for up to 30 s. Press Ctrl-C to stop; run 'nodes' to see which members are down.\n"
	if got := stderr.String(); got != want {
		t.Fatalf("the notice is %q, want %q", got, want)
	}
	stderr.Reset()
	notice(ringclient.RetryNotice{Code: cluster.CodeLeaseLapsed, Attempt: 9, Elapsed: 10 * time.Second, Limit: 30 * time.Second})
	want = "Still waiting for the cluster to serve (LEASE_LAPSED): 10 s of 30 s used. Press Ctrl-C to stop; run 'nodes' to see which members are down.\n"
	if got := stderr.String(); got != want {
		t.Fatalf("the later notice is %q, want %q", got, want)
	}
}

// TestDriverRetryNoticeHasTheSameLines: the driver's OnRetry (B's dials) prints the lines the
// ringclient notice prints, from one set of texts, so a user sees the same words whichever
// client waits. The line names the command 'nodes' in quotes, which TestOneGrammarForEveryQuotedFix
// parses.
// [BREAK: withDriverRetryNotice leaves OnRetry nil]
func TestDriverRetryNoticeHasTheSameLines(t *testing.T) {
	cases := []struct {
		attempt        int
		elapsed, limit time.Duration
	}{
		{1, 0, 30 * time.Second},
		{9, 10 * time.Second, 30 * time.Second},
	}
	for _, row := range cases {
		var old, driver bytes.Buffer
		ringRetryNotice(&old)(ringclient.RetryNotice{Code: cluster.CodeNoQuorum, Attempt: row.attempt, Elapsed: row.elapsed, Limit: row.limit})
		options := withDriverRetryNotice(ring.Options{}, &driver)
		if options.OnRetry == nil {
			t.Fatal("withDriverRetryNotice set no OnRetry")
		}
		options.OnRetry(ring.RetryNotice{Code: ringwire.Code(cluster.CodeNoQuorum), Attempt: row.attempt, Elapsed: row.elapsed, Limit: row.limit})
		if driver.String() != old.String() || !strings.Contains(driver.String(), "run 'nodes' to see which members are down") {
			t.Errorf("attempt %d: the driver notice is %q, the ringclient notice %q", row.attempt, driver.String(), old.String())
		}
	}
}
