package cli

import (
	"bytes"
	"testing"
	"time"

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
