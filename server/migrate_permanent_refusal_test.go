package server

import (
	"context"
	"crypto/rand"
	"strings"
	"testing"
)

// TestARefusalForGoodEndsWithTheNextFailureThatIsNot: a stream whose latest
// attempt failed for another reason (the peer is down, say) is "not yet"
// again, so a pull waits for it as before.
func TestARefusalForGoodEndsWithTheNextFailureThatIsNot(t *testing.T) {
	tc := newTestCluster(t, 2, 2)
	defer tc.stop()
	toPeer := streamTo(t, tc, 0, 1)

	toPeer.markFailed(errHandshakeRefusedForGood)
	if toPeer.handshakeRefusedForGood() == nil {
		t.Fatalf("a refusal for good was not recorded")
	}
	toPeer.markFailed(context.DeadlineExceeded)
	if refusal := toPeer.handshakeRefusedForGood(); refusal != nil {
		t.Errorf("a later failure of another kind left the refusal in place: %v", refusal)
	}
}

// TestTheLostChainRefusalNamesTheSourceNotThisNode: the refusal is read on the
// puller (migrate's output, the sweep's WARN) as well as on the source, so
// "this node" would send an operator to empty the puller's data directory,
// which may hold the only good copy. It names the source, and the command that
// has its id.
func TestTheLostChainRefusalNamesTheSourceNotThisNode(t *testing.T) {
	tc := newTestCluster(t, 2, 2)
	defer tc.stop()
	toPuller := streamTo(t, tc, 0, 1)
	sourceID, pullerID := tc.addrs[0], tc.addrs[1]

	chain := tc.nodes[0].server.core.wal.Incarnations()
	chain[0].Legacy = true
	foreign := make([]byte, 16)
	if _, err := rand.Read(foreign); err != nil {
		t.Fatalf("setup: reading random bytes: %v", err)
	}
	_, err := toPuller.judge(ReplPosition{Known: true, AppliedThrough: 1, Incarnation: foreign}, chain)
	if err == nil {
		t.Fatalf("a position under an unknown incarnation, against a chain with a legacy first link, was not refused")
	}
	text := err.Error()
	for _, want := range []string{
		sourceID + "'s wal/incarnation.bson is missing",
		"Restore that file on " + sourceID,
		"'remove-node " + sourceID + "'",
		"empty " + sourceID + "'s data directory",
	} {
		if !strings.Contains(text, want) {
			t.Errorf("the lost-chain refusal does not say %q: %s", want, text)
		}
	}
	if strings.Contains(text, "this node") {
		t.Errorf("the lost-chain refusal says \"this node\", which the puller reads as itself: %s", text)
	}
	if strings.Contains(text, "empty "+pullerID) {
		t.Errorf("the lost-chain refusal sends the operator to empty the puller %s: %s", pullerID, text)
	}
}
