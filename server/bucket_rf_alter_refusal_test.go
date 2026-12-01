package server

import (
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/transport"
)

// The alter's refusals (bucket-replication-rev8-spec §4.3; build doc steps
// 2.5 to 2.7). Every refusal is judged before the entry is logged, so a
// refused alter is in no node's log. The CLI's exit class is the fixed mapping
// of the wire code (cli/classify.go: UNAVAILABLE exits ExitUnavailable, every
// other code and a success: false body ExitRefused); the server package
// cannot import cli, so the code is what these tests assert.

// alterRefusalBody is the message of an alter refused with a success: false
// body; an error frame or an accepted alter fails the test.
func alterRefusalBody(t *testing.T, frame *transport.Frame) string {
	t.Helper()
	if frame.Opcode == transport.OpError {
		t.Fatalf("the alter was refused with an error frame, want a success: false body: %s", frame.Payload)
	}
	var answer AlterBucketResponse
	if err := bson.Unmarshal(frame.Payload, &answer); err != nil {
		t.Fatalf("decoding the alter's answer: %v", err)
	}
	if answer.Success {
		t.Fatalf("the alter was accepted, want a refusal: %+v", answer)
	}
	return answer.Message
}

// createRemedies are the create's own remedies: an alter refused in them tells
// the user to do something the alter is not.
var createRemedies = []string{"leave replication_factor out", "create the bucket", "or create", "asks for replication_factor"}

// requireAlterWords fails if message is the create's refusal rather than the
// alter's (spec §4.3, B F-4).
func requireAlterWords(t *testing.T, message string, want ...string) {
	t.Helper()
	for _, remedy := range createRemedies {
		if strings.Contains(message, remedy) {
			t.Errorf("the alter's refusal carries the create's remedy %q: %q", remedy, message)
		}
	}
	for _, text := range want {
		if !strings.Contains(message, text) {
			t.Errorf("the alter's refusal does not say %q: %q", text, message)
		}
	}
}

// waitForAlterFeature waits until every running node has heard every other
// advertise bucket_rf_alter.
func waitForAlterFeature(t *testing.T, tc *testCluster) {
	t.Helper()
	pollUntil(t, "every node hears every other advertise bucket_rf_alter", func() bool {
		for _, node := range tc.nodes {
			c := node.server.core.cluster
			c.featuresMu.RLock()
			for _, member := range c.Members() {
				if member.ID != c.self.ID && !c.memberFeatures[member.ID][featureBucketRFAlter] {
					c.featuresMu.RUnlock()
					return false
				}
			}
			c.featuresMu.RUnlock()
		}
		return true
	})
}
