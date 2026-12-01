package server

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/store"
	"github.com/hoarddb/hoarddb-server/transport"
)

// Claim/ack build step 15: BUG-0548's rule for claim (claim-ack-spec 5.4,
// CA-16). A claim the owner applied is answered with its lease and entries
// although its write fell short, in claim's own words: the entries come back
// when the lease ends, and claiming again is safe, the reverse of pop's advice.

// popsAdvice is the phrase of pop's texts a claim's must never carry.
var popsAdvice = []string{"do not pop again", "Do not pop again"}

// requireClaimsWords fails unless message carries want and none of pop's
// advice.
func requireClaimsWords(t *testing.T, what, message, want string) {
	t.Helper()
	if !strings.Contains(message, want) {
		t.Errorf("%s: the message does not say %q: %s", what, want, message)
	}
	for _, advice := range popsAdvice {
		if strings.Contains(message, advice) {
			t.Errorf("%s: the message gives pop's advice %q to a claim: %s", what, advice, message)
		}
	}
}

// TestClaimWhoseSyncFailsStillAnswersItsLease is BUG-0548's path 1 for claim,
// on a node that logs nothing: a claim that moved an entry under a lease and
// whose sync then failed is answered with its lease and entry, applied, in
// claim's text 4; a claim that wrote (it dead-lettered) and took nothing is
// answered claim's text 3, an error. Guards: claim left out of the single-node
// branch's outer guard; claim given pop's text.
func TestClaimWhoseSyncFailsStillAnswersItsLease(t *testing.T) {
	s, kv := newCountingServer(t)
	clock := withLeaseClock(s)
	handler := NewHandler(s)
	createDurabilityBucket(t, s, "dying", BucketTypeFIFO)
	handlerSend(t, handler, transport.OpFIFOPush, PushRequest{Database: "app", Bucket: "jobs", Data: map[string]interface{}{"n": "job-first"}})
	handlerSend(t, handler, transport.OpFIFOPush, PushRequest{Database: "app", Bucket: "dying", Data: map[string]interface{}{"n": "dies"}})

	kv.failWith = errors.New("input/output error")
	answer, err := handler(t.Context(), transport.NewFrame(transport.OpQueueClaim, mustMarshalBSON(t, ClaimRequest{Database: "app", Bucket: "jobs"})))
	kv.failWith = nil
	if err != nil {
		t.Fatalf("claim: handler: %v", err)
	}
	if answer.Opcode == transport.OpError || poppedMarker(answer) != "job-first" {
		t.Fatalf("a claim whose sync failed was answered %s without its entry, which is under a lease nobody holds: %.400s", answer.Opcode, answer.Payload)
	}
	reply := bson.Raw(answer.Payload)
	if outcome, _ := reply.Lookup("write_outcome").StringValueOK(); outcome != outcomeApplied {
		t.Errorf("a claim whose sync failed carries write_outcome %q, want %q", outcome, outcomeApplied)
	}
	if lease, _ := reply.Lookup("lease_id").StringValueOK(); lease == "" {
		t.Errorf("a claim whose sync failed was answered without its lease: %s", reply)
	}
	message, _ := reply.Lookup("message").StringValueOK()
	requireClaimsWords(t, "the answered claim whose sync failed", message, "the lease may not exist")
	for _, want := range []string{"claimed from app.jobs, but", "input/output error", "Check the node's disk"} {
		requireClaimsWords(t, "the answered claim whose sync failed", message, want)
	}

	for claims := 0; claims < store.MaxDeliveries; claims++ {
		handlerSend(t, handler, transport.OpQueueClaim, ClaimRequest{Database: "app", Bucket: "dying", LeaseMs: 1_000})
		clock.advance(2 * time.Second)
	}
	kv.failWith = errors.New("input/output error")
	answer, err = handler(t.Context(), transport.NewFrame(transport.OpQueueClaim, mustMarshalBSON(t, ClaimRequest{Database: "app", Bucket: "dying"})))
	kv.failWith = nil
	if err != nil {
		t.Fatalf("claim: handler: %v", err)
	}
	if dead := bucketStateOf(t, s, "app", "dying").Dead; dead != 1 {
		t.Fatalf("setup: the claim after %d deliveries left %d dead entries, want 1", store.MaxDeliveries, dead)
	}
	refused := refusalOf(t, answer)
	if refused.WriteOutcome != outcomeUnknown {
		t.Errorf("a claim that took nothing and whose sync failed is write_outcome %q, want %q", refused.WriteOutcome, outcomeUnknown)
	}
	for _, want := range []string{"the claim on app.dying", "input/output error", "claim again", "Check the node's disk"} {
		requireClaimsWords(t, "the unanswered claim whose sync failed", refused.Message, want)
	}
}
