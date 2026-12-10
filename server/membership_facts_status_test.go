package server

import (
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"
)

// TestStatusCarriesTheMembershipFactsOfAClusterNode: [admission spec S1, section 4.10, the field
// half of TestStatusNamesActualAndDeclaredRFAndTheCommand (cluster/wire holds the text half): a
// cluster-mode node's health answer carries membership_facts, read from the cluster state it has
// applied, under that name on the wire; the membership field (join state) keeps its own meaning].
// Red while HealthResponse has no such field.
//
// The old second half asserted that a zero-config node sends no membership_facts. It has no
// subject left: a zero-config node is a one-node cluster, so it reports the founder's facts and would repeat the first half.
func TestStatusCarriesTheMembershipFactsOfAClusterNode(t *testing.T) {
	qs := ringClusterService(t, ringClusterPeerPort(t), nil, nil)
	ringClusterStart(t, qs)
	health, err := qs.core.HealthCheck()
	if err != nil {
		t.Fatal(err)
	}
	if want := "1 voter, 1 alive."; !strings.HasPrefix(health.MembershipFacts, want) {
		t.Fatalf("a founder's membership_facts is %q, want it to start %q", health.MembershipFacts, want)
	}
	if health.MembershipFacts != qs.ringNode.MembershipFacts() {
		t.Fatalf("health carries %q and the node's applied state says %q", health.MembershipFacts, qs.ringNode.MembershipFacts())
	}
	raw, err := bson.Marshal(health)
	if err != nil {
		t.Fatal(err)
	}
	var onWire bson.M
	if err := bson.Unmarshal(raw, &onWire); err != nil {
		t.Fatal(err)
	}
	if onWire["membership_facts"] != health.MembershipFacts {
		t.Fatalf("the wire document carries membership_facts %v, want %q", onWire["membership_facts"], health.MembershipFacts)
	}
}
