package server

import (
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"
)

// TestStatusCarriesTheMembershipFactsOfAClusterNode: [admission spec S1, section 4.10, the field
// half of TestStatusNamesActualAndDeclaredRFAndTheCommand (cluster/wire holds the text half): a
// cluster-mode node's health answer carries membership_facts, read from the cluster state it has
// applied, under that name on the wire; a zero-config node sends none, and the membership field
// (join state) keeps its own meaning]. Red while HealthResponse has no such field.
func TestStatusCarriesTheMembershipFactsOfAClusterNode(t *testing.T) {
	qs := ringClusterService(t, ringClusterPorts(t), nil, nil)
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

	zero := newCapacityService(t, nil, nil)
	if err := zero.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = zero.Stop() })
	zeroHealth, err := zero.core.HealthCheck()
	if err != nil {
		t.Fatal(err)
	}
	if zeroHealth.MembershipFacts != "" {
		t.Fatalf("a zero-config node reports membership_facts %q", zeroHealth.MembershipFacts)
	}
	raw, err = bson.Marshal(zeroHealth)
	if err != nil {
		t.Fatal(err)
	}
	onWire = bson.M{}
	if err := bson.Unmarshal(raw, &onWire); err != nil {
		t.Fatal(err)
	}
	if _, sent := onWire["membership_facts"]; sent {
		t.Fatal("a zero-config node sends an empty membership_facts instead of leaving it out")
	}
}
