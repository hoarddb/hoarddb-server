package dumpcheck

import (
	"bytes"
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/ringclient"
)

// TestWithoutMembersKeepsTheRestByteForByte: the oracle drops the store-field members a list
// body carries and keeps every other member's bytes, so a restored document whose queue was
// empty (and has no member for it) reads as its source.
func TestWithoutMembersKeepsTheRestByteForByte(t *testing.T) {
	body, err := bson.Marshal(bson.D{{Key: "Name", Value: "Ada"}, {Key: "Q", Value: "fifoStore (0 elements)"}, {Key: "Age", Value: int32(36)}})
	if err != nil {
		t.Fatal(err)
	}
	want, err := bson.Marshal(bson.D{{Key: "Name", Value: "Ada"}, {Key: "Age", Value: int32(36)}})
	if err != nil {
		t.Fatal(err)
	}
	got, err := withoutMembers(body, map[string]string{"Q": "fifoStore"})
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Errorf("withoutMembers gave %x, want %x", got, want)
	}
}

// TestExpectationsAreSorted: the EXPECT lines the gate checks the oracle against.
func TestExpectationsAreSorted(t *testing.T) {
	got := Expectations(map[string]int{"d2.Big": 3, "d1.Empty": 0, "d1.Big": 2000})
	want := "EXPECT d1.Big 2000\nEXPECT d1.Empty 0\nEXPECT d2.Big 3\n"
	if got != want {
		t.Errorf("Expectations gave %q, want %q", got, want)
	}
}

// TestTheSeederRetriesTheRefusalsThatAppliedNothing: a refusal decided before the write took effect is
// sent again, and any other refusal is the caller's. STOPPING joins NO_QUORUM and LEASE_LAPSED: a node
// that drains before it stops wrote nothing. [BREAK: drop CodeStopping from retryableRefusal]
func TestTheSeederRetriesTheRefusalsThatAppliedNothing(t *testing.T) {
	for _, tc := range []struct {
		code cluster.Code
		want bool
	}{
		{cluster.CodeNoQuorum, true},
		{cluster.CodeLeaseLapsed, true},
		{cluster.CodeStopping, true},
		{cluster.CodeConflict, false},
		{cluster.CodePermissionDenied, false},
	} {
		if got := retryableRefusal(&ringclient.Error{Code: tc.code}); got != tc.want {
			t.Errorf("retryableRefusal(%v) = %v, want %v", tc.code, got, tc.want)
		}
	}
}
