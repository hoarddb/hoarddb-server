package dumpcheck

import (
	"bytes"
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"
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
