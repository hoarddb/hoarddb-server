package main

import (
	"errors"
	"io/fs"
	"os"
	"testing"
)

// committedRoutingVectorsPath is the routing file beside v1.json. The three drivers read it to test their
// placement and their frame plan against the server's own table, so it lives in the clients/ tree with the
// other generated corpora.
const committedRoutingVectorsPath = "../../../clients/testdata/driver-vectors/ring-routing.json"

// TestRoutingVectorsMatchTheCommittedFile: the committed file is exactly what the server's placement code and
// the build document's plan rules produce at this commit.
func TestRoutingVectorsMatchTheCommittedFile(t *testing.T) {
	if _, err := os.Stat(committedRoutingVectorsPath); err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			if _, markerErr := os.Stat(privateTreeMarker); errors.Is(markerErr, fs.ErrNotExist) {
				t.Skipf("published server tree: clients/ is not part of it, so there is no committed %s to check", committedRoutingVectorsPath)
			}
		}
		t.Fatalf("reading the committed routing vectors %s: %v; generate them with 'make routing-vectors' (hoardDB/Makefile)", committedRoutingVectorsPath, err)
	}
	if err := checkRoutingVectors(committedRoutingVectorsPath); err != nil {
		t.Fatal(err)
	}
}

// TestRoutingVectorsPlacementsAgreeWithTheTable: every placement's owner is the first of its copies the cluster
// does not mark down, so a driver that trusts the owner column cannot disagree with the table about who holds
// the document.
func TestRoutingVectorsPlacementsAgreeWithTheTable(t *testing.T) {
	vectors, err := currentRoutingVectors()
	if err != nil {
		t.Fatal(err)
	}
	down := map[string]bool{}
	for _, member := range vectors.Members {
		down[member.ID] = member.State == "down"
	}
	for _, placement := range vectors.Placements {
		want := ""
		for _, member := range placement.Copies {
			if !down[member] {
				want = member
				break
			}
		}
		if placement.Owner != want {
			t.Errorf("%s %q %q: owner is %q, want %q, the first of copies %v that is not down",
				placement.Database, placement.Bucket, placement.ID, placement.Owner, want, placement.Copies)
		}
	}
}
