package main

import (
	"errors"
	"io/fs"
	"os"
	"testing"
)

// committedScramVectorsPath is the scram-argon2id corpus beside v1.json.
const committedScramVectorsPath = "../../../clients/testdata/driver-vectors/" + scramVectorsFileName

// TestScramVectorFileCurrent: the committed corpus is byte for byte what -scram-out writes at this commit
// (spec §11, the -scram-check of §7).
func TestScramVectorFileCurrent(t *testing.T) {
	if _, err := os.Stat(committedScramVectorsPath); err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			if _, markerErr := os.Stat(privateTreeMarker); errors.Is(markerErr, fs.ErrNotExist) {
				t.Skipf("published server tree: clients/ is not part of it, so there is no committed %s to check", committedScramVectorsPath)
			}
		}
		t.Fatalf("reading the committed scram corpus %s: %v; generate it with 'make scram-vectors' (hoardDB/Makefile)", committedScramVectorsPath, err)
	}
	if err := checkScramVectors(committedScramVectorsPath); err != nil {
		t.Fatal(err)
	}
}
