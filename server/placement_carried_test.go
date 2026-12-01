package server

import (
	"strings"
	"testing"
)

// TestCreateOnAnExistingBucketNamesTheRecordedPlacement is the step 12a gap
// closed in 12b: a create that asks for a placement the existing bucket does
// not have answers success (a replay takes this path) but says it asked for
// that placement and it was not changed, as the replication-factor path does,
// and names the recreate that does change it.
func TestCreateOnAnExistingBucketNamesTheRecordedPlacement(t *testing.T) {
	s := newTestServer(t)
	if resp, err := s.CreateDatabase("app"); err != nil || !resp.Success {
		t.Fatalf("CreateDatabase = %+v, %v", resp, err)
	}
	if resp := createPlacementBucket(t, s, "S", BucketTypeHash, "spread"); !resp.Success {
		t.Fatalf("first create: %+v", resp)
	}

	resp := createPlacementBucket(t, s, "S", BucketTypeHash, "whole")
	if !resp.Success || resp.Placement != "spread" {
		t.Fatalf("a create asking whole of a spread bucket answered %+v, want success reporting the recorded spread", resp)
	}
	for _, want := range []string{"already exists", "Placement is spread", "asked for whole", "not changed",
		"dump --out ./dump-S app S", "drop bucket S in app", "create bucket S in app { placement: whole }", "restore --dir ./dump-S"} {
		if !strings.Contains(resp.Message, want) {
			t.Errorf("the answer lacks %q:\n%s", want, resp.Message)
		}
	}

	for _, same := range []string{"spread"} {
		quiet := createPlacementBucket(t, s, "S", BucketTypeHash, same)
		if !quiet.Success || strings.Contains(quiet.Message, "asked for") {
			t.Errorf("a create asking %q of a spread bucket answered %+v, want the plain already-exists answer", same, quiet)
		}
	}
}
