package server

import (
	"strings"
	"testing"
)

// uniqueCreate creates app/name as a hash bucket declaring a unique Email,
// with the body text a shell sent (SchemaJSON) and the placement asked for
// ("" leaves the option out, which is defaultHashPlacement).
func uniqueCreate(t *testing.T, s *Server, name, body, placement string) *CreateBucketResponse {
	t.Helper()
	options := map[string]interface{}{"indices": []interface{}{
		map[string]interface{}{"fields": []interface{}{"Email"}, "unique": true},
	}}
	if placement != "" {
		options["placement"] = placement
	}
	resp, err := s.CreateBucket(CreateBucketRequest{Database: "app", Name: name, Type: BucketTypeHash, SchemaJSON: body, Options: options})
	if err != nil {
		t.Fatalf("CreateBucket(%s): %v", name, err)
	}
	return resp
}

// TestUniqueRefusedOnSpreadNamesTheWholeCreate is T-24 (build step 12b): a
// unique field other than _id_ cannot be checked across the parts of a spread
// bucket, so the create is refused with the create line that works, built from
// the declaration the caller wrote; placement whole accepts it. Spec 8.3 also
// names a "later index declaration"; this tree has none (an index is declared
// at create only), so the create is the one door.
func TestUniqueRefusedOnSpreadNamesTheWholeCreate(t *testing.T) {
	s := newTestServer(t)
	if resp, err := s.CreateDatabase("app"); err != nil || !resp.Success {
		t.Fatalf("CreateDatabase = %+v, %v", resp, err)
	}
	const body = "{ Name string, Email string unique }"

	// MVP step 1b: a create naming no placement is whole, so a unique field
	// is accepted there; only an explicit placement: spread is refused. The
	// "spread by default" wording comes back when step 7 flips the default.
	if resp := uniqueCreate(t, s, "Defaulted", body, ""); !resp.Success || resp.Placement != "whole" {
		t.Fatalf("a unique Email with no placement answered %+v, want success and placement whole", resp)
	}

	for _, asked := range []string{"spread"} {
		resp := uniqueCreate(t, s, "User", body, asked)
		if resp.Success {
			t.Fatalf("a unique Email on a spread bucket (placement %q) was accepted: %+v", asked, resp)
		}
		for _, want := range []string{
			`Cannot declare Email unique on bucket "User" (database "app")`,
			map[string]string{"spread": "declared spread (placement: spread)"}[asked],
			"create bucket User in app { placement: whole, Name string, Email string unique }",
		} {
			if !strings.Contains(resp.Message, want) {
				t.Errorf("placement %q: the refusal lacks %q:\n%s", asked, want, resp.Message)
			}
		}
	}
	if stats, err := s.BucketStats(BucketStatsRequest{Database: "app", Bucket: "User"}); err == nil && stats.Found {
		t.Fatalf("a refused create left the bucket behind: %+v", stats)
	}

	// A body that already says placement: spread is turned, not doubled.
	resp := uniqueCreate(t, s, "User", "{ placement: spread, Email string unique }", "spread")
	if resp.Success || !strings.Contains(resp.Message, "create bucket User in app { placement: whole, Email string unique }") {
		t.Errorf("a body naming spread answered %+v, want the same body with placement: whole", resp)
	}

	// With no body to quote, the create line declares the index in the option form.
	resp = uniqueCreate(t, s, "User", "", "spread")
	if resp.Success || !strings.Contains(resp.Message, `create bucket User in app { placement: whole, indices: [{ field: "Email", unique: true }] }`) {
		t.Errorf("a create with no body answered %+v, want a create line with the indices option", resp)
	}

	if resp := uniqueCreate(t, s, "User", body, "whole"); !resp.Success || resp.Placement != "whole" {
		t.Fatalf("a unique Email on a whole bucket answered %+v, want success", resp)
	}

	// Not a unique field on a part: a plain index and a unique _id_ stay allowed on spread.
	plain, err := s.CreateBucket(CreateBucketRequest{Database: "app", Name: "Plain", Type: BucketTypeHash,
		Options: map[string]interface{}{"placement": "spread", "indices": []interface{}{"Email"}}})
	if err != nil || !plain.Success || plain.Placement != "spread" {
		t.Fatalf("a plain index on a spread bucket answered %+v, %v, want success", plain, err)
	}
}

// TestUniqueOnIDAloneIsAllowedOnSpread: _id_ is unique by construction, so
// declaring it unique is not a cross-part check and stays accepted.
func TestUniqueOnIDAloneIsAllowedOnSpread(t *testing.T) {
	s := newTestServer(t)
	if resp, err := s.CreateDatabase("app"); err != nil || !resp.Success {
		t.Fatalf("CreateDatabase = %+v, %v", resp, err)
	}
	resp, err := s.CreateBucket(CreateBucketRequest{Database: "app", Name: "Ids", Type: BucketTypeHash,
		Options: map[string]interface{}{"placement": "spread",
			"indices": []interface{}{map[string]interface{}{"field": "_id_", "unique": true}}}})
	if err != nil || !resp.Success || resp.Placement != "spread" {
		t.Fatalf("unique _id_ on a spread bucket answered %+v, %v, want success", resp, err)
	}
}
