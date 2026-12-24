package main

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestGeneratedErrorsExplainWriteOutcome(t *testing.T) {
	files, err := generate()
	if err != nil {
		t.Fatalf("generate: %v", err)
	}
	var doc struct {
		WriteOutcome map[string]string `json:"write_outcome"`
	}
	if err := json.Unmarshal(files["errors.json"], &doc); err != nil {
		t.Fatalf("errors.json is not JSON: %v", err)
	}
	if len(doc.WriteOutcome) == 0 {
		t.Fatal("errors.json has no write_outcome note")
	}
	for _, want := range []string{"not_applied", "applied", "unknown"} {
		if strings.TrimSpace(doc.WriteOutcome[want]) == "" {
			t.Errorf("errors.json write_outcome has no %s note: %v", want, doc.WriteOutcome)
		}
	}
	if !strings.Contains(strings.ToLower(doc.WriteOutcome["not_applied"]), "safe") {
		t.Errorf("write_outcome.not_applied %q does not say when a resend is safe", doc.WriteOutcome["not_applied"])
	}
	if !strings.Contains(doc.WriteOutcome["applied"], "same request ID") {
		t.Errorf("write_outcome.applied %q does not say to resend only under the same request ID", doc.WriteOutcome["applied"])
	}
}
