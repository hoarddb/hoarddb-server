package main

import (
	"strings"
	"testing"
)

// TestBug1293EdgewritePinList: the guard accepts a pin list, so every pin of it must be expected.
func TestBug1293EdgewritePinList(t *testing.T) {
	pins := "SHA256:" + strings.Repeat("1", 64) + ",SHA256:" + strings.Repeat("2", 64)
	policy, err := trustFor("db.example:7433", pins)
	if err != nil {
		t.Fatalf("a pin list: %v", err)
	}
	if len(policy.Expected) != 2 {
		t.Fatalf("expected two pins, got %d: %q", len(policy.Expected), policy.Expected)
	}
}
