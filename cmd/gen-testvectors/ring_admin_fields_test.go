package main

import (
	"slices"
	"testing"
)

// TestEveryRingAdminRequestNamesKeyID: join and replace_node take key_id (the key id the joining node
// printed), so the members a RING_ADMIN request row may carry include it. A table that lags the decoder
// makes a driver's field check refuse a request the server takes.
func TestEveryRingAdminRequestNamesKeyID(t *testing.T) {
	checked := 0
	for _, row := range ringGroupVectors(t) {
		if row.Request == nil || row.Request.OpcodeName != "RING_ADMIN" {
			continue
		}
		checked++
		if !slices.Contains(row.Request.AllowedFields, "key_id") {
			t.Errorf("vector %q: allowed_fields %v lacks key_id, a member join and replace_node take; add it to ringFieldTable[\"admin\"] and run 'make vectors'", row.Name, row.Request.AllowedFields)
		}
	}
	if checked == 0 {
		t.Fatal("no RING_ADMIN request row found, so this rule checked nothing")
	}
}
