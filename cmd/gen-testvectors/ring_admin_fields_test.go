package main

import (
	"slices"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster/wire"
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

// TestRingAdminAllowedFieldsMatchTheDecoder: the admin row of ringFieldTable is the list every
// RING_ADMIN vector row publishes as allowed_fields, so it must name exactly the members the
// codec reads. A member the table lacks makes a strict driver refuse a request the server takes;
// a member it has extra invites one the server refuses (BUG-1155).
func TestRingAdminAllowedFieldsMatchTheDecoder(t *testing.T) {
	decoded := wire.RingAdminRequestMembers()
	table := ringFieldTable["admin"]
	for _, member := range decoded {
		if !slices.Contains(table, member) {
			t.Errorf("the RING_ADMIN decoder reads %q and ringFieldTable[\"admin\"] lacks it; add it and run 'make vectors'", member)
		}
	}
	for _, member := range table {
		if !slices.Contains(decoded, member) {
			t.Errorf("ringFieldTable[\"admin\"] lists %q and the RING_ADMIN decoder reads no such member; remove it and run 'make vectors'", member)
		}
	}
}
