package main

import (
	"slices"
	"testing"
)

// TestRingCorpusCarriesTheDumpSession: a driver that dumps through one snapshot per node sends three
// admin commands and one read option, and must tell the end of a snapshot from an outage it can wait
// out. A driver is built from the corpus, so each request, each reply and each refusal needs a row.
func TestRingCorpusCarriesTheDumpSession(t *testing.T) {
	kinds := map[string]string{}
	for _, row := range ringGroupVectors(t) {
		kinds[row.Name] = row.Kind
		if row.Request != nil && row.Request.OpcodeName == "RING_LIST" && !slices.Contains(row.Request.AllowedFields, "snapshot") {
			t.Errorf("vector %q: allowed_fields %v lacks snapshot, a member RING_LIST takes; add it to ringFieldTable[\"list\"]", row.Name, row.Request.AllowedFields)
		}
	}
	for name, kind := range map[string]string{
		"ring admin: open a dump snapshot of every database":               "exchange",
		"ring admin: open a dump snapshot of two databases":                "exchange",
		"ring admin: keep a dump snapshot alive":                           "exchange",
		"ring admin: close a dump snapshot":                                "exchange",
		"ring admin: keepalive of a dump snapshot that ended":              "exchange",
		"ring list: a page through a dump snapshot":                        "exchange",
		"ring list: a dump snapshot that ended":                            "exchange",
		"ring list: a bucket the dump snapshot lacks":                      "exchange",
		"ring keyed: a get through a dump snapshot (0x81 trailer)":         "exchange",
		"ring keyed: a get_fields through a dump snapshot (0x89 trailer)":  "exchange",
		"ring keyed: a store list through a dump snapshot (0x83 trailer)":  "exchange",
		"ring keyed: a store count through a dump snapshot (0x84 trailer)": "exchange",
		"ring keyed: a dump snapshot that ended":                           "exchange",
		"ring admin refused: dump_open with no database":                   "refuse",
		"ring admin refused: dump_open names a database twice":             "refuse",
		"ring admin refused: dump_keepalive with a short snapshot":         "refuse",
		"ring list refused: a short snapshot":                              "refuse",
		"ring list refused: an all-zero snapshot":                          "refuse",
		"ring list refused: snapshot with local":                           "refuse",
		"ring keyed refused: a peek through a dump snapshot":               "refuse",
	} {
		if got := kinds[name]; got != kind {
			t.Errorf("vector %q has kind %q, want %q: add the row to dumpVectors", name, got, kind)
		}
	}
}
