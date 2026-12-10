package main

import (
	"encoding/hex"
	"slices"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster/wire"
)

func ringRowNamed(t *testing.T, name string) vector {
	t.Helper()
	for _, row := range ringGroupVectors(t) {
		if row.Name == name {
			return row
		}
	}
	t.Fatalf("no ring vector is named %q; add it to ring_cases.go and run 'make vectors'", name)
	return vector{}
}

// TestTheDropBucketVectorsCarryTheConfirm: both drop_bucket rows send the confirmation the
// server's decoder now requires, and their allowed_fields name it and expect_bucket_id, the
// member a driver may also send. A table that lags the codec makes a driver's own field check
// refuse a request the server takes.
func TestTheDropBucketVectorsCarryTheConfirm(t *testing.T) {
	for _, name := range []string{"ring admin: drop a bucket", "ring admin: drop a bucket that is not there"} {
		row := ringRowNamed(t, name)
		raw, err := hex.DecodeString(row.Request.PayloadHex)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		req, err := wire.DecodeRingAdmin(raw)
		if err != nil || req.Cmd != wire.AdminDropBucket || req.Confirm != req.Bucket || req.Confirm == "" {
			t.Errorf("%s: the request decodes to %+v, %v; want a drop_bucket whose confirm is its bucket", name, req, err)
		}
		if !strings.Contains(string(row.Request.PayloadJSON), `"confirm"`) {
			t.Errorf("%s: payload_json %s lacks confirm", name, row.Request.PayloadJSON)
		}
		for _, field := range []string{"confirm", "expect_bucket_id"} {
			if !slices.Contains(row.Request.AllowedFields, field) {
				t.Errorf("%s: allowed_fields %v lacks %s; add it to ringFieldTable[\"admin\"] and run 'make vectors'", name, row.Request.AllowedFields, field)
			}
		}
	}
}

// TestTheDropBucketConfirmRefusalsAreVectors: a drop with no confirm and a drop whose confirm
// is another name are each a request the server's decoder refuses, answered INVALID_ARGUMENT
// with the fragment a driver asserts on, so a driver's own pre-check and its handling of the
// server's refusal are held to the same words.
func TestTheDropBucketConfirmRefusalsAreVectors(t *testing.T) {
	for name, fragments := range map[string][]string{
		"ring admin refused: a drop bucket without its confirm":           {"confirm is missing", "Nothing was dropped"},
		"ring admin refused: a drop bucket whose confirm is another name": {"and the bucket is", "Nothing was dropped"},
	} {
		row := ringRowNamed(t, name)
		if row.Error == nil || row.Error.Name != "INVALID_ARGUMENT" {
			t.Errorf("%s: error = %+v, want INVALID_ARGUMENT", name, row.Error)
			continue
		}
		for _, fragment := range fragments {
			if !slices.Contains(row.Error.MessageContains, fragment) {
				t.Errorf("%s: message_contains %v lacks %q", name, row.Error.MessageContains, fragment)
			}
		}
		raw, err := hex.DecodeString(row.Request.PayloadHex)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if _, err := wire.DecodeRingAdmin(raw); err == nil {
			t.Errorf("%s: the server's decoder accepts the request", name)
		}
	}
}

// TestDropDatabaseStaysAnUnknownCommand: this release adds no drop_database command, so the
// vector row that uses it as its example of an unknown command stays valid. The day the
// command exists this fails, and the row must move to a word that is still unknown.
func TestDropDatabaseStaysAnUnknownCommand(t *testing.T) {
	if slices.Contains(wire.AdminCommands(), "drop_database") {
		t.Fatal("drop_database is a command now: switch the row \"ring admin refused: an unknown command\" to a word that stays unknown, then run 'make vectors'")
	}
}
