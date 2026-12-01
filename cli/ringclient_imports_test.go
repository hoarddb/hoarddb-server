package cli

import (
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// ringclientFilesC are the files that still use the older client, which a later change
// moves to the driver: dump, restore, ingest, members and users. They keep importing
// hoardDB/ringclient until then.
var ringclientFilesC = []string{
	"cli/ring_users_cluster_test.go",
	"cli/ringadmin_stub_test.go",
	"cli/ringdump.go",
	"cli/ringdump_catalog_retry_test.go",
	"cli/ringdump_cluster_test.go",
	"cli/ringdump_docs.go",
	"cli/ringdump_docs_test.go",
	"cli/ringdump_earlier_store_test.go",
	"cli/ringdump_enumerate.go",
	"cli/ringdump_enumerate_test.go",
	"cli/ringdump_exit_test.go",
	"cli/ringdump_large_test.go",
	"cli/ringdump_leftout_test.go",
	"cli/ringdump_oldserver.go",
	"cli/ringdump_oldserver_test.go",
	"cli/ringdump_parallel.go",
	"cli/ringdump_parallel_test.go",
	"cli/ringdump_retry.go",
	"cli/ringdump_retry_test.go",
	"cli/ringdump_review_test.go",
	"cli/ringdump_roundtrip_test.go",
	"cli/ringdump_settle.go",
	"cli/ringdump_settle_measure_test.go",
	"cli/ringdump_settle_test.go",
	"cli/ringdump_source.go",
	"cli/ringdump_stores.go",
	"cli/ringdump_stores_test.go",
	"cli/ringdump_stub_test.go",
	"cli/ringdump_test.go",
	"cli/ringdump_verify_test.go",
	"cli/ringfake_users_test.go",
	"cli/ringid_test.go",
	"cli/ringingest_guard_test.go",
	"cli/ringingest_report_test.go",
	"cli/ringingest_run.go",
	"cli/ringingest_run_test.go",
	"cli/ringingest_send.go",
	"cli/ringingest_send_test.go",
	"cli/ringingest_target.go",
	"cli/ringingest_target_test.go",
	"cli/ringmembers.go",
	"cli/ringmembers_guard_test.go",
	"cli/ringrestore.go",
	"cli/ringrestore_apply.go",
	"cli/ringrestore_apply_test.go",
	"cli/ringrestore_create.go",
	"cli/ringrestore_create_test.go",
	"cli/ringrestore_deadlink_test.go",
	"cli/ringrestore_leftout_test.go",
	"cli/ringrestore_links.go",
	"cli/ringrestore_links_test.go",
	"cli/ringrestore_measure_test.go",
	"cli/ringrestore_report_test.go",
	"cli/ringrestore_send.go",
	"cli/ringrestore_target.go",
	"cli/ringrestore_target_test.go",
	"cli/ringretry_notice.go",
	"cli/ringretry_notice_test.go",
	"cli/ringusers.go",
	"cli/ringusers_live_test.go",
	"cli/ringusers_test.go",
}

// ringclientFilesNewC are the files that use the older client and that later steps add,
// with their tests. They are listed before they exist so the step that creates one needs no guard edit.
var ringclientFilesNewC = []string{
	"cli/ringdial_ringclient.go",
	"cli/ringusers_api.go",
	"cli/ringusers_api_test.go",
	"cli/ringapi_driver_test.go",
	"cli/ringhost_ringclient_test.go",
}

// TestOnlyCutoverCFilesImportRingclient fails when a file outside the older-client
// list imports hoardDB/ringclient, and when a listed file no longer does (the list is then
// stale).
func TestOnlyCutoverCFilesImportRingclient(t *testing.T) {
	roots := []string{".", "../seed", "../cmd/faultctl", "../cmd/durabilitydrill", "../cmd/joinload"}
	var importers []string
	for _, root := range roots {
		files, err := filepath.Glob(filepath.Join(root, "*.go"))
		if err != nil {
			t.Fatal(err)
		}
		for _, file := range files {
			parsed, err := parser.ParseFile(token.NewFileSet(), file, nil, parser.ImportsOnly)
			if err != nil {
				t.Fatalf("parsing %s: %v", file, err)
			}
			for _, spec := range parsed.Imports {
				if strings.Trim(spec.Path.Value, "\"") == "github.com/hoarddb/hoarddb-server/ringclient" {
					importers = append(importers, strings.TrimPrefix(filepath.ToSlash(filepath.Clean(file)), "../"))
				}
			}
		}
	}
	for i, file := range importers {
		if !strings.Contains(file, "/") {
			importers[i] = "cli/" + file
		}
	}
	expected := slices.Clone(ringclientFilesC)
	for _, file := range ringclientFilesNewC {
		if _, err := os.Stat(filepath.Join("..", file)); err == nil {
			expected = append(expected, file)
		}
	}
	slices.Sort(importers)
	slices.Sort(expected)
	for _, file := range importers {
		if !slices.Contains(expected, file) {
			t.Errorf("%s imports hoardDB/ringclient and is not on ringclientFilesC: port it to hoarddb-go/ring", file)
		}
	}
	for _, file := range expected {
		if !slices.Contains(importers, file) {
			t.Errorf("%s is listed as importing hoardDB/ringclient but does not: delete it from the list", file)
		}
	}
}
