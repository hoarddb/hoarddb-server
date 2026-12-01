package cli

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/server"
)

// writeDumpDirWithStores lays out a dump directory whose buckets declare
// store fields, the way writeDumpDir lays out one that does not.
func writeDumpDirWithStores(t *testing.T, bucketStores map[string][]server.DumpStore) string {
	t.Helper()
	dir := t.TempDir()
	manifestRaw, err := json.Marshal(topLevelManifest{FormatVersion: dumpManifestFormatVersionCLI, Databases: []string{"app"}, Buckets: len(bucketStores)})
	if err != nil {
		t.Fatalf("marshalling manifest: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "manifest.json"), manifestRaw, 0o644); err != nil {
		t.Fatalf("writing manifest.json: %v", err)
	}
	dbDir := filepath.Join(dir, "app")
	if err := os.MkdirAll(dbDir, 0o755); err != nil {
		t.Fatalf("creating %s: %v", dbDir, err)
	}
	for bucket, stores := range bucketStores {
		metaRaw, err := json.Marshal(bucketMetadataFile{
			FormatVersion: dumpManifestFormatVersionCLI, Database: "app", Bucket: bucket, StoreType: "hash", Stores: stores,
		})
		if err != nil {
			t.Fatalf("marshalling metadata for %s: %v", bucket, err)
		}
		if err := os.WriteFile(filepath.Join(dbDir, bucket+".metadata.json"), metaRaw, 0o644); err != nil {
			t.Fatalf("writing metadata for %s: %v", bucket, err)
		}
	}
	return dir
}

// TestBlobBucketsMissingPayloadsNamesBlobFields checks the warning half:
// a hash bucket that declares a blobStore field loses that field's elements
// on restore, so the scan the dump and restore warnings are built from must
// flag it, name the field, and leave buckets whose fields restore alone.
func TestBlobBucketsMissingPayloadsNamesBlobFields(t *testing.T) {
	dir := writeDumpDirWithStores(t, map[string][]server.DumpStore{
		"Post":    {{Name: "Photos", Engine: "blob"}, {Name: "Tags", Engine: "hash"}},
		"Thread":  {{Name: "Comments", Engine: "fifo"}, {Name: "Flags", Engine: "hash", Parent: "Comments"}},
		"Gallery": {{Name: "Albums", Engine: "btree"}, {Name: "Scans", Engine: "blob", Parent: "Albums"}, {Name: "Covers", Engine: "blob"}},
	})
	got, err := blobBucketsMissingPayloads(dir)
	if err != nil {
		t.Fatalf("blobBucketsMissingPayloads(%q): %v", dir, err)
	}
	joined := strings.Join(got, "\n")
	for _, want := range []string{"app/Post", "Photos", "app/Gallery", "Covers", "Scans"} {
		if !strings.Contains(joined, want) {
			t.Errorf("the scan does not mention %q.\ngot: %v", want, got)
		}
	}
	for _, unwanted := range []string{"Thread", "Tags", "Comments"} {
		if strings.Contains(joined, unwanted) {
			t.Errorf("the scan flagged %q, whose fields restore.\ngot: %v", unwanted, got)
		}
	}
}

// TestRestoreThatSkippedDataExitsPartial pins the owner's ruling:
// a restore that left documents or store-field elements behind is partial,
// not clean, for blob buckets and blob fields alike.
func TestRestoreThatSkippedDataExitsPartial(t *testing.T) {
	for _, tc := range []struct {
		name    string
		summary *restoreSummary
		want    int
	}{
		{name: "nothing skipped", summary: &restoreSummary{buckets: 1}, want: ExitOK},
		{name: "blob bucket documents skipped", summary: &restoreSummary{buckets: 1, documentsSkipped: 3}, want: ExitPartial},
		{name: "blob field elements skipped", summary: &restoreSummary{buckets: 1, elementsSkipped: 2}, want: ExitPartial},
		{name: "interrupted still wins", summary: &restoreSummary{buckets: 1, elementsSkipped: 2, interrupted: true}, want: ExitInterrupted},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.summary.exitCode(); got != tc.want {
				t.Fatalf("exitCode() = %d, want %d", got, tc.want)
			}
		})
	}
}
