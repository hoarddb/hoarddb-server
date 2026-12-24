package wire

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/internal/repofile"
)

// TestEntryRingAdminWireDocumentsTheDumpCommands: the admin wire document the decode refusals
// send a reader to names the three dump commands and their request and reply members.
func TestEntryRingAdminWireDocumentsTheDumpCommands(t *testing.T) {
	body := repofile.ReadPrivate(t, filepath.Join("docs", "specs", "entry-ring-admin-wire.md"))
	for _, want := range []string{"`dump_open`", "`dump_keepalive`", "`dump_close`", "`snapshot_epoch`", "`databases`"} {
		if !strings.Contains(string(body), want) {
			t.Errorf("the admin wire document does not name %s", want)
		}
	}
}

// TestChangelogRecordsTheDumpSnapshotCommands: the user-visible dump snapshot commands and their
// cost line are recorded in CHANGELOG.md.
func TestChangelogRecordsTheDumpSnapshotCommands(t *testing.T) {
	path, err := repofile.Find("CHANGELOG.md")
	if err != nil {
		t.Fatalf("locating CHANGELOG.md: %v", err)
	}
	body, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading %s: %v", path, err)
	}
	for _, want := range []string{"`dump_open`", "`dump_keepalive`", "`dump_close`", "No per-bucket cost added"} {
		if !strings.Contains(string(body), want) {
			t.Errorf("CHANGELOG.md does not name %s for the dump snapshot commands", want)
		}
	}
}
