package config

import (
	"os"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/internal/repofile"
)

// TestDumpSnapshotSettingsPageHasNoMeasurementPlaceholders: the user configuration page must not
// ship unfilled placeholders where a measured number would go.
func TestDumpSnapshotSettingsPageHasNoMeasurementPlaceholders(t *testing.T) {
	path, err := repofile.Find("docs/user/configuration.md")
	if err != nil {
		t.Fatalf("locating docs/user/configuration.md: %v", err)
	}
	body, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading %s: %v", path, err)
	}
	for _, placeholder := range []string{"<M1>", "<M2>", "<M5>"} {
		if strings.Contains(string(body), placeholder) {
			t.Errorf("docs/user/configuration.md still contains the unfilled placeholder %s", placeholder)
		}
	}
}
