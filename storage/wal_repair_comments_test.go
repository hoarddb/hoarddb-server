package storage

import (
	"os"
	"strings"
	"testing"
)

// TestWalRepairStyleTestCommentsNameNoProcessDocument keeps the shipped
// comments of the style test free of references to documents readers never see.
func TestWalRepairStyleTestCommentsNameNoProcessDocument(t *testing.T) {
	source, err := os.ReadFile("wal_repair_style_test.go")
	if err != nil {
		t.Fatalf("read style test: %v", err)
	}
	for _, banned := range []string{"AGENTS" + ".md", "slop rule 3"} {
		if strings.Contains(string(source), banned) {
			t.Errorf("wal_repair_style_test.go comments mention %q; say the reason in plain words", banned)
		}
	}
}
