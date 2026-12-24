package main

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// handbookPageTests are the tests that read a page of clients/handbook before anything else.
var handbookPageTests = []string{
	"TestHandbookNamesTheWaitingMembersOfDescribeNode",
	"TestHandbookDoesNotPromiseALossAtOnce",
	"TestHandbookPagesAgreeOnTheWriteOutcome",
	"TestHandbookNamesTheDriverVersionsGoModPins",
}

// TestHandbookTestsSkipOnlyInThePublishedTree runs the handbook tests again in a layout with no
// page to read. The published server tree has no clients/handbook, so they skip there. The private
// tree must have it, and a handbook that lacks a page is broken in either, so there they fail.
func TestHandbookTestsSkipOnlyInThePublishedTree(t *testing.T) {
	for _, tc := range []struct {
		name          string
		private       bool
		emptyHandbook bool
		verdict       string
	}{
		{name: "published tree", verdict: "SKIP"},
		{name: "private tree without the handbook", private: true, verdict: "FAIL"},
		{name: "handbook without its pages", emptyHandbook: true, verdict: "FAIL"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			repository := t.TempDir()
			packageDir := filepath.Join(repository, "module", "cmd", "gen-testvectors")
			if err := os.MkdirAll(packageDir, 0o755); err != nil {
				t.Fatal(err)
			}
			goMod, err := os.ReadFile("../../go.mod")
			if err != nil {
				t.Fatalf("reading go.mod: %v", err)
			}
			if err := os.WriteFile(filepath.Join(repository, "module", "go.mod"), goMod, 0o600); err != nil {
				t.Fatal(err)
			}
			if tc.private {
				marker := filepath.Join(packageDir, privateTreeMarker)
				if err := os.MkdirAll(filepath.Dir(marker), 0o755); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(marker, nil, 0o600); err != nil {
					t.Fatal(err)
				}
			}
			if tc.emptyHandbook {
				if err := os.MkdirAll(filepath.Join(repository, "clients", "handbook"), 0o755); err != nil {
					t.Fatal(err)
				}
			}

			executable, err := os.Executable()
			if err != nil {
				t.Fatal(err)
			}
			rerun := exec.CommandContext(t.Context(), executable, "-test.v", "-test.run=^("+strings.Join(handbookPageTests, "|")+")$")
			rerun.Dir = packageDir
			// The exit status only repeats the verdict lines, which are what is checked.
			output, runErr := rerun.CombinedOutput()
			for _, name := range handbookPageTests {
				if !strings.Contains(string(output), "--- "+tc.verdict+": "+name+" ") {
					t.Errorf("%s: want %s in this layout", name, tc.verdict)
				}
			}
			if t.Failed() {
				t.Logf("the run ended with %v; output:\n%s", runErr, output)
			}
		})
	}
}
