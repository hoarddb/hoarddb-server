package cli

import (
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// processRef is one internal process reference: an identifier or a phrase of the project's own
// working method that a reader outside the project cannot resolve. A comment in a file the export
// ships says the reason in plain words instead; this list holds the words the repository's
// comment lint refuses.
type processRef struct {
	name string
	re   *regexp.Regexp
}

// processRefs is the list the test walks. Each pattern is assembled from pieces so that this file
// is not itself a hit of the gate it enforces.
func processRefs() []processRef {
	return []processRef{
		{"a gap id", regexp.MustCompile(`\bGAP-` + `[0-9]+`)},
		{"a decision id", regexp.MustCompile(`\(D` + `[0-9]+\)`)},
		{"a migration switchover", regexp.MustCompile(`(?i)\bcut` + `-over\b`)},
		{"a dated ruling", regexp.MustCompile(`(?i)\b` + `owner` + ` rul(?:ing|ed|es)\b`)},
		{"a review's finding", regexp.MustCompile(`(?i)\bthe ` + `review of\b`)},
		{"a numbered rule", regexp.MustCompile(`(?i)\brule [0-9]+\)`)},
		{"a work lane", regexp.MustCompile(`(?i)\blane[- ]?[0-3]\b`)},
		{"a written plan", regexp.MustCompile(`(?i)\bbuild ` + `plan\b`)},
		{"a work assignment", regexp.MustCompile(`(?i)\bdispatch(?:ed)? (?:file|prompt|note|to a builder)\b|\bbuilder ` + `dispatch\b`)},
		{"a coordinating role", regexp.MustCompile(`(?i)\b(?:decided|written|merged|verified|dispatched|ruled) by the ` + `coordinator\b|\bthe coordinator (?:merges|merged|verifies|dispatches|reconciles|rules)\b`)},
	}
}

// TestCLIGoFilesCarryNoProcessRefs is the failing-test gate for the comment clean-up: every
// comment under this tree is read by someone outside the project once the server is published,
// and a process reference names something they cannot look up. A site is fixed by writing the
// reason the reference stands for, never by deleting the sentence.
//
// Only comment lines are read: a string is API a caller may already quote, so a test case name or
// a message that happens to hold an unhelpful word is left to the export gate's baseline instead.
func TestCLIGoFilesCarryNoProcessRefs(t *testing.T) {
	refs := processRefs()
	sites := make([]string, 0, 32)
	err := filepath.WalkDir(".", func(path string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if entry.IsDir() || !strings.HasSuffix(path, ".go") {
			return nil
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			return fmt.Errorf("reading %s: %w", path, err)
		}
		for number, line := range strings.Split(string(raw), "\n") {
			trimmed := strings.TrimSpace(line)
			if !strings.HasPrefix(trimmed, "//") {
				continue
			}
			for _, ref := range refs {
				if ref.re.MatchString(line) {
					sites = append(sites, fmt.Sprintf("%s:%d holds %s", path, number+1, ref.name))
				}
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("walking the cli tree: %v", err)
	}
	const shown = 25
	for index, site := range sites {
		if index == shown {
			t.Errorf("and %d more sites; run the repository's comment lint without its baseline for the full list", len(sites)-shown)
			break
		}
		t.Errorf("%s: say the reason in plain words", site)
	}
}
