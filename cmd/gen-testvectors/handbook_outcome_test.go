package main

import (
	"os"
	"regexp"
	"strings"
	"testing"
)

// handbookProse is one handbook page with every run of white space as one space.
func handbookProse(t *testing.T, page string) string {
	t.Helper()
	path := strings.Replace(handbookOperationsPath, "operations.md", page, 1)
	return strings.Join(strings.Fields(readHandbookPage(t, path)), " ")
}

// TestHandbookPagesAgreeOnTheWriteOutcome: operations.md, errors.md and api-go.md describe one
// write_outcome. A page that calls every forwarded refusal unknown, or an applied write safe
// without the network-cut case, sends a driver author the wrong way.
func TestHandbookPagesAgreeOnTheWriteOutcome(t *testing.T) {
	for _, tc := range []struct {
		page          string
		want, notWant []string
	}{
		{
			page: "operations.md",
			want: []string{
				"stored on this node, which can no longer tell whether enough copies have it",
				"| `dump_open`, `dump_keepalive`, `dump_close` |",
				"| `alter_cluster` |",
			},
			notWant: []string{
				"`UNAVAILABLE` from a forwarded write means the outcome is unknown",
				"the server cannot tell whether the write landed",
				"Write concern `all` does not save the write",
			},
		},
		{
			page: "errors.md",
			want: []string{
				"| a success with `applied` | stored, and the write concern was met | go on; a network cut can still lose it in one case",
				"`UNAVAILABLE` of a forwarded write whose owner could not be reached or did not answer",
			},
			notWant: []string{
				"| a success with `applied` | stored | go on |",
				"| `UNAVAILABLE` from a forwarded write | **unknown**",
				"A member that is absent means `unknown`:",
			},
		},
		{
			page:    "api-go.md",
			want:    []string{"`ring.WriteOutcomeOf(err)`"},
			notWant: []string{"the Go `*Error` keeps the code, message and detail."},
		},
	} {
		prose := handbookProse(t, tc.page)
		for _, want := range tc.want {
			if !strings.Contains(prose, want) {
				t.Errorf("clients/handbook/%s does not say %q", tc.page, want)
			}
		}
		for _, former := range tc.notWant {
			if strings.Contains(prose, former) {
				t.Errorf("clients/handbook/%s still says %q", tc.page, former)
			}
		}
	}
}

// TestHandbookNamesTheDriverVersionsGoModPins: the handbook names the published driver and wire
// codec by version, and go.mod is where this repository pins them.
func TestHandbookNamesTheDriverVersionsGoModPins(t *testing.T) {
	goMod, err := os.ReadFile("../../go.mod")
	if err != nil {
		t.Fatalf("reading go.mod: %v", err)
	}
	for page, form := range map[string][2]string{
		"README.md": {"package `ring`, at %", "hoarddb-wire`, at %"},
		"api-go.md": {"(package `ring`, %)", "hoarddb-wire` (%)"},
	} {
		prose := handbookProse(t, page)
		for index, module := range []string{"hoarddb-go", "hoarddb-wire"} {
			pinned := regexp.MustCompile(`(?m)^\s*github\.com/hoarddb/` + module + ` (v\S+)`).FindSubmatch(goMod)
			if pinned == nil {
				t.Fatalf("go.mod pins no github.com/hoarddb/%s", module)
			}
			if want := strings.Replace(form[index], "%", string(pinned[1]), 1); !strings.Contains(prose, want) {
				t.Errorf("clients/handbook/%s does not say %q, the version go.mod pins", page, want)
			}
		}
	}
}
