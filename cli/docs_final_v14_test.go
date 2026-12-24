package cli

import (
	"regexp"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/internal/repofile"
)

// pageProse is one repository page with every run of white space as one space, so a sentence the
// page wraps still matches.
func pageProse(t *testing.T, page string) string {
	t.Helper()
	return strings.Join(strings.Fields(string(repofile.Read(t, page))), " ")
}

// pinnedModule is the version go.mod pins for one of the driver modules.
func pinnedModule(t *testing.T, module string) string {
	t.Helper()
	line := regexp.MustCompile(`(?m)^\s*github\.com/hoarddb/` + regexp.QuoteMeta(module) + ` (v\S+)`)
	match := line.FindSubmatch(repofile.Read(t, "go.mod"))
	if match == nil {
		t.Fatalf("go.mod pins no github.com/hoarddb/%s", module)
	}
	return string(match[1])
}

// TestTheDocsNameTheDriverVersionsGoModPins: a reader installs the driver version a page names, so
// each page that names one follows go.mod.
func TestTheDocsNameTheDriverVersionsGoModPins(t *testing.T) {
	driver, wire, bson := pinnedModule(t, "hoarddb-go"), pinnedModule(t, "hoarddb-wire"), pinnedModule(t, "hoarddb-bson")
	for page, want := range map[string]string{
		"docs/user/compatibility.md": "| 1.4 | " + driver + " | " + wire + " | " + bson + " |",
		"README.md":                  "The Go driver is published at " + driver,
	} {
		if !strings.Contains(pageProse(t, page), want) {
			t.Errorf("%s does not say %q, the version go.mod pins", page, want)
		}
	}
	if want := "The Go driver is published at " + driver; !strings.Contains(pageProse(t, "docs/user/compatibility.md"), want) {
		t.Errorf("docs/user/compatibility.md does not say %q, the version go.mod pins", want)
	}
}

// TestTheUserPagesMatchTheV14Release holds the user pages to what the v1.4 build does: which 1.3
// directories it opens, what waits for the finalize, and when an answered write can still be lost.
func TestTheUserPagesMatchTheV14Release(t *testing.T) {
	cases := []struct {
		page    string
		want    []string
		notWant []string
	}{
		{
			page: "compatibility.md",
			want: []string{
				"A 1.3 node that ran without a cluster cannot be upgraded in place",
				"backup-restore.md#move-a-node-that-ran-without-a-cluster",
			},
			notWant: []string{"A lone node is a cluster of one and follows the same steps"},
		},
		{
			page: "installation.md",
			want: []string{"backup-restore.md#move-a-node-that-ran-without-a-cluster"},
		},
		{
			page: "cluster-upgrade.md",
			want: []string{
				"## What version 8 turns on",
				"`hoarddb dump` works as before until you finalize",
				"0 pairs behind",
			},
		},
		{
			page:    "durability.md",
			want:    []string{"applied_degraded"},
			notWant: []string{"on disk on as many copies as the replication factor asks for"},
		},
		{
			page:    "configuration.md",
			want:    []string{"replication.wc_timeout_ms` (5000"},
			notWant: []string{"on as many copies as the database's replication factor asks for", "in a coming release", "Write concern applies to a database"},
		},
		{
			// A ring database asks for a majority whatever server.write_concern says, so a page that
			// offers `all` promises copies nobody waits for.
			page:    "defaults.md",
			want:    []string{"| `HOARDDB_WRITE_CONCERN` | (empty) | No effect:"},
			notWant: []string{"How many copies a write waits for: `one`"},
		},
		{
			page:    "replication.md",
			want:    []string{"## What an answered write promises", "in any segment, the newest one included"},
			notWant: []string{"in a coming release"},
		},
		{
			page: "limitations.md",
			want: []string{
				"replication.md#what-an-answered-write-promises",
				"up to 10 minutes",
				"its documents are lost",
				"cluster-add-a-node.md#if-a-member-was-down-for-more-than-10-minutes",
			},
		},
		{
			page:    "cluster-add-a-node.md",
			want:    []string{"### If a member was down for more than 10 minutes"},
			notWant: []string{"This build runs neither statement", "this build runs no `leave` and no `remove-node`"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.page, func(t *testing.T) {
			prose := pageProse(t, "docs/user/"+tc.page)
			for _, want := range tc.want {
				if !strings.Contains(prose, want) {
					t.Errorf("docs/user/%s does not say %q", tc.page, want)
				}
			}
			for _, stale := range tc.notWant {
				if strings.Contains(prose, stale) {
					t.Errorf("docs/user/%s still says %q", tc.page, stale)
				}
			}
		})
	}
}
