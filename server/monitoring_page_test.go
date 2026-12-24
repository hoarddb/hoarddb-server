package server

import (
	"os"
	"regexp"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/internal/repofile"
)

// monitoringPageSeries is the ring series the monitoring page documents, each with one
// alert on it. The page is the only place an operator learns what they mean, so a series
// renamed in the code must fail here until the page is renamed with it: an alert on a name
// nothing exports never fires and never says so.
var monitoringPageSeries = []string{
	"hoarddb_ring_operations_total",
	"hoarddb_ring_refusals_total",
	"hoarddb_ring_pairs_shipping",
	"hoarddb_ring_pairs_catching_up",
	"hoarddb_ring_pairs_behind",
	"hoarddb_ring_pairs_waiting_for_down_member",
	"hoarddb_ring_worst_catch_up_seconds",
	"hoarddb_ring_is_leader",
	"hoarddb_ring_leader_changes_total",
	"hoarddb_ring_members",
	"hoarddb_ring_dump_snapshots_open",
	"hoarddb_ring_dump_snapshot_oldest_seconds",
	"hoarddb_ring_dump_snapshots_ended_total",
}

// readMonitoringPage returns the page's text.
func readMonitoringPage(t *testing.T) string {
	t.Helper()
	path, err := repofile.Find("docs/user/monitoring.md")
	if err != nil {
		t.Fatalf("locating docs/user/monitoring.md: %v", err)
	}
	body, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading %s: %v", path, err)
	}
	return string(body)
}

// TestTheMonitoringPageNamesEveryRingSeries checks both directions: the page names each ring
// series the code exports, and every hoarddb_ name it names is one the page may use.
func TestTheMonitoringPageNamesEveryRingSeries(t *testing.T) {
	page := readMonitoringPage(t)
	for _, name := range monitoringPageSeries {
		if !strings.Contains(page, name) {
			t.Errorf("docs/user/monitoring.md does not name %s, which a ring node exports", name)
		}
	}
	// The ring series the page must not document are the ones the endpoint no longer has.
	// A name the page uses that the node does not export is a dead alert.
	known := map[string]bool{}
	for _, name := range ringNodeSeries {
		known[name] = true
	}
	for _, name := range mentionedNames(page) {
		if !exportedSeries(known, name) {
			t.Errorf("docs/user/monitoring.md names %s, which a ring node does not export", name)
		}
	}
}

// TestTheMonitoringPagePromQLNamesExposedSeries runs the same check over the page's PromQL
// blocks alone: a query written against a family the node does not export selects nothing,
// and a Prometheus rule built from it never fires.
func TestTheMonitoringPagePromQLNamesExposedSeries(t *testing.T) {
	page := readMonitoringPage(t)
	queries := promqlBlocks(page)
	if len(queries) < len(monitoringPageSeries) {
		t.Fatalf("docs/user/monitoring.md has %d PromQL blocks, want at least %d, one per ring series", len(queries), len(monitoringPageSeries))
	}
	known := map[string]bool{}
	for _, name := range ringNodeSeries {
		known[name] = true
	}
	for _, query := range queries {
		names := mentionedNames(query)
		if len(names) == 0 {
			t.Errorf("a PromQL block names no hoarddb_ series: %s", query)
		}
		for _, name := range names {
			if !exportedSeries(known, name) {
				t.Errorf("a PromQL block names %s, which a ring node does not export: %s", name, query)
			}
		}
	}
}

// monitoringSection returns the text under one ### heading up to the next ### heading.
func monitoringSection(page, heading string) string {
	start := strings.Index(page, heading)
	if start < 0 {
		return ""
	}
	rest := page[start:]
	next := strings.Index(rest[len(heading):], "\n### ")
	if next < 0 {
		return rest
	}
	return rest[:len(heading)+next]
}

// TestMonitoringOpenGaugeAlertUsesOldestAge: the open gauge's alert must not promise an hour
// while it fires on the first open pin; it alerts on the oldest pin against the maximum age and
// its text agrees with the expression.
func TestMonitoringOpenGaugeAlertUsesOldestAge(t *testing.T) {
	section := monitoringSection(readMonitoringPage(t), "### hoarddb_ring_dump_snapshots_open")
	if section == "" {
		t.Fatal("docs/user/monitoring.md has no hoarddb_ring_dump_snapshots_open section")
	}
	if strings.Contains(section, "past an hour") {
		t.Error("the open gauge section still says 'past an hour' while its alert is not an hour alert")
	}
	if strings.Contains(section, "keeping the pin ends it") {
		t.Error("the open gauge section still has the unparseable 'keeping the pin ends it' clause")
	}
	queries := promqlBlocks(section)
	if len(queries) != 1 {
		t.Fatalf("the open gauge section has %d PromQL blocks, want 1", len(queries))
	}
	if !strings.Contains(queries[0], "hoarddb_ring_dump_snapshot_oldest_seconds") {
		t.Errorf("the open gauge alert is %q, want an alert on hoarddb_ring_dump_snapshot_oldest_seconds against the maximum age", queries[0])
	}
}

// mentionedNames returns every hoarddb_ metric family named in text, once each, in order.
func mentionedNames(text string) []string {
	seen := map[string]bool{}
	var names []string
	for _, name := range metricName.FindAllString(text, -1) {
		if !seen[name] {
			seen[name] = true
			names = append(names, name)
		}
	}
	return names
}

// metricName matches a metric family name, including one followed by a label selector.
var metricName = regexp.MustCompile(`hoarddb_[a-z0-9_]+`)

// promqlBlocks returns the text of every ```promql fence in the page.
func promqlBlocks(page string) []string {
	var blocks []string
	var open string
	inFence := false
	for _, line := range strings.Split(page, "\n") {
		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, "```") {
			if inFence {
				blocks = append(blocks, open)
				open, inFence = "", false
			} else if strings.EqualFold(strings.TrimSpace(strings.TrimPrefix(trimmed, "```")), "promql") {
				inFence = true
			}
			continue
		}
		if inFence {
			open += line + "\n"
		}
	}
	return blocks
}

// TestTheMonitoringPageAlertsCoverTermAndVersionMismatch pins the alerts to the page's PromQL blocks, not to a
// name anywhere in the prose: an alert removed from the blocks must fail even while the prose still names the
// series. The four ring series keep a table row, the term alert and one mismatch alert per version series must
// exist, and every name an alert expression uses must be a series the node exports.
func TestTheMonitoringPageAlertsCoverTermAndVersionMismatch(t *testing.T) {
	page := readMonitoringPage(t)
	for _, name := range []string{"hoarddb_ring_term", "hoarddb_ring_format", "hoarddb_ring_state_level", "hoarddb_cluster_version"} {
		row := false
		for _, line := range strings.Split(page, "\n") {
			if strings.HasPrefix(line, "| `"+name+"`") {
				row = true
			}
		}
		if !row {
			t.Errorf("docs/user/monitoring.md has no table row for %s", name)
		}
	}
	blocks := promqlBlocks(page)
	hasAlert := func(want func(string) bool) bool {
		for _, block := range blocks {
			if want(block) {
				return true
			}
		}
		return false
	}
	if !hasAlert(func(block string) bool { return strings.Contains(block, "hoarddb_ring_term") }) {
		t.Error("docs/user/monitoring.md has no PromQL alert on hoarddb_ring_term")
	}
	for _, name := range []string{"hoarddb_ring_format", "hoarddb_ring_state_level", "hoarddb_cluster_version"} {
		mismatch := "max(" + name + ") != min(" + name + ")"
		if !hasAlert(func(block string) bool { return strings.Contains(block, mismatch) }) {
			t.Errorf("docs/user/monitoring.md has no PromQL mismatch alert %q", mismatch)
		}
	}
	known := map[string]bool{}
	for _, name := range ringNodeSeries {
		known[name] = true
	}
	for _, block := range blocks {
		for _, name := range mentionedNames(block) {
			if !exportedSeries(known, name) {
				t.Errorf("a PromQL alert uses %s, which a ring node does not export", name)
			}
		}
	}
}

// histogramFamilies are the ring node's histograms. Each is exported only as _bucket, _sum
// and _count, never under its bare name; scripts/docs-metric-names-check.sh applies the same
// rule to every page of the user documentation.
var histogramFamilies = map[string]bool{
	"hoarddb_request_duration_seconds":     true,
	"hoarddb_query_admission_wait_seconds": true,
	"hoarddb_ttl_sweep_duration_seconds":   true,
	"hoarddb_batch_items":                  true,
}

// exportedSeries reports whether a node exports name: a family it lists that is not a
// histogram, or a histogram family's _bucket, _sum or _count series.
func exportedSeries(known map[string]bool, name string) bool {
	if histogramFamilies[name] {
		return false
	}
	if known[name] {
		return true
	}
	for _, suffix := range []string{"_bucket", "_sum", "_count"} {
		if base, ok := strings.CutSuffix(name, suffix); ok && histogramFamilies[base] && known[base] {
			return true
		}
	}
	return false
}

// TestExportedSeriesRefusesBareHistogramsAndGaugeSuffixes holds the page tests to the rule
// scripts/docs-metric-names-check.sh applies: a histogram family is exported only through
// _bucket, _sum and _count, and those suffixes mean nothing on a gauge or a counter.
func TestExportedSeriesRefusesBareHistogramsAndGaugeSuffixes(t *testing.T) {
	known := map[string]bool{}
	for _, name := range ringNodeSeries {
		known[name] = true
	}
	for name, want := range map[string]bool{
		"hoarddb_request_duration_seconds":        false,
		"hoarddb_request_duration_seconds_bucket": true,
		"hoarddb_request_duration_seconds_sum":    true,
		"hoarddb_request_duration_seconds_count":  true,
		"hoarddb_batch_items":                     false,
		"hoarddb_batch_items_count":               true,
		"hoarddb_ring_members_sum":                false,
		"hoarddb_ring_term_count":                 false,
		"hoarddb_ring_members":                    true,
	} {
		if got := exportedSeries(known, name); got != want {
			t.Errorf("exportedSeries(%s) = %v, want %v", name, got, want)
		}
	}
}
