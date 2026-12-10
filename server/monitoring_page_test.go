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
		if !known[name] {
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
			if !known[name] {
				t.Errorf("a PromQL block names %s, which a ring node does not export: %s", name, query)
			}
		}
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
