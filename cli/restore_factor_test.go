package cli

import (
	"strings"
	"testing"
)

// TestRestoreDryRunSummaryDescribesTheFactorInTheConditional: a dry run
// creates and drops nothing, so its factor blocks say what a restore would
// do, under the dry run's own prefix, and never that a bucket was restored
// or lowered (BUG-0497 verification).
func TestRestoreDryRunSummaryDescribesTheFactorInTheConditional(t *testing.T) {
	summary := newRestoreSummary()
	summary.dryRun = true
	summary.factorNotRestored = []factorNote{{database: "app", bucket: "events", dumped: 3}}
	summary.factorKept = []factorNote{{database: "app", bucket: "orders", dumped: 3, bucketed: 1}}
	summary.factorLowered = []factorNote{{database: "app", bucket: "audit", bucketed: 3}}
	var printed strings.Builder
	printRestoreSummary(&printed, summary)
	text := printed.String()
	for _, past := range []string{"were restored", "kept their own", "had their replication factor LOWERED"} {
		if strings.Contains(text, past) {
			t.Errorf("a dry run's summary says %q, as if it had happened:\n%s", past, text)
		}
	}
	for _, conditional := range []string{
		"restore --dry-run: 1 bucket(s) would be restored without the replication factor their dump records",
		"restore --dry-run: 1 bucket(s) would keep their own replication factor; the dump records another",
		"restore --dry-run: 1 bucket(s) would have their replication factor LOWERED by --drop",
	} {
		if !strings.Contains(text, conditional) {
			t.Errorf("a dry run's summary does not say %q:\n%s", conditional, text)
		}
	}
}
