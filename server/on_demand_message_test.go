package server

import (
	"testing"
)

// The refusal texts and the two metrics (on-demand pull build doc step 12;
// spec §9.3, §10): a write of a never-created bucket is NOT_FOUND since
// BUG-0686, the on-demand read's two aggregate series are registered and move
// once per read, and a read meeting a create in flight is told which member it
// waits on (deviation (f) of steps 1 to 6).

// TestOnDemandMetricsHaveNoBucketLabel is §10 and rule 11: the two series are
// registered on the node's registry, the counter with the outcome label alone
// and the histogram with none; a scrape carries no bucket or database label.
// Guard: add a bucket label.
func TestOnDemandMetricsHaveNoBucketLabel(t *testing.T) {
	tc := newTestCluster(t, 2, 2)
	t.Cleanup(tc.stop)
	c := clusterOf(tc, 0)
	families, err := c.metrics.Gather()
	if err != nil {
		t.Fatalf("gathering the node's metrics: %v", err)
	}
	found := map[string]bool{}
	for _, family := range families {
		name := family.GetName()
		if name != "hoarddb_ondemand_reads_total" && name != "hoarddb_ondemand_wait_seconds" {
			continue
		}
		found[name] = true
		for _, metric := range family.GetMetric() {
			for _, label := range metric.GetLabel() {
				if label.GetName() != "outcome" {
					t.Errorf("%s carries the label %q; the on-demand series are labelled by outcome only", name, label.GetName())
				}
			}
		}
	}
	for _, name := range []string{"hoarddb_ondemand_reads_total", "hoarddb_ondemand_wait_seconds"} {
		if !found[name] {
			t.Errorf("%s is not registered on the node's metrics", name)
		}
	}
}
