package server

import (
	"testing"

	dto "github.com/prometheus/client_model/go"
)

// Step 8.1: what an operator sees of the replication stream (spec §19.3.13).
// Five unlabelled collectors; nothing is labelled by bucket or by database.

// servedMetrics gathers what a node's /metrics serves, by family name.
func servedMetrics(t testing.TB, s *Server) map[string][]*dto.Metric {
	t.Helper()
	families, err := metricsGatherer(s).Gather()
	if err != nil {
		t.Fatalf("gathering what /metrics serves: %v", err)
	}
	byName := make(map[string][]*dto.Metric, len(families))
	for _, family := range families {
		byName[family.GetName()] = family.GetMetric()
	}
	return byName
}
