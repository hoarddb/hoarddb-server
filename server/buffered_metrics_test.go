package server

import (
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/hoarddb/hoarddb-server/config"
)

// TestBufferedMetricsAreNodeLevel is T18: the five buffered-durability series are registered once, each a
// single series with no label, and the node config feeds them. Nothing is per database or per bucket.
func TestBufferedMetricsAreNodeLevel(t *testing.T) {
	nodeConfig := ringNodeConfig(config.DefaultConfig())
	counters := map[string]func(){
		"hoarddb_ring_wal_buffered_flushes_total":        nodeConfig.BufferedFlushObserved,
		"hoarddb_ring_wal_buffered_flush_failures_total": nodeConfig.BufferedFlushFailed,
		"hoarddb_ring_wal_buffered_capped_writes_total":  nodeConfig.BufferedCapped,
		"hoarddb_ring_wal_buffered_barrier_fsyncs_total": nodeConfig.BufferedBarrierFsync,
	}
	for name, observe := range counters {
		if observe == nil {
			t.Fatalf("the ring node config feeds no observer for %s", name)
		}
		before := defaultRegistryValue(t, name)
		observe()
		observe()
		if got := defaultRegistryValue(t, name) - before; got != 2 {
			t.Errorf("%s rose by %v after two observations, want 2", name, got)
		}
	}
	const gauge = "hoarddb_ring_wal_buffered_unsynced_seconds"
	unsynced := nodeConfig.BufferedUnsynced
	if unsynced == nil {
		t.Fatalf("the ring node config feeds no source for %s", gauge)
	}
	unsynced(0.25)
	if got := defaultRegistryValue(t, gauge); got != 0.25 {
		t.Errorf("%s is %v after the node reported 0.25, want 0.25", gauge, got)
	}
	unsynced(0)

	families, err := prometheus.DefaultGatherer.Gather()
	if err != nil {
		t.Fatalf("gathering the default registry: %v", err)
	}
	found := 0
	for _, family := range families {
		if !strings.HasPrefix(family.GetName(), "hoarddb_ring_wal_buffered_") {
			continue
		}
		found++
		if len(family.GetMetric()) != 1 || len(family.GetMetric()[0].GetLabel()) != 0 {
			t.Errorf("%s has %d series, the first with %d labels; want one series and no label", family.GetName(), len(family.GetMetric()), len(family.GetMetric()[0].GetLabel()))
		}
	}
	if found != 5 {
		t.Errorf("%d hoarddb_ring_wal_buffered_ series are registered, want exactly 5", found)
	}
}
