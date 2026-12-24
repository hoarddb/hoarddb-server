package server

import (
	"testing"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/hoarddb/hoarddb-server/cluster/wire"
)

// fakeSeedCounts is a seedCountSource whose counts and replication a test sets between
// scrapes.
type fakeSeedCounts struct {
	counts wire.SeedCounts
	repl   wire.ReplicationStats
}

func (f *fakeSeedCounts) SeedCounts() wire.SeedCounts { return f.counts }

func (f *fakeSeedCounts) ReplicationStats() wire.ReplicationStats { return f.repl }

// seedingSeriesNames are the node-wide series this registry carries; no other name is
// allowed. None of them has a label.
var seedingSeriesNames = map[string]bool{
	"hoarddb_node_slots_ready":                   true,
	"hoarddb_node_slots_seeding":                 true,
	"hoarddb_node_slots_retired":                 true,
	"hoarddb_node_seed_bytes_total":              true,
	"hoarddb_node_seed_retries_total":            true,
	"hoarddb_ring_pairs_shipping":                true,
	"hoarddb_ring_pairs_catching_up":             true,
	"hoarddb_ring_pairs_behind":                  true,
	"hoarddb_ring_pairs_waiting_for_down_member": true,
	"hoarddb_ring_worst_catch_up_seconds":        true,
}

// TestStatusPrintsNoPerSlotSeries gathers the seeding registry while three
// slots are seeding. It must hold the series named above, each with one metric
// and no label, so no slot, database, peer or bucket can appear in it.
func TestStatusPrintsNoPerSlotSeries(t *testing.T) {
	source := &fakeSeedCounts{
		counts: wire.SeedCounts{Ready: 6324, Seeding: 3, Retired: 1, BytesTotal: 4096, RetriesTotal: 2},
		repl:   wire.ReplicationStats{Shipping: 6324, CatchingUp: 3, Behind: 1, WaitingForDownMember: 2},
	}
	registry, err := newSeedingMetrics(source)
	if err != nil {
		t.Fatalf("newSeedingMetrics: %v", err)
	}
	families, err := registry.Gather()
	if err != nil {
		t.Fatalf("Gather: %v", err)
	}
	if len(families) != len(seedingSeriesNames) {
		t.Fatalf("Gather returned %d families, want %d", len(families), len(seedingSeriesNames))
	}
	for _, family := range families {
		if !seedingSeriesNames[family.GetName()] {
			t.Errorf("family %q is not one of the node-wide seeding series", family.GetName())
		}
		if n := len(family.GetMetric()); n != 1 {
			t.Errorf("family %q has %d metrics, want one series per node", family.GetName(), n)
		}
		for _, metric := range family.GetMetric() {
			if n := len(metric.GetLabel()); n != 0 {
				t.Errorf("family %q carries %d labels, want none", family.GetName(), n)
			}
		}
	}
}

// TestTheSeedingSeriesAreReadAtScrapeTime changes the counts between two
// scrapes of one registry. The second scrape must show the new counts, so the
// collector reads the source when it is scraped and not when it is built.
func TestTheSeedingSeriesAreReadAtScrapeTime(t *testing.T) {
	source := &fakeSeedCounts{counts: wire.SeedCounts{Seeding: 0, RetriesTotal: 0}}
	registry, err := newSeedingMetrics(source)
	if err != nil {
		t.Fatalf("newSeedingMetrics: %v", err)
	}
	if got := seedingSeriesValue(t, registry, "hoarddb_node_slots_seeding"); got != 0 {
		t.Fatalf("first scrape: slots_seeding = %v, want 0", got)
	}

	source.counts = wire.SeedCounts{Seeding: 2, RetriesTotal: 5}
	if got := seedingSeriesValue(t, registry, "hoarddb_node_slots_seeding"); got != 2 {
		t.Errorf("second scrape: slots_seeding = %v, want 2", got)
	}
	if got := seedingSeriesValue(t, registry, "hoarddb_node_seed_retries_total"); got != 5 {
		t.Errorf("second scrape: seed_retries_total = %v, want 5", got)
	}
}

// TestTheReplicationGaugesReadTheNodeAtScrape: the three pair gauges are read from the
// source on every scrape, carry no label at all, and follow the node's replication between
// two scrapes of one registry instead of the values it was built with.
func TestTheReplicationGaugesReadTheNodeAtScrape(t *testing.T) {
	source := &fakeSeedCounts{repl: wire.ReplicationStats{Shipping: 12, CatchingUp: 2, Behind: 3, WaitingForDownMember: 4}}
	registry, err := newSeedingMetrics(source)
	if err != nil {
		t.Fatalf("newSeedingMetrics: %v", err)
	}
	assertReplicationGauges(t, registry, map[string]float64{
		"hoarddb_ring_pairs_shipping":                12,
		"hoarddb_ring_pairs_catching_up":             2,
		"hoarddb_ring_pairs_behind":                  3,
		"hoarddb_ring_pairs_waiting_for_down_member": 4,
	})

	source.repl = wire.ReplicationStats{Shipping: 9, CatchingUp: 0, Behind: 0, WaitingForDownMember: 0}
	assertReplicationGauges(t, registry, map[string]float64{
		"hoarddb_ring_pairs_shipping":                9,
		"hoarddb_ring_pairs_catching_up":             0,
		"hoarddb_ring_pairs_behind":                  0,
		"hoarddb_ring_pairs_waiting_for_down_member": 0,
	})
}

// assertReplicationGauges checks every named pair gauge is in one scrape with the wanted
// value, as one series and with no label at all: no slot, database, bucket or peer can
// appear in them.
func assertReplicationGauges(t *testing.T, registry *prometheus.Registry, want map[string]float64) {
	t.Helper()
	families, err := registry.Gather()
	if err != nil {
		t.Fatalf("Gather: %v", err)
	}
	seen := map[string]bool{}
	for _, family := range families {
		value, counted := want[family.GetName()]
		if !counted {
			continue
		}
		seen[family.GetName()] = true
		if n := len(family.GetMetric()); n != 1 {
			t.Errorf("family %q has %d metrics, want one series per node", family.GetName(), n)
			continue
		}
		metric := family.GetMetric()[0]
		if n := len(metric.GetLabel()); n != 0 {
			t.Errorf("family %q carries %d labels, want none", family.GetName(), n)
		}
		if got := metric.GetGauge().GetValue(); got != value {
			t.Errorf("series %q reads %v, want %v", family.GetName(), got, value)
		}
	}
	for name := range want {
		if !seen[name] {
			t.Errorf("series %q is not in the scrape", name)
		}
	}
}

// seedingSeriesValue returns the one value of the named series in a scrape.
func seedingSeriesValue(t *testing.T, registry *prometheus.Registry, name string) float64 {
	t.Helper()
	families, err := registry.Gather()
	if err != nil {
		t.Fatalf("Gather: %v", err)
	}
	for _, family := range families {
		if family.GetName() != name {
			continue
		}
		metric := family.GetMetric()[0]
		if family.GetType().String() == "COUNTER" {
			return metric.GetCounter().GetValue()
		}
		return metric.GetGauge().GetValue()
	}
	t.Fatalf("series %q is not in the scrape", name)
	return 0
}

// TestWorstCatchUpGaugeCarriesNoLabel: the oldest-catch-up gauge is one series per node, with no
// label, and follows the node between scrapes.
func TestWorstCatchUpGaugeCarriesNoLabel(t *testing.T) {
	source := &fakeSeedCounts{repl: wire.ReplicationStats{CatchingUp: 1, WorstCatchUpSeconds: 42}}
	registry, err := newSeedingMetrics(source)
	if err != nil {
		t.Fatalf("newSeedingMetrics: %v", err)
	}
	assertReplicationGauges(t, registry, map[string]float64{"hoarddb_ring_worst_catch_up_seconds": 42})
}
