package server

import (
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster/wire"
)

// fakeDumpSnapshotSource is a seedCountSource that also reports dump snapshot counts, as a
// ring *wire.Node does.
type fakeDumpSnapshotSource struct {
	fakeSeedCounts
	stats wire.DumpSnapshotStats
}

func (f *fakeDumpSnapshotSource) DumpSnapshotStats() wire.DumpSnapshotStats { return f.stats }

// TestDumpSnapshotMetricsExportTheThreeSeries: the metrics collector exports the open gauge, the
// oldest-age gauge and the ended counter with its seven reason labels, read from the source at
// each scrape.
func TestDumpSnapshotMetricsExportTheThreeSeries(t *testing.T) {
	ended := map[string]uint64{
		"closed": 1, "max_age": 2, "idle": 3, "epoch": 4, "released": 5, "writes": 6, "stopped": 7,
	}
	source := &fakeDumpSnapshotSource{stats: wire.DumpSnapshotStats{Open: 2, OldestSeconds: 42.5, Ended: ended}}
	registry, err := newSeedingMetrics(source)
	if err != nil {
		t.Fatalf("newSeedingMetrics: %v", err)
	}
	families, err := registry.Gather()
	if err != nil {
		t.Fatalf("Gather: %v", err)
	}
	byName := map[string]float64{}
	endedSeries := map[string]float64{}
	for _, family := range families {
		switch family.GetName() {
		case "hoarddb_ring_dump_snapshots_open":
			if len(family.GetMetric()) != 1 || len(family.GetMetric()[0].GetLabel()) != 0 {
				t.Errorf("dump_snapshots_open must be one unlabelled gauge, got %v", family.GetMetric())
				continue
			}
			byName[family.GetName()] = family.GetMetric()[0].GetGauge().GetValue()
		case "hoarddb_ring_dump_snapshot_oldest_seconds":
			if len(family.GetMetric()) != 1 || len(family.GetMetric()[0].GetLabel()) != 0 {
				t.Errorf("dump_snapshot_oldest_seconds must be one unlabelled gauge, got %v", family.GetMetric())
				continue
			}
			byName[family.GetName()] = family.GetMetric()[0].GetGauge().GetValue()
		case "hoarddb_ring_dump_snapshots_ended_total":
			if family.GetType().String() != "COUNTER" {
				t.Errorf("dump_snapshots_ended_total is %s, want COUNTER", family.GetType())
			}
			for _, metric := range family.GetMetric() {
				if n := len(metric.GetLabel()); n != 1 || labelValue(metric, "reason") == "" {
					t.Errorf("dump_snapshots_ended_total series has labels %v, want only reason", metric.GetLabel())
					continue
				}
				endedSeries[labelValue(metric, "reason")] = metric.GetCounter().GetValue()
			}
		}
	}
	if byName["hoarddb_ring_dump_snapshots_open"] != 2 {
		t.Errorf("dump_snapshots_open = %v, want 2", byName["hoarddb_ring_dump_snapshots_open"])
	}
	if byName["hoarddb_ring_dump_snapshot_oldest_seconds"] != 42.5 {
		t.Errorf("dump_snapshot_oldest_seconds = %v, want 42.5", byName["hoarddb_ring_dump_snapshot_oldest_seconds"])
	}
	for reason, want := range ended {
		if got := endedSeries[reason]; got != float64(want) {
			t.Errorf("dump_snapshots_ended_total{reason=%q} = %v, want %d", reason, got, want)
		}
	}
	if len(endedSeries) != len(ended) {
		t.Errorf("dump_snapshots_ended_total has %d reasons, want %d", len(endedSeries), len(ended))
	}

	source.stats = wire.DumpSnapshotStats{Open: 0, OldestSeconds: 0, Ended: map[string]uint64{"closed": 0, "max_age": 9, "idle": 0, "epoch": 0, "released": 0, "writes": 0, "stopped": 0}}
	families, err = registry.Gather()
	if err != nil {
		t.Fatalf("second Gather: %v", err)
	}
	gotMaxAge := 0.0
	for _, family := range families {
		if family.GetName() != "hoarddb_ring_dump_snapshots_ended_total" {
			continue
		}
		for _, metric := range family.GetMetric() {
			if labelValue(metric, "reason") == "max_age" {
				gotMaxAge = metric.GetCounter().GetValue()
			}
		}
	}
	if gotMaxAge != 9 {
		t.Errorf("second scrape: dump_snapshots_ended_total{reason=\"max_age\"} = %v, want 9", gotMaxAge)
	}
}
