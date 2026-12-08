package server

import (
	"errors"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster/wire"
	"github.com/hoarddb/hoarddb-server/storage"
)

type fakeLogSource struct {
	fakeSeedCounts
	report wire.LogRetentionReport
	err    error
}

func (f *fakeLogSource) LogRetention() (wire.LogRetentionReport, error) { return f.report, f.err }

// TestTheLogSeriesAreNodeWideGauges: how much log a node holds and how much of it a cut could free
// are three numbers per node. The holder (a slot of a database) is in the boot line, never a label.
func TestTheLogSeriesAreNodeWideGauges(t *testing.T) {
	source := &fakeLogSource{report: wire.LogRetentionReport{
		Retained:            storage.WALRetention{Segments: 136, Bytes: 8 << 30},
		ReclaimableSegments: 120, ReclaimableBytes: 7 << 30,
	}}
	registry, err := newSeedingMetrics(source)
	if err != nil {
		t.Fatal(err)
	}
	families, err := registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, family := range families {
		switch family.GetName() {
		case "hoarddb_node_log_bytes", "hoarddb_node_log_segments", "hoarddb_node_log_reclaimable_bytes":
			if len(family.GetMetric()) != 1 || len(family.GetMetric()[0].GetLabel()) != 0 {
				t.Errorf("%s must be one series with no label", family.GetName())
			}
		}
	}
	for name, want := range map[string]float64{
		"hoarddb_node_log_bytes":             8 << 30,
		"hoarddb_node_log_segments":          136,
		"hoarddb_node_log_reclaimable_bytes": 7 << 30,
	} {
		if got := seedingSeriesValue(t, registry, name); got != want {
			t.Errorf("%s = %v, want %v", name, got, want)
		}
	}
}

// TestAnUnreadableLogLeavesTheLogSeriesOutNotAtZero: a log that could not be read must not read as a
// log of 0 bytes.
func TestAnUnreadableLogLeavesTheLogSeriesOutNotAtZero(t *testing.T) {
	registry, err := newSeedingMetrics(&fakeLogSource{err: errors.New("listing the log directory failed")})
	if err != nil {
		t.Fatal(err)
	}
	families, err := registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, family := range families {
		if family.GetName() == "hoarddb_node_log_bytes" {
			t.Fatalf("an unreadable log was reported as %v bytes", family.GetMetric()[0].GetGauge().GetValue())
		}
	}
}
