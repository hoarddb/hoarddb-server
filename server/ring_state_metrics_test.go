package server

import (
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// fakeRingState is a ringStateSource a test sets between scrapes.
type fakeRingState struct {
	leader  bool
	term    uint64
	changes uint64
	members map[cluster.MemberState]int
	format  int
	version uint8
}

func (f *fakeRingState) IsLeader() bool                                 { return f.leader }
func (f *fakeRingState) RaftTerm() uint64                               { return f.term }
func (f *fakeRingState) LeaderChanges() uint64                          { return f.changes }
func (f *fakeRingState) MemberStateCounts() map[cluster.MemberState]int { return f.members }
func (f *fakeRingState) RingFormat() int                                { return f.format }
func (f *fakeRingState) ClusterVersion() uint8                          { return f.version }

func gatherRingState(t *testing.T, source ringStateSource) map[string]*dto.MetricFamily {
	t.Helper()
	registry, err := newRingStateMetrics(source)
	if err != nil {
		t.Fatalf("newRingStateMetrics: %v", err)
	}
	families, err := registry.Gather()
	if err != nil {
		t.Fatalf("Gather: %v", err)
	}
	byName := map[string]*dto.MetricFamily{}
	for _, family := range families {
		byName[family.GetName()] = family
	}
	return byName
}

func singleValue(t *testing.T, families map[string]*dto.MetricFamily, name string) float64 {
	t.Helper()
	family := families[name]
	if family == nil || len(family.GetMetric()) != 1 {
		t.Fatalf("series %q is not in the scrape exactly once", name)
	}
	metric := family.GetMetric()[0]
	if len(metric.GetLabel()) != 0 {
		t.Errorf("series %q carries labels, want none", name)
	}
	if metric.GetGauge() != nil {
		return metric.GetGauge().GetValue()
	}
	return metric.GetCounter().GetValue()
}

// TestRingStateMetricsNameTheLeader: the leader gauge, term and change counter follow the node.
func TestRingStateMetricsNameTheLeader(t *testing.T) {
	families := gatherRingState(t, &fakeRingState{leader: true, term: 7, changes: 3})
	if got := singleValue(t, families, "hoarddb_ring_is_leader"); got != 1 {
		t.Errorf("is_leader = %v, want 1", got)
	}
	if got := singleValue(t, families, "hoarddb_ring_term"); got != 7 {
		t.Errorf("term = %v, want 7", got)
	}
	if got := singleValue(t, families, "hoarddb_ring_leader_changes_total"); got != 3 {
		t.Errorf("leader_changes_total = %v, want 3", got)
	}
}

// TestEveryMemberStateHasALabel loops the MemberState constants so a state added without a label
// fails here: each must get its own word, never the catch-all.
func TestEveryMemberStateHasALabel(t *testing.T) {
	members := map[cluster.MemberState]int{}
	for state := cluster.MemberJoining; state <= cluster.MemberRemoved; state++ {
		members[state] = int(state)
	}
	members[cluster.MemberState(99)] = 4
	family := gatherRingState(t, &fakeRingState{members: members})["hoarddb_ring_members"]
	if family == nil {
		t.Fatal("hoarddb_ring_members is not in the scrape")
	}
	got := map[string]float64{}
	for _, metric := range family.GetMetric() {
		if len(metric.GetLabel()) != 1 || metric.GetLabel()[0].GetName() != "state" {
			t.Fatalf("a members series must carry exactly the state label, has %v", metric.GetLabel())
		}
		got[metric.GetLabel()[0].GetValue()] = metric.GetGauge().GetValue()
	}
	for state := cluster.MemberJoining; state <= cluster.MemberRemoved; state++ {
		if got[state.String()] != float64(state) {
			t.Errorf("members{state=%q} = %v, want %d", state.String(), got[state.String()], int(state))
		}
	}
	if got["other"] != 4 {
		t.Errorf("members{state=\"other\"} = %v, want 4 for an unknown state", got["other"])
	}
	for label := range got {
		if strings.HasPrefix(label, "state(") {
			t.Errorf("label %q leaks the unknown state's raw text", label)
		}
	}
}

// TestStateGaugesMatchTheNode: format, state level and cluster version equal what the node and
// cluster.StateLevel hold.
func TestStateGaugesMatchTheNode(t *testing.T) {
	families := gatherRingState(t, &fakeRingState{format: 5, version: 4})
	if got := singleValue(t, families, "hoarddb_ring_format"); got != 5 {
		t.Errorf("ring_format = %v, want 5", got)
	}
	if got := singleValue(t, families, "hoarddb_cluster_version"); got != 4 {
		t.Errorf("cluster_version = %v, want 4", got)
	}
	if got := singleValue(t, families, "hoarddb_ring_state_level"); got != float64(cluster.StateLevel) {
		t.Errorf("ring_state_level = %v, want %d", got, cluster.StateLevel)
	}
}

// TestRingStateSeriesAreRegisteredOnceAndNodeWide: no name repeats and none but the members
// series carries a label (rule 11: no per-bucket metric).
func TestRingStateSeriesAreRegisteredOnceAndNodeWide(t *testing.T) {
	registry, err := newRingStateMetrics(&fakeRingState{members: map[cluster.MemberState]int{cluster.MemberActive: 1}})
	if err != nil {
		t.Fatal(err)
	}
	if err := registry.Register(prometheus.NewGauge(prometheus.GaugeOpts{Name: "hoarddb_ring_term"})); err == nil {
		t.Error("hoarddb_ring_term registered twice, want the registry to refuse a duplicate")
	}
	families, err := registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	if len(families) != 7 {
		t.Errorf("%d families, want the 7 ring state series", len(families))
	}
	for _, family := range families {
		for _, metric := range family.GetMetric() {
			if family.GetName() != "hoarddb_ring_members" && len(metric.GetLabel()) != 0 {
				t.Errorf("%s carries a label; only the members series may, by member state", family.GetName())
			}
		}
	}
}
