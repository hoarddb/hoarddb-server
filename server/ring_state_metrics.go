package server

import (
	"fmt"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// ringStateSource is what the ring state collector reads at each scrape; a *wire.Node satisfies it.
type ringStateSource interface {
	IsLeader() bool
	RaftTerm() uint64
	LeaderChanges() uint64
	MemberStateCounts() map[cluster.MemberState]int
	RingFormat() int
	ClusterVersion() uint8
}

// memberStateLabels are the words the members gauge uses, the six MemberState values. A state this
// build does not know counts under "other", so the label set stays closed.
var memberStateLabels = []cluster.MemberState{
	cluster.MemberJoining, cluster.MemberActive, cluster.MemberDown,
	cluster.MemberLeaving, cluster.MemberDead, cluster.MemberRemoved,
}

// ringStateCollector exports the node's leadership, membership and version state at scrape time.
// Every series is node-wide; the one label is the member state, a closed set of seven words.
// Nothing here is per bucket, database, slot, peer or address, and a scrape is O(members).
type ringStateCollector struct {
	source        ringStateSource
	isLeader      *prometheus.Desc
	term          *prometheus.Desc
	leaderChanges *prometheus.Desc
	members       *prometheus.Desc
	format        *prometheus.Desc
	stateLevel    *prometheus.Desc
	clusterVer    *prometheus.Desc
}

// newRingStateMetrics builds the ring state registry, one per server like the seeding one.
func newRingStateMetrics(source ringStateSource) (*prometheus.Registry, error) {
	collector := &ringStateCollector{
		source:        source,
		isLeader:      prometheus.NewDesc("hoarddb_ring_is_leader", "1 when this node is the Raft leader, else 0. Alert when no node reports 1. One series per node.", nil, nil),
		term:          prometheus.NewDesc("hoarddb_ring_term", "This node's current Raft term. A term that keeps rising means elections keep happening. One series per node.", nil, nil),
		leaderChanges: prometheus.NewDesc("hoarddb_ring_leader_changes_total", "Times this node saw a different leader than before, since the process started. One series per node.", nil, nil),
		members:       prometheus.NewDesc("hoarddb_ring_members", "Cluster members by state (joining, active, down, leaving, dead, removed; other for a state this build does not know), as this node has committed them.", []string{"state"}, nil),
		format:        prometheus.NewDesc("hoarddb_ring_format", "The ring data format number this node's data directory holds. One series per node.", nil, nil),
		stateLevel:    prometheus.NewDesc("hoarddb_ring_state_level", "The state level this build writes and reads. One series per node.", nil, nil),
		clusterVer:    prometheus.NewDesc("hoarddb_cluster_version", "The cluster version this node has applied. One series per node.", nil, nil),
	}
	registry := prometheus.NewRegistry()
	if err := registry.Register(collector); err != nil {
		return nil, fmt.Errorf("registering the ring state collector: %w", err)
	}
	return registry, nil
}

// Describe sends the collector's descriptors.
func (c *ringStateCollector) Describe(descs chan<- *prometheus.Desc) {
	for _, desc := range []*prometheus.Desc{c.isLeader, c.term, c.leaderChanges, c.members, c.format, c.stateLevel, c.clusterVer} {
		descs <- desc
	}
}

// Collect reads the node once and sends the series.
func (c *ringStateCollector) Collect(metrics chan<- prometheus.Metric) {
	leader := 0.0
	if c.source.IsLeader() {
		leader = 1
	}
	metrics <- prometheus.MustNewConstMetric(c.isLeader, prometheus.GaugeValue, leader)
	metrics <- prometheus.MustNewConstMetric(c.term, prometheus.GaugeValue, float64(c.source.RaftTerm()))
	metrics <- prometheus.MustNewConstMetric(c.leaderChanges, prometheus.CounterValue, float64(c.source.LeaderChanges()))
	counts := c.source.MemberStateCounts()
	for _, state := range memberStateLabels {
		metrics <- prometheus.MustNewConstMetric(c.members, prometheus.GaugeValue, float64(counts[state]), state.String())
	}
	unknown := 0
	for state, n := range counts {
		if !knownMemberState(state) {
			unknown += n
		}
	}
	metrics <- prometheus.MustNewConstMetric(c.members, prometheus.GaugeValue, float64(unknown), "other")
	metrics <- prometheus.MustNewConstMetric(c.format, prometheus.GaugeValue, float64(c.source.RingFormat()))
	metrics <- prometheus.MustNewConstMetric(c.stateLevel, prometheus.GaugeValue, float64(cluster.StateLevel))
	metrics <- prometheus.MustNewConstMetric(c.clusterVer, prometheus.GaugeValue, float64(c.source.ClusterVersion()))
}

// knownMemberState reports whether the state has its own label.
func knownMemberState(state cluster.MemberState) bool {
	for _, known := range memberStateLabels {
		if known == state {
			return true
		}
	}
	return false
}
