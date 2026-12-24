package server

import (
	"fmt"
	"log/slog"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/hoarddb/hoarddb-server/cluster/wire"
)

// seedCountSource is what the seeding collector reads at each scrape; a
// *wire.Node satisfies it.
type seedCountSource interface {
	SeedCounts() wire.SeedCounts
}

// expiryCountSource is the optional second face of a seedCountSource: a node that sweeps expired
// items reports three counters and one gauge, all node-wide.
type expiryCountSource interface {
	ExpiryCounts() wire.ExpiryCounts
}

// logCountSource is the optional third face of a seedCountSource: a node reports what its log holds
// and how much of it a cut could free (BUG-0829 cut C1), three node-wide gauges.
type logCountSource interface {
	LogRetention() (wire.LogRetentionReport, error)
}

// replicationStatsSource is the optional fourth face of a seedCountSource: a node reports its
// replication in three node-wide gauges, read at scrape time, with no label at all.
type replicationStatsSource interface {
	ReplicationStats() wire.ReplicationStats
}

// dumpSnapshotSource is the optional fifth face of a seedCountSource: a node reports its dump
// snapshot gauges and ended counter, read at scrape time, all node-wide.
type dumpSnapshotSource interface {
	DumpSnapshotStats() wire.DumpSnapshotStats
}

// seedingCollector exports the seeding counts at scrape time from one
// SeedCounts snapshot. Every series is node-wide with no labels: a slot, a
// database or a bucket must never become a label.
type seedingCollector struct {
	source seedCountSource

	slotsReady   *prometheus.Desc
	slotsSeeding *prometheus.Desc
	slotsRetired *prometheus.Desc
	bytesTotal   *prometheus.Desc
	retriesTotal *prometheus.Desc

	// The expiry series exist only when the source reports expiry: the one label is the kind of
	// item removed, never a database, a bucket or a slot.
	expiry        expiryCountSource
	expiryRemoved *prometheus.Desc
	expiryOrphans *prometheus.Desc
	expiryBacklog *prometheus.Desc

	// The log series exist only when the source reports its log. A scrape reads the log's
	// directory and each held pair's published view: O(segments + held pairs), never O(buckets).
	log                 logCountSource
	logBytes            *prometheus.Desc
	logSegments         *prometheus.Desc
	logReclaimableBytes *prometheus.Desc

	// The pair series exist only when the source reports its replication. A scrape reads the
	// replicator's pairs and their copies in one pass under its lock: O(pairs x copies) at any
	// bucket count, and no label at all on any of the four.
	replication     replicationStatsSource
	pairsShipping   *prometheus.Desc
	pairsCatchingUp *prometheus.Desc
	pairsBehind     *prometheus.Desc
	pairsWaiting    *prometheus.Desc
	worstCatchUp    *prometheus.Desc

	// The dump snapshot series exist only when the source reports them. A scrape reads the
	// registry's open pins (O(pins), at most dump_snapshots_max) for the two gauges and its
	// ended counters for the labelled counter; the only label is the fixed reason.
	dumpSnapshots dumpSnapshotSource
	dumpOpen      *prometheus.Desc
	dumpOldest    *prometheus.Desc
	dumpEnded     *prometheus.Desc
}

// newSeedingMetrics builds the seeding registry, one per server so in-process
// nodes keep separate series. It is only built for a node that runs a ring
// cluster; a node without one exports no hoarddb_node_slots_ series.
func newSeedingMetrics(source seedCountSource) (*prometheus.Registry, error) {
	desc := func(name, help string) *prometheus.Desc { return prometheus.NewDesc(name, help, nil, nil) }
	registry := prometheus.NewRegistry()
	collector := &seedingCollector{
		source:       source,
		slotsReady:   desc("hoarddb_node_slots_ready", "Slots this node holds ready: each is a copy it can serve. One series per node."),
		slotsSeeding: desc("hoarddb_node_slots_seeding", "Slots this node is copying from another node, queued or pulling. One series per node."),
		slotsRetired: desc("hoarddb_node_slots_retired", "Slots this node has given up, retired or retiring, whose range is kept until the deletion gate passes. One series per node."),
		bytesTotal:   desc("hoarddb_node_seed_bytes_total", "Bytes of seed chunks this node has applied as a receiver, since the process started. One series per node."),
		retriesTotal: desc("hoarddb_node_seed_retries_total", "Seed pulls this node has moved to another source or restarted on a fresh cut, since the process started. One series per node."),
	}
	if expiry, ok := source.(expiryCountSource); ok {
		collector.expiry = expiry
		collector.expiryRemoved = prometheus.NewDesc("hoarddb_expiry_removed_total", "Expired items this node's sweep has removed since the process started, by kind (document or element). Node-wide.", []string{"kind"}, nil)
		collector.expiryOrphans = desc("hoarddb_expiry_orphans_total", "Stale expiry entries this node's sweep dropped without a removal since the process started. One series per node.")
		collector.expiryBacklog = desc("hoarddb_expiry_backlog", "Expiry entries due now and not yet removed, counted up to 10000. One series per node.")
	}
	if log, ok := source.(logCountSource); ok {
		collector.log = log
		collector.logBytes = desc("hoarddb_node_log_bytes", "Bytes the node's write-ahead log holds on disk, the spare included. One series per node.")
		collector.logSegments = desc("hoarddb_node_log_segments", "Segment files the node's write-ahead log holds. One series per node.")
		collector.logReclaimableBytes = desc("hoarddb_node_log_reclaimable_bytes", "Upper bound of the bytes an armed log cut could free on this node: the log below what its busy slots, holds and catch-ups need. A cut also waits for the other copies of this node's slots, which this figure does not look at. One series per node.")
	}
	if replication, ok := source.(replicationStatsSource); ok {
		collector.replication = replication
		collector.pairsShipping = desc("hoarddb_ring_pairs_shipping", "Pairs this node has queued a write for and is shipping to their copies, counted as the owner of each pair. A pair it holds but has written nothing to is not one of them. One series per node.")
		collector.pairsCatchingUp = desc("hoarddb_ring_pairs_catching_up", "Catch-ups this node is running, one per pair, counted as a copy pulling the pair or as the new owner of a pair it is taking over; the copy-side view, where the shipping and behind gauges are the owner-side one. One series per node.")
		collector.pairsBehind = desc("hoarddb_ring_pairs_behind", "Pairs being shipped one of whose copies has not acknowledged the pair's newest write: the copy answered not applied or refused, or its acknowledgement is older. One series per node.")
		collector.pairsWaiting = desc("hoarddb_ring_pairs_waiting_for_down_member", "Pairs this node owns waiting for a down member that may hold writes this node has not read, and that stay held until the member answers or the wait's deadline passes. One series per node.")
		collector.worstCatchUp = desc("hoarddb_ring_worst_catch_up_seconds", "Age in seconds of the oldest catch-up this node is running, 0 when none runs. Alert when it stays high: a catch-up that does not finish. One series per node.")
	}
	if dumps, ok := source.(dumpSnapshotSource); ok {
		collector.dumpSnapshots = dumps
		collector.dumpOpen = desc("hoarddb_ring_dump_snapshots_open", "Dump snapshot pins this node holds now. One series per node.")
		collector.dumpOldest = desc("hoarddb_ring_dump_snapshot_oldest_seconds", "Age in seconds of the oldest dump snapshot pin this node holds, 0 when none. One series per node.")
		collector.dumpEnded = prometheus.NewDesc("hoarddb_ring_dump_snapshots_ended_total", "Dump snapshot pins this node has ended, by reason: closed, max_age, idle, epoch, released, writes or stopped. One series per reason per node.", []string{"reason"}, nil)
	}
	if err := registry.Register(collector); err != nil {
		return nil, fmt.Errorf("registering the seeding collector: %w", err)
	}
	return registry, nil
}

// Describe sends the collector's descriptors.
func (c *seedingCollector) Describe(descs chan<- *prometheus.Desc) {
	for _, desc := range []*prometheus.Desc{c.slotsReady, c.slotsSeeding, c.slotsRetired, c.bytesTotal, c.retriesTotal} {
		descs <- desc
	}
	if c.expiry != nil {
		descs <- c.expiryRemoved
		descs <- c.expiryOrphans
		descs <- c.expiryBacklog
	}
	if c.log != nil {
		descs <- c.logBytes
		descs <- c.logSegments
		descs <- c.logReclaimableBytes
	}
	if c.replication != nil {
		descs <- c.pairsShipping
		descs <- c.pairsCatchingUp
		descs <- c.pairsBehind
		descs <- c.pairsWaiting
		descs <- c.worstCatchUp
	}
	if c.dumpSnapshots != nil {
		descs <- c.dumpOpen
		descs <- c.dumpOldest
		descs <- c.dumpEnded
	}
}

// collectLog sends the three log gauges, or none when the log cannot be read: an unreadable log
// must not read as a log of 0 bytes. The failure is logged once per scrape, which is the pace of
// a broken disk, not of writes.
func (c *seedingCollector) collectLog(metrics chan<- prometheus.Metric) {
	if c.log == nil {
		return
	}
	report, err := c.log.LogRetention()
	if err != nil {
		slog.Warn("the log retention gauges are left out of this scrape: " + err.Error() + ". Check that ring/wal under the data directory exists and is readable by the user the server runs as")
		return
	}
	metrics <- prometheus.MustNewConstMetric(c.logBytes, prometheus.GaugeValue, float64(report.Retained.Bytes))
	metrics <- prometheus.MustNewConstMetric(c.logSegments, prometheus.GaugeValue, float64(report.Retained.Segments))
	metrics <- prometheus.MustNewConstMetric(c.logReclaimableBytes, prometheus.GaugeValue, float64(report.ReclaimableBytes))
}

// collectReplication sends the pair gauges, the waiting count and the oldest catch-up, read from
// the replicator at scrape time so the figures are the node's now and not the ones it had when the
// collector was built.
func (c *seedingCollector) collectReplication(metrics chan<- prometheus.Metric) {
	if c.replication == nil {
		return
	}
	stats := c.replication.ReplicationStats()
	metrics <- prometheus.MustNewConstMetric(c.pairsShipping, prometheus.GaugeValue, float64(stats.Shipping))
	metrics <- prometheus.MustNewConstMetric(c.pairsCatchingUp, prometheus.GaugeValue, float64(stats.CatchingUp))
	metrics <- prometheus.MustNewConstMetric(c.pairsBehind, prometheus.GaugeValue, float64(stats.Behind))
	metrics <- prometheus.MustNewConstMetric(c.pairsWaiting, prometheus.GaugeValue, float64(stats.WaitingForDownMember))
	metrics <- prometheus.MustNewConstMetric(c.worstCatchUp, prometheus.GaugeValue, stats.WorstCatchUpSeconds)
}

// collectDumpSnapshots sends the two gauges and the ended counter, read from the node at scrape
// time.
func (c *seedingCollector) collectDumpSnapshots(metrics chan<- prometheus.Metric) {
	if c.dumpSnapshots == nil {
		return
	}
	stats := c.dumpSnapshots.DumpSnapshotStats()
	metrics <- prometheus.MustNewConstMetric(c.dumpOpen, prometheus.GaugeValue, float64(stats.Open))
	metrics <- prometheus.MustNewConstMetric(c.dumpOldest, prometheus.GaugeValue, stats.OldestSeconds)
	for _, reason := range []string{"closed", "max_age", "idle", "epoch", "released", "writes", "stopped"} {
		metrics <- prometheus.MustNewConstMetric(c.dumpEnded, prometheus.CounterValue, float64(stats.Ended[reason]), reason)
	}
}

// Collect reads one snapshot of the seeding counts and sends the five series.
func (c *seedingCollector) Collect(metrics chan<- prometheus.Metric) {
	counts := c.source.SeedCounts()
	metrics <- prometheus.MustNewConstMetric(c.slotsReady, prometheus.GaugeValue, float64(counts.Ready))
	metrics <- prometheus.MustNewConstMetric(c.slotsSeeding, prometheus.GaugeValue, float64(counts.Seeding))
	metrics <- prometheus.MustNewConstMetric(c.slotsRetired, prometheus.GaugeValue, float64(counts.Retired))
	metrics <- prometheus.MustNewConstMetric(c.bytesTotal, prometheus.CounterValue, float64(counts.BytesTotal))
	metrics <- prometheus.MustNewConstMetric(c.retriesTotal, prometheus.CounterValue, float64(counts.RetriesTotal))
	c.collectLog(metrics)
	c.collectReplication(metrics)
	c.collectDumpSnapshots(metrics)
	if c.expiry == nil {
		return
	}
	expired := c.expiry.ExpiryCounts()
	metrics <- prometheus.MustNewConstMetric(c.expiryRemoved, prometheus.CounterValue, float64(expired.RemovedDocuments), "document")
	metrics <- prometheus.MustNewConstMetric(c.expiryRemoved, prometheus.CounterValue, float64(expired.RemovedElements), "element")
	metrics <- prometheus.MustNewConstMetric(c.expiryOrphans, prometheus.CounterValue, float64(expired.Orphans))
	if !expired.BacklogUnknown {
		metrics <- prometheus.MustNewConstMetric(c.expiryBacklog, prometheus.GaugeValue, float64(expired.Backlog))
	}
}
