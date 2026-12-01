package server

import (
	"fmt"
	"strings"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/hoarddb/hoarddb-server/cluster/wire"
)

// documentCacheSource is what the document cache collector reads at each scrape; a *wire.Node
// satisfies it. It reports false when the node has no cache.
type documentCacheSource interface {
	DocumentCacheStats() (wire.DocumentCacheStats, bool)
}

// documentCacheCollector exports the document read cache's counters at scrape time. Every series
// is node-wide with no labels: a database or a bucket must never become a label (AGENTS.md rule 11).
type documentCacheCollector struct {
	source documentCacheSource

	hits, misses, fillsRefused, invalidations, downgrades, evictions *prometheus.Desc
	bytes, entries, budget                                           *prometheus.Desc
}

// newDocumentCacheMetrics builds the document cache registry, one per server. It is built only
// for a node that has a cache: a node with the budget at 0 exports no hoarddb_document_cache_ series.
func newDocumentCacheMetrics(source documentCacheSource) (*prometheus.Registry, error) {
	desc := func(name, help string) *prometheus.Desc { return prometheus.NewDesc(name, help, nil, nil) }
	registry := prometheus.NewRegistry()
	collector := &documentCacheCollector{
		source:        source,
		hits:          desc("hoarddb_document_cache_hits_total", "Keyed document reads answered from the document cache since the process started. One series per node."),
		misses:        desc("hoarddb_document_cache_misses_total", "Keyed document reads the document cache could not answer and that read the store, since the process started. One series per node."),
		fillsRefused:  desc("hoarddb_document_cache_fills_refused_total", "Cache fills refused because a commit touched the shard while the read walked the store, since the process started. One series per node."),
		invalidations: desc("hoarddb_document_cache_invalidations_total", "Cached documents removed because a commit changed their keys, or a drop emptied the cache, since the process started. One series per node."),
		downgrades:    desc("hoarddb_document_cache_downgrades_total", "Cached documents that stopped answering unprojected reads because a store field of theirs changed, since the process started. One series per node."),
		evictions:     desc("hoarddb_document_cache_evictions_total", "Cached documents evicted to stay within the budget, since the process started. One series per node."),
		bytes:         desc("hoarddb_document_cache_bytes", "Bytes the document cache is charged now: each entry's stored bytes plus a fixed overhead. One series per node."),
		entries:       desc("hoarddb_document_cache_entries", "Documents held by the document cache now. One series per node."),
		budget:        desc("hoarddb_document_cache_budget_bytes", "The document cache's budget in bytes (storage.document_cache_mb). One series per node."),
	}
	if err := registry.Register(collector); err != nil {
		return nil, fmt.Errorf("registering the document cache collector: %w", err)
	}
	return registry, nil
}

// Describe sends the collector's descriptors.
func (c *documentCacheCollector) Describe(descs chan<- *prometheus.Desc) {
	for _, desc := range []*prometheus.Desc{c.hits, c.misses, c.fillsRefused, c.invalidations, c.downgrades, c.evictions, c.bytes, c.entries, c.budget} {
		descs <- desc
	}
}

// Collect reads one snapshot of the cache's counters and sends the nine series.
func (c *documentCacheCollector) Collect(metrics chan<- prometheus.Metric) {
	stats, on := c.source.DocumentCacheStats()
	if !on {
		return
	}
	metrics <- prometheus.MustNewConstMetric(c.hits, prometheus.CounterValue, float64(stats.Hits))
	metrics <- prometheus.MustNewConstMetric(c.misses, prometheus.CounterValue, float64(stats.Misses))
	metrics <- prometheus.MustNewConstMetric(c.fillsRefused, prometheus.CounterValue, float64(stats.FillsRefused))
	metrics <- prometheus.MustNewConstMetric(c.invalidations, prometheus.CounterValue, float64(stats.Invalidations))
	metrics <- prometheus.MustNewConstMetric(c.downgrades, prometheus.CounterValue, float64(stats.Downgrades))
	metrics <- prometheus.MustNewConstMetric(c.evictions, prometheus.CounterValue, float64(stats.Evictions))
	metrics <- prometheus.MustNewConstMetric(c.bytes, prometheus.GaugeValue, float64(stats.Bytes))
	metrics <- prometheus.MustNewConstMetric(c.entries, prometheus.GaugeValue, float64(stats.Entries))
	metrics <- prometheus.MustNewConstMetric(c.budget, prometheus.GaugeValue, float64(stats.Budget))
}

// badgerDefaultBlockCacheMB and badgerDefaultIndexCacheMB are the store's own cache sizes, which
// it uses when a size is 0 and the host's limit could not be read (storage.BadgerTuning).
const (
	badgerDefaultBlockCacheMB = 128
	badgerDefaultIndexCacheMB = 64
)

// documentCacheNotice is the start-up warning for a document cache budget that, counted at twice
// its size (the collector's headroom, spec §5) beside the two Badger caches, passes half of the
// memory limit. It is empty when the cache is off, when the limit cannot be read, and when the
// sum fits. blockMB and indexMB are the Badger cache sizes the node opens with; a 0 is the
// store's default.
func documentCacheNotice(budgetMB, blockMB, indexMB int, limit func() (memoryLimit, error)) string {
	if budgetMB <= 0 {
		return ""
	}
	hostLimit, err := limit()
	if err != nil {
		return ""
	}
	if blockMB == 0 {
		blockMB = badgerDefaultBlockCacheMB
	}
	if indexMB == 0 {
		indexMB = badgerDefaultIndexCacheMB
	}
	needMB := 2*budgetMB + blockMB + indexMB
	halfLimitMB := int(hostLimit.bytes >> 20 / 2)
	if needMB <= halfLimitMB {
		return ""
	}
	var notice strings.Builder
	fmt.Fprintf(&notice, "storage.document_cache_mb is %d: with the cache's resident cost at about twice its budget, plus the block cache (%d MB) and the index cache (%d MB), that is %d MB, more than half of this node's memory limit (%d MB). ",
		budgetMB, blockMB, indexMB, needMB, int(hostLimit.bytes>>20))
	notice.WriteString("Lower storage.document_cache_mb (or HOARDDB_DOCUMENT_CACHE_MB), or set it to 0 to turn the cache off")
	return notice.String()
}
