package server

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/hoarddb/hoarddb-server/cluster/wire"
	"github.com/hoarddb/hoarddb-server/config"
)

// The document read cache's configuration, metrics and cost at a large bucket count (read-cache
// spec §5, §6; build doc S5).

// TestDocumentCacheDefaultsOff: with nothing set the node gets no cache, so zero config runs the
// read path it ran before the cache existed.
func TestDocumentCacheDefaultsOff(t *testing.T) {
	if got := config.DefaultConfig().Storage.DocumentCacheMB; got != 0 {
		t.Errorf("DefaultConfig().Storage.DocumentCacheMB = %d, want 0 (off)", got)
	}
	t.Setenv("HOARDDB_DOCUMENT_CACHE_MB", "")
	loaded, err := config.Load("")
	if err != nil {
		t.Fatalf("loading the default config: %v", err)
	}
	if loaded.Storage.DocumentCacheMB != 0 {
		t.Errorf("a loaded config with nothing set has DocumentCacheMB %d, want 0", loaded.Storage.DocumentCacheMB)
	}
	if got := ringNodeConfig(loaded).DocumentCacheMB; got != 0 {
		t.Errorf("the ring node is configured with a %d MB cache by default, want 0", got)
	}
}

// TestDocumentCacheRefusesABudgetUnderTheMinimum: 1 to 7 and negative budgets stop the server
// from starting, with a message that names the key and both fixes; 0 and 8 load.
func TestDocumentCacheRefusesABudgetUnderTheMinimum(t *testing.T) {
	for _, budget := range []int{-1, 4, 7} {
		cfg := config.DefaultConfig()
		cfg.Storage.DataDir = t.TempDir()
		cfg.Storage.DocumentCacheMB = budget
		err := cfg.Validate()
		if err == nil {
			t.Errorf("a budget of %d MB was accepted, want it refused", budget)
			continue
		}
		for _, want := range []string{"storage.document_cache_mb", "HOARDDB_DOCUMENT_CACHE_MB", "0 to turn the cache off", "8 or more"} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("the refusal of %d MB is %q, want it to contain %q", budget, err, want)
			}
		}
	}
	for _, budget := range []int{0, 8, 64} {
		cfg := config.DefaultConfig()
		cfg.Storage.DataDir = t.TempDir()
		cfg.Storage.DocumentCacheMB = budget
		if err := cfg.Validate(); err != nil {
			t.Errorf("a budget of %d MB was refused: %v", budget, err)
		}
	}
	t.Setenv("HOARDDB_DOCUMENT_CACHE_MB", "16")
	loaded, err := config.Load("")
	if err != nil || loaded.Storage.DocumentCacheMB != 16 {
		t.Fatalf("HOARDDB_DOCUMENT_CACHE_MB=16 loaded as %v, %v", loaded, err)
	}
	if got := ringNodeConfig(loaded).DocumentCacheMB; got != 16 {
		t.Errorf("the ring node is configured with a %d MB cache, want 16", got)
	}
}

// fakeDocumentCache is a documentCacheSource whose reading a test sets between scrapes.
type fakeDocumentCache struct{ stats wire.DocumentCacheStats }

func (f *fakeDocumentCache) DocumentCacheStats() (wire.DocumentCacheStats, bool) {
	return f.stats, true
}

// documentCacheSeriesNames are the nine node-wide series; no other name is allowed.
var documentCacheSeriesNames = map[string]prometheus.ValueType{
	"hoarddb_document_cache_hits_total":          prometheus.CounterValue,
	"hoarddb_document_cache_misses_total":        prometheus.CounterValue,
	"hoarddb_document_cache_fills_refused_total": prometheus.CounterValue,
	"hoarddb_document_cache_invalidations_total": prometheus.CounterValue,
	"hoarddb_document_cache_downgrades_total":    prometheus.CounterValue,
	"hoarddb_document_cache_evictions_total":     prometheus.CounterValue,
	"hoarddb_document_cache_bytes":               prometheus.GaugeValue,
	"hoarddb_document_cache_entries":             prometheus.GaugeValue,
	"hoarddb_document_cache_budget_bytes":        prometheus.GaugeValue,
}

// TestDocumentCacheMetricsAreNodeWide: the registry holds the nine series, one metric each and
// no label, so no bucket or database can become one (AGENTS.md rule 11), and each is read at
// scrape time.
func TestDocumentCacheMetricsAreNodeWide(t *testing.T) {
	source := &fakeDocumentCache{stats: wire.DocumentCacheStats{Hits: 5, Misses: 4, FillsRefused: 3, Invalidations: 2, Downgrades: 1, Evictions: 6, Bytes: 7, Entries: 8, Budget: 9}}
	registry, err := newDocumentCacheMetrics(source)
	if err != nil {
		t.Fatalf("newDocumentCacheMetrics: %v", err)
	}
	gather := func() map[string]float64 {
		families, err := registry.Gather()
		if err != nil {
			t.Fatalf("Gather: %v", err)
		}
		if len(families) != len(documentCacheSeriesNames) {
			t.Fatalf("Gather returned %d families, want %d", len(families), len(documentCacheSeriesNames))
		}
		values := map[string]float64{}
		for _, family := range families {
			if _, known := documentCacheSeriesNames[family.GetName()]; !known {
				t.Errorf("family %q is not one of the nine document cache series", family.GetName())
			}
			if n := len(family.GetMetric()); n != 1 {
				t.Errorf("family %q has %d metrics, want one series per node", family.GetName(), n)
			}
			for _, metric := range family.GetMetric() {
				if n := len(metric.GetLabel()); n != 0 {
					t.Errorf("family %q carries %d labels, want none", family.GetName(), n)
				}
				values[family.GetName()] = metric.GetCounter().GetValue() + metric.GetGauge().GetValue()
			}
		}
		return values
	}
	first := gather()
	if first["hoarddb_document_cache_hits_total"] != 5 || first["hoarddb_document_cache_budget_bytes"] != 9 || first["hoarddb_document_cache_entries"] != 8 {
		t.Errorf("first scrape = %v", first)
	}
	source.stats.Hits, source.stats.Entries = 50, 80
	if second := gather(); second["hoarddb_document_cache_hits_total"] != 50 || second["hoarddb_document_cache_entries"] != 80 {
		t.Errorf("second scrape = %v, want the new counts: the collector must read the source when scraped", second)
	}
}

// TestDocumentCacheAddsNothingPerBucket: 10^4 idle buckets with the cache on leave it empty:
// no entry and no charged byte for a bucket nobody read.
func TestDocumentCacheAddsNothingPerBucket(t *testing.T) {
	if testing.Short() {
		t.Skip("creates 10,000 buckets")
	}
	const buckets = 10_000
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	node, err := wire.OpenNode(ctx, wire.NodeConfig{Dir: t.TempDir(), DocumentCacheMB: 8})
	if err != nil {
		t.Fatalf("opening the node: %v", err)
	}
	t.Cleanup(func() {
		if err := node.Close(); err != nil {
			t.Errorf("closing the node: %v", err)
		}
	})
	if _, err := node.CreateDatabase(ctx, "app"); err != nil {
		t.Fatal(err)
	}
	for i := range buckets {
		if _, err := node.CreateBucket(ctx, "app", fmt.Sprintf("Idle%05d", i), wire.Field{Name: "Name", Type: "string"}, wire.Field{Name: "Feed", Type: "fifoStore"}); err != nil {
			t.Fatalf("creating bucket %d: %v", i, err)
		}
	}
	stats, on := node.DocumentCacheStats()
	if !on {
		t.Fatal("the node reports no document cache with a budget set")
	}
	if stats.Entries != 0 || stats.Bytes != 0 {
		t.Fatalf("%d idle buckets left %d entries and %d charged bytes in the cache, want none", buckets, stats.Entries, stats.Bytes)
	}
	if stats.Budget != 8<<20 {
		t.Fatalf("budget %d, want %d", stats.Budget, 8<<20)
	}
	if _, off := (&wire.Node{}).DocumentCacheStats(); off {
		t.Fatal("a node with no cache reports one")
	}
}

// TestDocumentCacheStartNotice: the start-up warning fires when twice the budget plus the two
// Badger caches pass half the memory limit, names the numbers and the fix, and stays silent
// when the cache is off, the limit is unknown or the sum fits.
func TestDocumentCacheStartNotice(t *testing.T) {
	const gib = int64(1) << 30
	host := func(bytes int64) func() (memoryLimit, error) {
		return func() (memoryLimit, error) { return memoryLimit{bytes: bytes}, nil }
	}
	unreadable := func() (memoryLimit, error) { return memoryLimit{}, errors.New("no limit") }
	cases := []struct {
		name      string
		budgetMB  int
		limit     func() (memoryLimit, error)
		wantFires bool
	}{
		{"off", 0, host(gib), false},
		{"fits", 64, host(gib), false},
		{"2 x budget plus the caches pass half the limit", 256, host(gib), true},
		{"an unreadable limit is not guessed at", 4096, unreadable, false},
	}
	for _, tc := range cases {
		notice := documentCacheNotice(tc.budgetMB, 128, 64, tc.limit)
		if fires := notice != ""; fires != tc.wantFires {
			t.Errorf("%s: notice %q, want fires=%v", tc.name, notice, tc.wantFires)
		}
		if tc.wantFires && (!strings.Contains(notice, "storage.document_cache_mb") || !strings.Contains(notice, "704")) {
			t.Errorf("%s: notice %q names neither the key nor the 704 MB it adds up to", tc.name, notice)
		}
	}
}

// TestAServerServesTheDocumentCacheSeriesOnlyWhenTheCacheIsOn: a started server with a budget
// serves the nine series from /metrics, one each and no label; one without a budget serves none.
func TestAServerServesTheDocumentCacheSeriesOnlyWhenTheCacheIsOn(t *testing.T) {
	on, _ := newTCPEnabledServer(t, func(cfg *config.Config) { cfg.Storage.DocumentCacheMB = 8 })
	served := servedMetrics(t, on.core)
	for name := range documentCacheSeriesNames {
		series := served[name]
		if len(series) != 1 || len(series[0].GetLabel()) != 0 {
			t.Errorf("%s: /metrics serves %d series, want exactly one with no label", name, len(series))
		}
	}
	if got := served["hoarddb_document_cache_budget_bytes"]; len(got) == 1 && got[0].GetGauge().GetValue() != 8<<20 {
		t.Errorf("budget series reads %v, want %d", got[0].GetGauge().GetValue(), 8<<20)
	}
	off, _ := newTCPEnabledServer(t, nil)
	for name := range servedMetrics(t, off.core) {
		if strings.HasPrefix(name, "hoarddb_document_cache_") {
			t.Errorf("a server with no document cache serves %s", name)
		}
	}
}
