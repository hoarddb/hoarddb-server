package config

import (
	"os"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/internal/repofile"
)

// TestOperatorPagesKeepTheirCorrections gates the pages an operator reads: for
// settings, limits, metrics, durability and limitations. Each check holds one
// correction, so a later edit that drops it fails here instead of drifting back.
func TestOperatorPagesKeepTheirCorrections(t *testing.T) {
	read := func(name string) string {
		t.Helper()
		path, err := repofile.Find("docs/user/" + name)
		if err != nil {
			t.Fatalf("locating docs/user/%s: %v", name, err)
		}
		body, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("reading %s: %v", path, err)
		}
		return string(body)
	}
	contains := func(page, text, want string) {
		t.Helper()
		if !strings.Contains(page, want) {
			t.Errorf("%s does not contain %q", text, want)
		}
	}
	// absent compares with whitespace collapsed, so a phrase wrapped across
	// lines is still caught.
	normalize := func(s string) string { return strings.Join(strings.Fields(s), " ") }
	absent := func(page, text, bad string) {
		t.Helper()
		if strings.Contains(normalize(page), normalize(bad)) {
			t.Errorf("%s still contains %q", text, bad)
		}
	}

	configuration := read("configuration.md")
	contains(configuration, "configuration.md", "HOARDDB_MEMORY_CAP_MB")
	contains(configuration, "configuration.md", "HOARDDB_CLUSTER_RAFT_HEARTBEAT_MS")
	contains(configuration, "configuration.md", "HOARDDB_CLUSTER_RAFT_ELECTION_MS")
	contains(configuration, "configuration.md", "HOARDDB_CLUSTER_RAFT_LEADER_LEASE_MS")
	contains(configuration, "configuration.md", "HOARDDB_TCP_PIPELINE_FRAMES")
	contains(configuration, "configuration.md", "HOARDDB_TCP_MAX_CONNS_PER_IP")
	absent(configuration, "configuration.md", "a database's copies cannot be raised afterwards")
	contains(configuration, "configuration.md", "alter database")
	contains(configuration, "configuration.md", "is retired")
	contains(configuration, "configuration.md", "`leave` and `remove-node` are not shell statements yet")
	absent(configuration, "configuration.md", "The five ring series")
	for _, series := range []string{
		"hoarddb_ring_wal_buffered_flushes_total",
		"hoarddb_ring_wal_buffered_flush_failures_total",
		"hoarddb_ring_wal_buffered_capped_writes_total",
		"hoarddb_ring_wal_buffered_barrier_fsyncs_total",
		"hoarddb_ring_wal_buffered_unsynced_seconds",
		"hoarddb_ring_store_many_ops_total",
		"hoarddb_ring_store_many_elements_total",
	} {
		contains(configuration, "configuration.md", series)
	}
	absent(configuration, "configuration.md", "with `HOARDDB_METRICS_ENABLED=true`")
	absent(configuration, "configuration.md", "Node node1 joined hash ring")
	absent(configuration, "configuration.md", "Replication lag > 5s on node2")
	contains(configuration, "configuration.md", "create database, create/alter/drop bucket")
	absent(configuration, "configuration.md", "The official Docker image")
	absent(configuration, "configuration.md", "`hoardDB status`")
	absent(configuration, "configuration.md", "which keeps no log")
	absent(configuration, "configuration.md", "Two logs read this one setting")
	absent(configuration, "configuration.md", "no effect here: this node keeps no node-to-node")
	absent(configuration, "configuration.md", "A document in a bucket with a TTL index can be read")
	absent(configuration, "configuration.md", "Clients trust a server by its fingerprint, pinned on first connect")
	absent(configuration, "configuration.md", "applied all-or-nothing")
	absent(configuration, "configuration.md", "133 MB on the measuring host") // measured memory figure
	absent(configuration, "configuration.md", "0.72 GB")                      // measured memory figure
	absent(configuration, "configuration.md", "6.8 GB")                       // measured memory figure
	absent(configuration, "configuration.md", "3.7 GB")                       // measured memory figure

	limits := read("limits.md")
	contains(limits, "limits.md", "HOARDDB_MEMORY_CAP_MB")
	absent(limits, "limits.md", "Largest atomic batch (15%)")
	absent(limits, "limits.md", "about 460 MB")
	absent(limits, "limits.md", "about 725 MB")
	absent(limits, "limits.md", "about 1.25 GB")
	absent(limits, "limits.md", "about 200 MB plus 8.2 MB")
	absent(limits, "limits.md", "about 3.9 GB")
	contains(limits, "limits.md", "about 4.8 MiB")

	monitoring := read("monitoring.md")
	for _, series := range []string{
		"hoarddb_ring_wal_buffered_flushes_total",
		"hoarddb_ring_wal_buffered_flush_failures_total",
		"hoarddb_ring_wal_buffered_capped_writes_total",
		"hoarddb_ring_wal_buffered_barrier_fsyncs_total",
		"hoarddb_ring_wal_buffered_unsynced_seconds",
		"hoarddb_ring_store_many_ops_total",
		"hoarddb_ring_store_many_elements_total",
	} {
		contains(monitoring, "monitoring.md", series)
	}
	contains(monitoring, "monitoring.md", "## What is not measured")
	contains(monitoring, "monitoring.md", "TLS handshakes")
	contains(monitoring, "monitoring.md", "refuses every write to this node")
	absent(monitoring, "monitoring.md", "refuses writes to them until it restarts")

	durability := read("durability.md")
	contains(durability, "durability.md", "# Durability: buffered and memory databases")                                 // checks the title names buffered and memory databases
	contains(durability, "durability.md", "loses them on a restart")                                                     // checks the page says buffered databases lose data on a restart
	contains(durability, "durability.md", "[h]oardDB> create database cache { replication_factor: 1, storage: memory }") // checks the page gives the create command for a one-copy memory database
	contains(durability, "durability.md", "Storage:                  memory")                                            // checks the describe output shows storage set to memory
	contains(durability, "durability.md", "Memory store (this node)")                                                    // checks the describe output names the memory store on this node
	contains(durability, "durability.md", "recreates it in memory")                                                      // checks the page says restore recreates a memory database in memory
	contains(durability, "durability.md", "cannot add a data node")                                                      // checks the page says a cluster with a memory database cannot add a data node
	absent(durability, "durability.md", "Durability  durable")                                                           // checks the misaligned durability row is absent
	contains(durability, "durability.md", "Durability:         durable")                                                 // checks the aligned durability row is present

	limitations := read("limitations.md")
	contains(limitations, "limitations.md", "A memory database lives only in its node's memory")
	contains(limitations, "limitations.md", "reconcile pass")

	defaults := read("defaults.md")
	contains(defaults, "defaults.md", "`leave` and `remove-node` are not shell statements yet")
}
