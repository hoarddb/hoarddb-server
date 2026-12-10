package config

import (
	"strings"
	"testing"
)

// TestUnknownConfiguredWriteConcernFailsLoad guards the node
// default: HOARDDB_WRITE_CONCERN (or write_concern in the YAML) with a typo was
// read as `one`, silently overriding the majority default of a replicated node.
func TestUnknownConfiguredWriteConcernFailsLoad(t *testing.T) {
	cfg := clusterConfig(t, "127.0.0.1:4433", "127.0.0.1:4434")
	cfg.Server.WriteConcern = "majorty"
	err := cfg.Validate()
	if err == nil {
		t.Fatal("Validate accepted write concern \"majorty\"")
	}
	for _, want := range []string{"HOARDDB_WRITE_CONCERN", "majorty", "majority", "all", "one"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not mention %q", err, want)
		}
	}
}

// TestKnownConfiguredWriteConcernsLoad keeps the accepted spellings accepted.
func TestKnownConfiguredWriteConcernsLoad(t *testing.T) {
	for _, accepted := range []string{"", "1", "one", "majority", "ALL", "all_nodes"} {
		cfg := clusterConfig(t, "127.0.0.1:4433", "127.0.0.1:4434")
		cfg.Server.WriteConcern = accepted
		if err := cfg.Validate(); err != nil {
			t.Errorf("write concern %q refused: %v", accepted, err)
		}
	}
}

// TestRingModeAndOneNodeAreNotRefusedAsTheOldMode: cluster.enabled with a factor and seeds is the
// ring, and a plain node is one node; neither is the old mode. Break: refuse on the factor alone.
func TestRingModeAndOneNodeAreNotRefusedAsTheOldMode(t *testing.T) {
	cfg := DefaultConfig()
	if err := cfg.Validate(); err != nil {
		t.Errorf("a default config was refused: %v", err)
	}
	cfg.Cluster.Enabled = true
	cfg.HashRing.SeedNodes = []string{"node1@127.0.0.1:4433"}
	if err := cfg.Validate(); err != nil {
		t.Errorf("a ring config was refused: %v", err)
	}
}

// TestARingNodeWithAReplicationFactorAboveOneRefusesAndGivesThePerDatabaseForm: in ring mode the
// factor is a database option, so HOARDDB_REPLICATION_FACTOR above 1 used to be ignored and the
// operator got one copy. It is refused, naming the variable and value and the statement; unset
// or 1 starts. Break: drop the cluster.enabled case from refuseOldReplicatedMode.
func TestARingNodeWithAReplicationFactorAboveOneRefusesAndGivesThePerDatabaseForm(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Cluster.Enabled = true
	cfg.Server.ReplicationFactor = 3
	err := cfg.Validate()
	if err == nil {
		t.Fatal("a ring node with a replication factor of 3 was not refused")
	}
	for _, want := range []string{"HOARDDB_REPLICATION_FACTOR=3", "create database <name> { replication_factor: 3 }", "unset HOARDDB_REPLICATION_FACTOR"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("refusal %q does not contain %q", err, want)
		}
	}
	for _, ok := range []int{0, 1} {
		cfg.Server.ReplicationFactor = ok
		if err := cfg.Validate(); err != nil {
			t.Errorf("a ring node with factor %d was refused: %v", ok, err)
		}
	}
}

// TestLoadRefusesARingNodeFactor: the refusal fires in Load, so a client that loads the server's
// configuration is told the same thing the server would say, rather than connecting to a server
// that refuses to start.
func TestLoadRefusesARingNodeFactor(t *testing.T) {
	t.Setenv("HOARDDB_CLUSTER_ENABLED", "true")
	t.Setenv("HOARDDB_NODE_ID", "node-a")
	t.Setenv("HOARDDB_REPLICATION_FACTOR", "3")
	if _, err := Load(""); err == nil {
		t.Error("Load accepted a ring node with a replication factor of 3")
	}
}
