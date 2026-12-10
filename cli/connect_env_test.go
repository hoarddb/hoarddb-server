package cli

import (
	"strings"
	"testing"
)

// TestAClientWithAnOldModeSettingIsToldTheSettingAndTheFix: a client whose environment still
// selects the server's earlier replicated mode is refused with the setting named and the ring
// fix: the server refuses it, so connecting would fail later with a worse message. Every node is
// a cluster member by default, so a replication factor above one is refused by the ring's own
// check, where the fix is to unset it, and a seed list selects the old mode only on a node whose
// cluster is turned off. Break: load the config for a client without its refusals.
func TestAClientWithAnOldModeSettingIsToldTheSettingAndTheFix(t *testing.T) {
	cases := []struct {
		header string
		env    map[string]string
		want   []string
	}{
		{
			header: "a replication factor above one",
			env:    map[string]string{"HOARDDB_REPLICATION_FACTOR": "3"},
			want: []string{
				"HOARDDB_REPLICATION_FACTOR=3",
				"create database <name> { replication_factor: 3 }",
				"unset HOARDDB_REPLICATION_FACTOR",
			},
		},
		{
			header: "the cluster turned off",
			env:    map[string]string{"HOARDDB_CLUSTER_ENABLED": "false"},
			want:   []string{"cluster.enabled is false", "Every node is a member"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.header, func(t *testing.T) {
			// config.Load reads the process environment, so the setting goes there.
			for name, value := range tc.env {
				t.Setenv(name, value)
			}
			_, err := resolveConnection(ConnectSpec{
				Address: "127.0.0.1:7433",
				Getenv:  func(string) string { return "" },
			})
			if err == nil {
				t.Fatalf("resolveConnection connected with %v set, which the server this client talks to refuses", tc.env)
			}
			for _, want := range tc.want {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("refusal %q does not contain %q", err, want)
				}
			}
		})
	}
}

// TestAClientConnectsWithASeedListOnAClusterNode: every node is a cluster member by default, so a
// seed list is how a node joins, not an old-mode setting: a client reading that environment
// connects instead of being refused. Break: refuse a seed list while the cluster is on.
func TestAClientConnectsWithASeedListOnAClusterNode(t *testing.T) {
	t.Setenv("HOARDDB_SEED_NODES", "node-b@127.0.0.1:4433")
	if _, err := resolveConnection(ConnectSpec{
		Address: "127.0.0.1:7433",
		Getenv:  func(string) string { return "" },
	}); err != nil {
		t.Fatalf("resolveConnection refused a seed list on a cluster node: %v", err)
	}
}
