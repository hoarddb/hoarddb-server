package config

import (
	"strings"
	"testing"
)

// TestSeedlessClusterNodeMayDefaultItsNodeID (A1a-2): a node that lists no remote seed founds a
// cluster of one, so the hostname is a good enough id. A remote seed keeps the old refusal, and a
// seed that names this node's own address is not remote.
func TestSeedlessClusterNodeMayDefaultItsNodeID(t *testing.T) {
	clearClusterModeEnv(t)
	t.Setenv("HOARDDB_NODE_ID", "")
	t.Setenv("HOARDDB_SEED_NODES", "")
	cases := []struct {
		name    string
		body    string
		wantErr string
	}{
		{name: "no seeds", body: "cluster:\n  enabled: true\n"},
		{
			name:    "one remote seed",
			body:    "server:\n  listen: \"192.0.2.1:4433\"\ncluster:\n  enabled: true\nhash_ring:\n  seed_nodes: [\"192.0.2.9:4433\"]\n",
			wantErr: "server.node_id is not set",
		},
		{
			name: "a seed naming this node",
			body: "cluster:\n  enabled: true\nhash_ring:\n  seed_nodes: [\"127.0.0.1:4433\"]\n",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg, err := Load(writeYAML(t, tc.body))
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("Load = %v, want no error", err)
				}
				if !cfg.Server.NodeIDDefaulted {
					t.Errorf("NodeIDDefaulted = false, want true: the id came from the hostname")
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Errorf("Load = %v, want an error containing %q", err, tc.wantErr)
			}
		})
	}
}

// TestSeedlessWildcardListenNeedsNoAdvertise (A1a-3): a wildcard listener with no seeds loads,
// because the node dials nobody; with a remote seed the advertise address is still required.
func TestSeedlessWildcardListenNeedsNoAdvertise(t *testing.T) {
	clearClusterModeEnv(t)
	t.Setenv("HOARDDB_SEED_NODES", "")
	loads := "server:\n  node_id: node-a\n  listen: \"0.0.0.0:4433\"\ncluster:\n  enabled: true\n"
	if _, err := Load(writeYAML(t, loads)); err != nil {
		t.Errorf("seedless wildcard listen: Load = %v, want no error", err)
	}
	refused := loads + "hash_ring:\n  seed_nodes: [\"node-b@192.0.2.9:4433\"]\n"
	_, err := Load(writeYAML(t, refused))
	if err == nil || !strings.Contains(err.Error(), "HOARDDB_CLUSTER_ADVERTISE") {
		t.Errorf("wildcard listen with a remote seed: Load = %v, want a refusal naming HOARDDB_CLUSTER_ADVERTISE", err)
	}
}

// TestAdvertiseOnARoutableAddressNeedsAListenerThere (A1a-5): an advertised address that only a
// loopback listener serves would tell peers to dial a socket nobody can reach.
func TestAdvertiseOnARoutableAddressNeedsAListenerThere(t *testing.T) {
	clearClusterModeEnv(t)
	t.Setenv("HOARDDB_NODE_ID", "")
	t.Setenv("HOARDDB_SEED_NODES", "")
	refused := "server:\n  node_id: node-a\ncluster:\n  enabled: true\n  advertise: \"192.0.2.1:4433\"\n"
	_, err := Load(writeYAML(t, refused))
	want := "cluster.advertise is 192.0.2.1:4433 but the peer listener binds 127.0.0.1:4433, which only this machine can reach: " +
		"peers would be told an address nobody can connect to. " +
		"Set HOARDDB_LISTEN=192.0.2.1:4433 (or 0.0.0.0:4433), then restart."
	if err == nil || !strings.Contains(err.Error(), want) {
		t.Errorf("loopback listener, routable advertise: Load = %v\nwant it to contain %q", err, want)
	}
	loads := "server:\n  node_id: node-a\n  listen: \"0.0.0.0:4433\"\ncluster:\n  enabled: true\n  advertise: \"192.0.2.1:4433\"\n"
	if _, err := Load(writeYAML(t, loads)); err != nil {
		t.Errorf("wildcard listener, routable advertise: Load = %v, want no error", err)
	}
}
