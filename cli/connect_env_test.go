package cli

import (
	"strings"
	"testing"
)

// A client whose environment still selects the server's earlier replicated mode is refused with
// the setting named and the ring fix: the server refuses it, so connecting would fail later with a
// worse message. Break: load the config for a client without its refusals.
func TestAClientWithAnOldModeSettingIsToldTheSettingAndTheFix(t *testing.T) {
	cases := []struct {
		env   string
		value string
		want  []string
	}{
		{
			env:   "HOARDDB_REPLICATION_FACTOR",
			value: "3",
			want:  []string{"HOARDDB_REPLICATION_FACTOR=3", "HOARDDB_CLUSTER_ENABLED=true"},
		},
		{
			env:   "HOARDDB_SEED_NODES",
			value: "node-b@127.0.0.1:4433",
			want:  []string{"HOARDDB_SEED_NODES", "HOARDDB_CLUSTER_ENABLED=true"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.env, func(t *testing.T) {
			// config.Load reads the process environment, so the setting goes there.
			t.Setenv(tc.env, tc.value)
			_, err := resolveConnection(ConnectSpec{
				Address: "127.0.0.1:7433",
				Getenv:  func(string) string { return "" },
			})
			if err == nil {
				t.Fatalf("resolveConnection connected with %s set, which the server this client talks to refuses", tc.env)
			}
			for _, want := range tc.want {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("refusal %q does not contain %q", err, want)
				}
			}
		})
	}
}
