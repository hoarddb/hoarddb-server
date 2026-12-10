package cluster

import (
	"strings"
	"testing"

	"github.com/hashicorp/go-hclog"
)

// TestAHeldAcceptorNamesItsAppliedVersionNotItsMin (note backlog m1): a node held at version 1 that
// runs 2 to 3 advertises Writes 2, its Min, so a refusal text that read the cluster's version from
// Writes would say "this cluster runs version 2" about a cluster that still runs 1. The WARN it logs
// when it refuses the leader (which writes 1, below its Min) names the version it applied. Against:
// stateRangeRefusalAt reading the version from the declared range's Writes.
func TestAHeldAcceptorNamesItsAppliedVersionNotItsMin(t *testing.T) {
	leader := cvReopened(t, t.TempDir(), 3, func(cfg *RaftConfig) { cfg.StateRange = &StateRange{Min: 1, Max: 3, Writes: 1} })
	dir, addr := ru2Joined(t, leader, *cvRange(1, 2), true)
	logs := &lockedLog{}
	cfg := quickRaft(t, dir, "n2")
	cfg.Logger = hclog.New(&hclog.LoggerOptions{Name: "raft", Level: hclog.Warn, Output: logs})
	if err := cfg.Listener.Close(); err != nil {
		t.Fatal(err)
	}
	cfg.Listener, cfg.Bootstrap, cfg.StateRange = ru2Relisten(t, addr), false, &StateRange{Min: 2, Max: 3, Writes: 3}
	held := openOrFail(t, cfg)
	waitFor(t, func() bool { _, refused := ru2Refused(held, "n1"); return refused })
	waitFor(t, func() bool { return strings.Contains(logs.String(), "refused ") })

	if held.ClusterVersion() != 1 || held.Range().Writes != 2 {
		t.Fatalf("SCENARIO NOT REACHED: version %d, advertised %+v, want version 1 advertising Writes 2", held.ClusterVersion(), held.Range())
	}
	if text := logs.String(); !strings.Contains(text, "and this cluster runs version 1 ") || strings.Contains(text, "this cluster runs version 2") {
		t.Errorf("the held node's refusal does not name its applied version 1:\n%s", text)
	}
}
