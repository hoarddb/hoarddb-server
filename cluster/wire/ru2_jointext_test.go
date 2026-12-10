package wire

import (
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// TestTheJoinRefusalNamesTheAppliedVersionNotTheLeadersWrites (note backlog m1): the text says "this
// cluster runs version <V>" from the version the leader applied, not from the Writes of its range,
// which is Min when the leader holds a version below it. Against: reading Leader.Writes.
func TestTheJoinRefusalNamesTheAppliedVersionNotTheLeadersWrites(t *testing.T) {
	err := joinRangeText(joinRefusal{ID: "n4", Addr: "n4-host:7000", Build: "1.5.0", Joiner: cluster.StateRange{Min: 5, Max: 6, Writes: 5},
		Leader: cluster.StateRange{Min: 2, Max: 3, Writes: 2}, Version: 1})
	if got := knownMessage(t, err); !strings.Contains(got, "and this cluster runs version 1") || !strings.Contains(got, "state_range includes 1 ") {
		t.Errorf("the text does not name version 1:\n%s", got)
	}
}
