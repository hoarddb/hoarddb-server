package wire

import (
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// TestAFencedPairIsNeverQuiet pins condition 1 of pairQuiet (BUG-0829): a pair that carries
// a fence flag holds the log whatever its appended position says. TestTheCapNeverCutsAnUnappliedRecord cannot
// show it, because a failed apply also puts the appended position above the applied one (condition 2 holds the
// log on that path); the paths with no appended position (a boot replay not done, a replay the pair still
// needs) are the ones condition 1 holds alone. [BREAK: drop condition 1 of pairQuiet]
func TestAFencedPairIsNeverQuiet(t *testing.T) {
	applied := cluster.Position{Epoch: 1, Seq: 5}
	for _, tc := range []struct {
		name string
		pair cluster.Pair
		want bool
	}{
		{"no flag, nothing appended", cluster.Pair{AppliedPos: applied}, true},
		{"no flag, appended at the applied position", cluster.Pair{AppliedPos: applied, AppendedEpoch: 1, AppendedSeq: 5}, true},
		{"no flag, appended above the applied position", cluster.Pair{AppliedPos: applied, AppendedEpoch: 1, AppendedSeq: 6}, false},
		{"replay needed, nothing appended", cluster.Pair{AppliedPos: applied, Flags: flagReplayNeeded}, false},
		{"boot replay, nothing appended", cluster.Pair{AppliedPos: applied, Flags: flagBootReplay}, false},
		{"first apply failed, nothing appended", cluster.Pair{Flags: flagFirstApplyFailed}, false},
	} {
		if got := pairQuiet(&tc.pair); got != tc.want {
			t.Errorf("%s: pairQuiet is %v, want %v", tc.name, got, tc.want)
		}
	}
}
