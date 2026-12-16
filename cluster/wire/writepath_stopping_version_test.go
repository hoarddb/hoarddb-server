package wire

import (
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
)

// TestADrainingNodeNamesSTOPPINGOnlyFromTheVersionThatCarriesIt: STOPPING (0x2C) is a code v1.3.0 does
// not know, and a member still running v1.3.0 below the finalize downgrades or refuses a code it has
// not registered (rolling-upgrades contract R4). So below cluster version 8 a draining node refuses
// with UNAVAILABLE tagged not_applied, the code and tag v1.3.0 already carries for "this node orders
// no write now"; at version 8 it answers STOPPING. The refusal is the same at both versions in
// everything but the code: before the write takes effect, with the same words.
// [BREAK: stoppingRefusal does not read the cluster version].
func TestADrainingNodeNamesSTOPPINGOnlyFromTheVersionThatCarriesIt(t *testing.T) {
	for _, tc := range []struct {
		name    string
		version uint8
		want    cluster.Code
	}{
		{"one version below", 7, cluster.CodeUnavailable},
		{"a node that has applied no state", 0, cluster.CodeUnavailable},
		{"the version that carries it", 8, cluster.CodeStopping},
		{"a later version", 9, cluster.CodeStopping},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fx, slot := stoppingFixture(t, machine.ConcernOne)
			fx.w.cfg.ClusterVersion = func() uint8 { return tc.version }
			fx.mustWrite(slot, "before")
			positionBefore, loggedBefore := fx.pairs.Snapshot(slot, testDB).AppliedPos, len(fx.logged())
			queuedBefore := fx.repl.queuedCount()

			fx.w.BeginRefusing()
			_, err := fx.write(slot, "refused")
			if got := codeOf(t, err); got != tc.want {
				t.Fatalf("at cluster version %d a write while refusing answered %v, want %v", tc.version, got, tc.want)
			}
			if word, tagged := WriteOutcomeOf(err); !tagged || word != WriteNotApplied {
				t.Errorf("the refusal is tagged %q (tagged %v), want %q", word, tagged, WriteNotApplied)
			}
			for _, want := range []string{"n1 is stopping", "This attempt was not written", "same request id", "'nodes'", "stop_drain_ms"} {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("the refusal %q does not contain %q", err.Error(), want)
				}
			}
			// The drain's own guarantee does not depend on the code: nothing is ordered at either version.
			if got := fx.pairs.Snapshot(slot, testDB).AppliedPos; got != positionBefore {
				t.Errorf("the applied position moved from %s to %s", positionBefore, got)
			}
			if got := len(fx.logged()); got != loggedBefore {
				t.Errorf("the log grew from %d to %d entries", loggedBefore, got)
			}
			if got := fx.repl.queuedCount(); got != queuedBefore {
				t.Errorf("%d records were queued for the copies, want none new", got-queuedBefore)
			}
			if got := fx.w.Ordering(); got != 0 {
				t.Errorf("ordering is %d after the refusal, want 0", got)
			}
		})
	}
}
