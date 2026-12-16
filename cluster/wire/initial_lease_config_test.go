package wire

import (
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/control"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
)

// TestTheInitialLeaseConfigBeforeTheFirstNoteState is what a process does with its lease before the
// supervisor's first noteState, while it runs on initialLeaseConfig (alter-cluster-a0a-build.md step
// 6, BUG-1162). The initial settings say the configuration is not known yet (Members 0), not that
// the cluster has one member:
//   - a renewal round on them renews nothing, for a leader or a follower;
//   - a serve check on them is refused LEASE_LAPSED, so a restarted copy answers no Local read before
//     it has noted its committed settings.
func TestTheInitialLeaseConfigBeforeTheFirstNoteState(t *testing.T) {
	initial := initialLeaseConfig()
	if initial != (machine.LeaseConfig{}) {
		t.Fatalf("the initial lease settings are %+v, want the zero LeaseConfig: Members 0, not known yet", initial)
	}
	for _, role := range []struct {
		name   string
		leader bool
	}{{"leader", true}, {"follower", false}} {
		t.Run(role.name+" renews nothing", func(t *testing.T) {
			s := newStampedRound(role.leader, 100*time.Millisecond)
			s.cfg = initial
			s.r.applied = func() leaseApplied { return leaseApplied{StateSeq: 7, SelfServing: true, OwnChangeSeq: 7} }
			var renewals []LeaseRenewal
			s.r.renewed = func(renewal LeaseRenewal) { renewals = append(renewals, renewal) }
			s.run(10 * time.Millisecond)
			if len(renewals) > 0 {
				t.Fatalf("a round on the initial settings renewed the lease: %+v", renewals)
			}
		})
	}
	t.Run("a serve check is refused", func(t *testing.T) {
		ctrl, err := control.New(control.Config{
			SelfID: "a", StepDown: 2 * time.Second, Term: func() uint64 { return 3 },
			TermBarrierApplied: func() bool { return true },
			Lowering:           func() (int64, int64) { return 0, 0 },
			Members:            func() []string { return []string{"a"} },
			Addr:               func(string) (string, bool) { return "", false },
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := ctrl.Close(); err != nil {
				t.Errorf("closing the control: %v", err)
			}
		})
		lease := &controlLease{ctrl: ctrl, clock: &scriptClock{now: time.Second}, cfg: initialLeaseConfig}
		decision := lease.Serve(machine.ServeCheck{At: time.Second, CommittedEpoch: 5})
		if decision.Valid || decision.Refusal != cluster.CodeLeaseLapsed {
			t.Fatalf("a serve check on the initial settings: %+v, want refused LEASE_LAPSED: a process serves nothing under a lease before its first noteState (BUG-1162)", decision)
		}
	})
}
