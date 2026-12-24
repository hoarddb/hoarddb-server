package wire

import (
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster/machine"
)

// TestQuorumAgeAfterTwoLoweringsInOneSleepStaysConfirmed is the quorum-age max: a round confirmed
// under a 200 ms heartbeat, then 200 to 100 to 50 applied while the renewer sleeps its 200 ms.
// Judged on the new heartbeat alone the age bound is 250 ms, and a round that takes longer than
// the 50 ms left after that sleep makes every member answer NO_QUORUM. With the max, the bound is
// five of the heartbeat the round was confirmed under.
func TestQuorumAgeAfterTwoLoweringsInOneSleepStaysConfirmed(t *testing.T) {
	for _, role := range []struct {
		name   string
		leader bool
	}{{"leader", true}, {"follower", false}} {
		t.Run(role.name, func(t *testing.T) {
			s := newStampedRound(role.leader, 200*time.Millisecond)
			current := s.cfg
			s.lease.cfg = func() machine.LeaseConfig { return current }
			s.r.config = func() machine.LeaseConfig { return current }
			start := s.r.round(t.Context(), current)
			for _, hb := range []time.Duration{100 * time.Millisecond, 50 * time.Millisecond} {
				current.Heartbeat = hb
			}
			s.clock.advance(start + 300*time.Millisecond - s.clock.BootNow())
			if s.lease.QuorumLost() {
				age, bound, _ := s.lease.QuorumAge()
				t.Fatalf("300 ms after a round confirmed under a 200 ms heartbeat, heartbeat now 50 ms: QuorumLost with age %v, bound %v; want the 1000 ms bound of the round's heartbeat", age, bound)
			}
			if _, bound, _ := s.lease.QuorumAge(); bound != 1000*time.Millisecond {
				t.Errorf("QuorumAge bound %v, want 1000 ms, the bound QuorumLost used", bound)
			}

			// Guard: past five of the larger heartbeat with no round, the quorum is lost.
			s.clock.advance(start + 1050*time.Millisecond - s.clock.BootNow())
			if !s.lease.QuorumLost() {
				age, bound, _ := s.lease.QuorumAge()
				t.Errorf("1050 ms with no round: QuorumLost false (age %v, bound %v), want lost past 1000 ms", age, bound)
			}
		})
	}
}
