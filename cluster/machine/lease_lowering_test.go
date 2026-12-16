package machine

import (
	"testing"
	"time"
)

// The lease rows of the tick-gap rule: a renewer sleeps the heartbeat it
// read at its round's start, so a node that applies one or more lowerings of heartbeat_ms during
// that sleep ticks next up to one old heartbeat later. The tick gap is judged against three of the
// larger of the previous tick's heartbeat and the one now in force.

// lowered is cfg3 with heartbeat_ms lowered to hb.
func lowered(hb time.Duration) LeaseConfig {
	cfg := cfg3
	cfg.Heartbeat = hb
	return cfg
}

// tickThenOwnRound is a leader that ticked at base+1000 ms under a 100 ms heartbeat and renewed
// its lease with its own quorum round, 2 ms later.
func tickThenOwnRound(t *testing.T) LeaseState {
	t.Helper()
	s := LeaseState{Term: 3}
	at := base + 1000*leaseMillisecond
	mustApply(t, &s, tickAt(at), cfg3)
	if d := mustApply(t, &s, ownOK(at+2*leaseMillisecond, 2*leaseMillisecond), cfg3); !d.Valid {
		t.Fatalf("own round: %+v, want valid", d)
	}
	return s
}

// TestATickAfterTwoLoweringsInOneSleepKeepsTheLease: 100 to 50 to 25 inside one 100 ms sleep puts
// the next tick about 100 ms after the last, against a 75 ms limit if only the new heartbeat
// counted. The previous tick's heartbeat is the one the renewer slept on.
func TestATickAfterTwoLoweringsInOneSleepKeepsTheLease(t *testing.T) {
	s := tickThenOwnRound(t)
	d := mustApply(t, &s, tickAt(base+1102*leaseMillisecond), lowered(25*leaseMillisecond))
	if !d.Valid || d.StepDown || d.Cause != LapseNone || !s.Held {
		t.Errorf("a tick 102 ms after the last, heartbeat lowered 100 to 50 to 25 in between: %+v held=%v, want valid with cause none", d, s.Held)
	}
}

// TestATickGapStillVoidsPastThreeOfTheLargerHeartbeat is the guard: the max rule is never looser
// than the heartbeat in force before the lowering, three of which are 300 ms.
func TestATickGapStillVoidsPastThreeOfTheLargerHeartbeat(t *testing.T) {
	s := tickThenOwnRound(t)
	d := mustApply(t, &s, tickAt(base+1310*leaseMillisecond), lowered(25*leaseMillisecond))
	if d.Valid || !d.StepDown || d.Cause != LapseTickGap || s.Held {
		t.Errorf("a tick 310 ms after the last, heartbeat lowered 100 to 25 in between: %+v held=%v, want a tick_gap step-down", d, s.Held)
	}
}
