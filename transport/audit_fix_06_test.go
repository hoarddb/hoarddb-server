package transport

import (
	"testing"
	"time"
)

// TestAuditFix06LoginsSentTogetherDoubleTheirDelay: attempts admitted while others from the same
// address are still in flight count those attempts, so the delay doubles across a burst the same
// way it does across attempts sent one after another.
func TestAuditFix06LoginsSentTogetherDoubleTheirDelay(t *testing.T) {
	limiter := newAuthAttemptLimiter(20)
	// One failure is on the ledger: a burst with no failure at all is not delayed, so a pool
	// opening many correct logins at once is not slowed.
	now := time.Now()
	rec := &ipFailureRecord{count: 1, lastFailure: now}
	var delays []time.Duration
	for range 8 {
		admission, full := limiter.judge(rec, now)
		if full || admission.refused {
			t.Fatalf("attempt %d was not admitted: %+v full=%v", len(delays), admission, full)
		}
		delays = append(delays, admission.delay)
	}
	want := map[int]time.Duration{3: 0, 4: authDelayBase, 5: 2 * authDelayBase, 6: 4 * authDelayBase}
	for index, delay := range want {
		if delays[index] != delay {
			t.Errorf("attempt %d of a burst waits %v, want %v (all delays %v)", index, delays[index], delay, delays)
		}
	}
}
