package server

import (
	"testing"
	"time"
)

// What `describe bucket` says of a bucket's copies (bucket-replication-rev8-spec
// §12.2; the G4 to G7 build doc step 10): the owner's counts, however far the
// node the client asked is from the owner.

// TestThePendingCopyLineNamesTheOutcome pins the line's four facts: since when
// the record stands, the last attempt and why it did not land, and the next
// retry; and the shorter line before the first attempt.
func TestThePendingCopyLineNamesTheOutcome(t *testing.T) {
	since := time.Date(2026, 10, 20, 9, 0, 0, 0, time.UTC)
	attempt := since.Add(2 * time.Hour)
	cases := []struct {
		name    string
		outcome pendingCopyOutcome
		want    string
	}{
		{"after an attempt", pendingCopyOutcome{since: since, lastAttempt: attempt, nextRetry: attempt.Add(30 * time.Second), reason: "refused for this node's disk"},
			"pending copy here: since 2026-10-20T09:00:00Z, last attempt 2026-10-20T11:00:00Z: refused for this node's disk, next retry 2026-10-20T11:00:30Z"},
		{"before the first attempt", pendingCopyOutcome{since: since, nextRetry: since},
			"pending copy here: since 2026-10-20T09:00:00Z, not tried yet, next retry 2026-10-20T09:00:00Z"},
	}
	for _, tc := range cases {
		if got := pendingCopyLine(tc.outcome); got != tc.want {
			t.Errorf("%s: the line is %q, want %q", tc.name, got, tc.want)
		}
	}
}
