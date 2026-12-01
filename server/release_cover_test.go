package server

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"
)

// Step 10b.7 (spec §20.8.7, R8-B, R8-G): a copy outside its bucket's set is
// released only when every member of the set covers it — the owner's answer
// alone is not enough.

// TestAReleaseWaitsForTheOwnersCopyToCoverIt (review m-3, R8-B): the cover
// test a holder outside the set applies to each member's answer, and the WARN
// it writes on a release that concedes entries. A copy is covered by one of
// its incarnation in its term at or past its position, or in a later term; the
// release over a later term opened from the copy's term below the copy's
// position names how many entries are given up, and over a term opened from a
// later term still says only "a copy of an older term". A copy of another
// incarnation never covers. Guard: no cover test — the copy is released over
// a member behind it and over another incarnation.
func TestAReleaseWaitsForTheOwnersCopyToCoverIt(t *testing.T) {
	own := ReplCopy{Holds: true, Incarnation: 7, Term: 4, Through: 20}
	cases := []struct {
		name        string
		member      ReplCopy
		covers      bool
		warnSays    string
		warnLacks   string
		warnsAtFull bool
	}{
		{name: "the copy's term, at its position", member: ReplCopy{Holds: true, Incarnation: 7, Term: 4, Through: 20}, covers: true},
		{name: "the copy's term, behind its position", member: ReplCopy{Holds: true, Incarnation: 7, Term: 4, Through: 15}},
		{name: "a later term opened from the copy's term below its position",
			member: ReplCopy{Holds: true, Incarnation: 7, Term: 6, Through: 3, BaseTerm: 4, BaseThrough: 15}, covers: true,
			warnSays: "held 5 entries its owner took the bucket over without", warnsAtFull: true},
		{name: "a later term opened from the copy's term at its position",
			member: ReplCopy{Holds: true, Incarnation: 7, Term: 6, Through: 3, BaseTerm: 4, BaseThrough: 20}, covers: true},
		{name: "a later term opened from a later term still",
			member: ReplCopy{Holds: true, Incarnation: 7, Term: 6, Through: 3, BaseTerm: 5, BaseThrough: 9}, covers: true,
			warnSays: "of an older term than its owner's", warnLacks: "entries its owner took", warnsAtFull: true},
		{name: "a later term opened from a term below the copy's (BUG-0475)",
			member: ReplCopy{Holds: true, Incarnation: 7, Term: 6, Through: 3, BaseTerm: 3, BaseThrough: 9}, covers: true,
			warnSays: "at least 20 entries", warnLacks: "held 20 entries", warnsAtFull: true},
		{name: "another incarnation in a later term",
			member: ReplCopy{Holds: true, Incarnation: 8, Term: 6, Through: 3, BaseTerm: 4, BaseThrough: 20}},
		{name: "another incarnation in the copy's term, ahead of it",
			member: ReplCopy{Holds: true, Incarnation: 8, Term: 4, Through: 30}},
		{name: "no copy", member: ReplCopy{}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := coversForRelease(tc.member, own); got != tc.covers {
				t.Fatalf("a member at (incarnation %d, term %d, through %d, base %d/%d) covers a copy at (7, 4, 20): %v, want %v",
					tc.member.Incarnation, tc.member.Term, tc.member.Through, tc.member.BaseTerm, tc.member.BaseThrough, got, tc.covers)
			}
			if !tc.covers {
				return
			}
			var logs bytes.Buffer
			c := &Cluster{logger: slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelWarn}))}
			c.noteConcession(testDatabase, "b", own, tc.member)
			written := logs.String()
			if !tc.warnsAtFull {
				if written != "" {
					t.Errorf("a release that concedes nothing wrote: %s", written)
				}
				return
			}
			if !strings.Contains(written, tc.warnSays) {
				t.Errorf("the release's WARN does not say %q: %s", tc.warnSays, written)
			}
			if tc.warnLacks != "" && strings.Contains(written, tc.warnLacks) {
				t.Errorf("the release's WARN counts entries it cannot know of: %s", written)
			}
		})
	}
}
