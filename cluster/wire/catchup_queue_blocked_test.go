package wire

import (
	"context"
	"errors"
	"strings"
	"testing"
)

// TestTheProgressLineSaysWhatTheStillBehindPairsWaitOn is BUG-1061: a queue that held pairs for
// minutes with "0 runs failed" gave an operator nothing to act on. The periodic line must name,
// for the pairs still behind, the condition each waits on and what to do.
// [BREAK: leave the blocked clause out of progressLocked]
func TestTheProgressLineSaysWhatTheStillBehindPairsWaitOn(t *testing.T) {
	cases := []struct {
		name  string
		setup func(rig *queueRig)
		want  []string
	}{
		{
			name: "a handoff or restart hold of the pair on this node",
			setup: func(rig *queueRig) {
				for slot := range uint16(3) {
					facts := wantedFacts()
					facts.Barrier = true
					rig.facts[pairKey{slot, 1}] = facts
				}
			},
			want: []string{"3 of them wait on a handoff or restart hold", "'status'"},
		},
		{
			name: "a run that ended without an error and left the pair not current",
			setup: func(rig *queueRig) {
				rig.run = func(context.Context, pairKey) error { return nil }
			},
			want: []string{"3 of them ran without an error and are still not current", "'nodes'"},
		},
		{
			name: "a run that failed",
			setup: func(rig *queueRig) {
				rig.run = func(context.Context, pairKey) error { return errors.New("the owner did not answer") }
			},
			want: []string{"3 of them failed their last run", "'nodes'"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rig := newQueueRig(t)
			var lines []string
			rig.queue.cfg.Note = func(line string) { lines = append(lines, line) }
			tc.setup(rig)
			for slot := range uint16(3) {
				rig.queue.Offer(pairKey{slot, 1})
			}
			rig.start()
			rig.stepAndAwaitRuns("the first runs to end")
			rig.clock.advance(catchUpNoteAfter)
			rig.stepAndAwaitRuns("the runs after the first line")
			rig.clock.advance(catchUpNoteEvery)
			rig.queue.Step()
			if len(lines) < 2 {
				t.Fatalf("the lines are %q, want the progress line and a periodic one", lines)
			}
			periodic := lines[len(lines)-1]
			for _, want := range tc.want {
				if !strings.Contains(periodic, want) {
					t.Fatalf("the periodic line is %q, want it to contain %q", periodic, want)
				}
			}
		})
	}
}

// TestTheProgressLineNamesNoBlockOnAPairThatHasNotRunYet: pairs that are only waiting their turn
// are not blocked, so the line carries no blocked clause for them.
func TestTheProgressLineNamesNoBlockOnAPairThatHasNotRunYet(t *testing.T) {
	rig := newQueueRig(t)
	var lines []string
	rig.queue.cfg.Note = func(line string) { lines = append(lines, line) }
	rig.queue.Offer(pairKey{1, 1})
	rig.queue.cfg.StartsPerStep = 0
	rig.queue.Step()
	rig.clock.advance(catchUpNoteAfter)
	rig.queue.Step()
	rig.clock.advance(catchUpNoteEvery)
	rig.queue.Step()
	if len(lines) != 2 || strings.Contains(lines[1], "of them") {
		t.Fatalf("the lines are %q, want a periodic line with no blocked clause", lines)
	}
}
