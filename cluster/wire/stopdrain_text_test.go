package wire

import (
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// TestTheStopLogLinesNameTheFix: the lines of a stop that did not drain each carry a command in
// quotes, and name the copy and the node; the line of a stop that drained says nothing was lost; no
// line names a pair.
// [BREAK: a builder drops the command or the copy id].
func TestTheStopLogLinesNameTheFix(t *testing.T) {
	facts := drainFacts{
		node: "node-a", budget: 8 * time.Second, pairs: 7,
		perCopy: map[string]int{"node-b": 7, "node-c": 2}, refusal: cluster.CodeStopping,
	}
	below := facts
	below.refusal = cluster.CodeUnavailable
	for name, tc := range map[string]struct {
		line string
		want []string
	}{
		"L1 draining":    {drainStartedLine(facts), []string{"7 pairs", "node-b", "1 other copy lacks", "STOPPING", "8000 ms"}},
		"L1 below 8":     {drainStartedLine(below), []string{"7 pairs", "node-b", "refuses new writes with UNAVAILABLE until", "8000 ms"}},
		"L2 progress":    {drainProgressLine(facts, 5*time.Second), []string{"7 pairs", "node-b lacks 7", "5 s left"}},
		"L3 drained":     {drainedLine(facts, 1500*time.Millisecond), []string{"drained", "7 pairs", "1500 ms"}},
		"L4 bound":       {drainBoundLine(facts), []string{"did not drain", "7 pairs", "node-b", "'status'", "Catch-up: 0 pairs behind", "node-a"}},
		"L5 unchecked":   {drainUncheckedLine(), []string{"had not finished checking its copies", "Catch-up: 0 pairs behind"}},
		"L6 unanswering": {drainUnansweringLine(facts), []string{"not draining 7 pairs", "node-b is not answering", "'nodes'", "node-a"}},
	} {
		for _, want := range tc.want {
			if !strings.Contains(tc.line, want) {
				t.Errorf("%s: %q does not contain %q", name, tc.line, want)
			}
		}
		if strings.Contains(tc.line, "slot") || strings.Contains(tc.line, "pair 0x") {
			t.Errorf("%s: %q names a pair", name, tc.line)
		}
	}
	if line := drainedLine(facts, time.Second); strings.Contains(line, "could not") {
		t.Errorf("the drained line %q warns", line)
	}
	for name, line := range map[string]string{"L4": drainBoundLine(facts), "L5": drainUncheckedLine(), "L6": drainUnansweringLine(facts)} {
		if strings.Count(line, "'") < 2 {
			t.Errorf("%s %q quotes no command", name, line)
		}
	}
}
