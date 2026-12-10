package wire

import (
	"testing"
	"time"
)

// TestTheDeadSelfLineIsWrittenAgainOnlyAfterAMinute: [BUG-1115. A node whose own committed row is
// dead writes the statement that re-admits it once, and a later committed state must not repeat it
// inside the minute, or a cluster that changes state often fills the log of the node that is already
// serving nothing]. Red if the line is written on every committed state.
func TestTheDeadSelfLineIsWrittenAgainOnlyAfterAMinute(t *testing.T) {
	var line selfDeadLine
	if !line.due(0) {
		t.Fatal("the first sight of this node's own dead row wrote no line, so its operator reads nothing")
	}
	for _, at := range []time.Duration{time.Second, 30 * time.Second, selfDeadLineEvery - time.Millisecond} {
		if line.due(at) {
			t.Fatalf("the line was written again at %s, inside the minute the first one buys", at)
		}
	}
	if !line.due(selfDeadLineEvery) {
		t.Fatalf("the line was not written again at %s, a minute after the first", selfDeadLineEvery)
	}
	if line.due(selfDeadLineEvery) {
		t.Fatal("the line was written twice at the same reading of the clock")
	}
}
