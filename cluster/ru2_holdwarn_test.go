package cluster

import (
	"strings"
	"testing"
	"time"

	"github.com/hashicorp/go-hclog"
)

// TestAHeldNodeWarnsOnceAMinuteWithTheTextAndNoFinalizeAdvice (D10 of the ru2-note record, review
// r2-m4): a node held below its Min logs one WARN line per interval, the interval being a minute in
// production (here 600 ms, set before the open), that says what range the node runs, the version it
// holds, and the two ways out, and never advises a finalize: on a cluster where every member skipped a
// release that would commit the skip. The line stops when the cluster brings the node to its Min.
// Against: no line at all, a line every second, a line that says "finalize", and a line that goes on
// after the hold ended.
func TestAHeldNodeWarnsOnceAMinuteWithTheTextAndNoFinalizeAdvice(t *testing.T) {
	previous := holdWarnEvery
	holdWarnEvery = 600 * time.Millisecond
	t.Cleanup(func() { holdWarnEvery = previous })

	leader := cvReopened(t, t.TempDir(), 3, func(cfg *RaftConfig) { cfg.StateRange = &StateRange{Min: 1, Max: 3, Writes: 1} })
	dir, addr := ru2Joined(t, leader, *cvRange(1, 2), true)
	logs := &lockedLog{}
	cfg := quickRaft(t, dir, "n2")
	cfg.Logger = hclog.New(&hclog.LoggerOptions{Name: "raft", Level: hclog.Warn, Output: logs})
	if err := cfg.Listener.Close(); err != nil {
		t.Fatal(err)
	}
	cfg.Listener, cfg.Bootstrap, cfg.StateRange = ru2Relisten(t, addr), false, &StateRange{Min: 2, Max: 3, Writes: 3}
	held := openOrFail(t, cfg)

	const line = "this node runs cluster versions 2 to 3 and holds version 1, which it cannot run. " +
		"Start it on a build whose state_range includes 1; this build can rejoin once the cluster runs 2."
	waitFor(t, func() bool { return strings.Contains(logs.String(), line) })
	if got := strings.Count(logs.String(), line); got != 1 {
		t.Errorf("%d lines in the first interval, want 1:\n%s", got, logs.String())
	}
	if strings.Contains(logs.String(), "finalize") {
		t.Errorf("the held-node log advises a finalize:\n%s", logs.String())
	}
	// Half an interval after the first sighting no second line may exist: a warner that logs more
	// often than once per interval (every sixth of it, say) would have logged again by now.
	for end := time.Now().Add(holdWarnEvery / 2); time.Now().Before(end); time.Sleep(10 * time.Millisecond) {
		if got := strings.Count(logs.String(), line); got != 1 {
			t.Fatalf("%d lines within half an interval of the first, want 1 (once per interval):\n%s", got, logs.String())
		}
	}
	waitFor(t, func() bool { return strings.Count(logs.String(), line) == 2 })

	if err := cvFinalize(leader, 1, 2); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool { return held.ClusterVersion() == 2 && held.StateLoaded() })
	before := strings.Count(logs.String(), line)
	time.Sleep(2 * holdWarnEvery)
	if after := strings.Count(logs.String(), line); after != before {
		t.Errorf("the line was logged again after the node reached its Min: %d lines, then %d", before, after)
	}
}
