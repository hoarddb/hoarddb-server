//go:build !race

package storage

import (
	"testing"
	"time"
)

// walProbeTimeBudget is three times the slowest of five measured runs on a lightly
// loaded host, so a probe that grows past it is doing more work, not meeting noise.
const walProbeTimeBudget = 4873 * time.Millisecond

func checkProbeWallClock(t *testing.T, shape string, elapsed time.Duration) {
	t.Helper()
	t.Logf("probe %s took %v", shape, elapsed)
	if elapsed > walProbeTimeBudget {
		t.Errorf("probe %s took %v, above the %v budget", shape, elapsed, walProbeTimeBudget)
	}
}
