//go:build race

package storage

import (
	"testing"
	"time"
)

func checkProbeWallClock(t *testing.T, shape string, elapsed time.Duration) {
	t.Helper()
	t.Logf("probe %s took %v (wall-clock budget not asserted under -race)", shape, elapsed)
}
