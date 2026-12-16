package hostslowness_test

import (
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/internal/hostslowness"
)

// TestStretchIsWaitingOverCPUBetweenOneAndTheCap pins the figure every refusal bound's slack
// is scaled by (BUG-1132): 1 plus waited over ran, never under 1, never over Max.
// Break: drop the min(..., Max), return the ratio for a stretch with no CPU in it, or use
// the totals instead of the difference between the two readings.
func TestStretchIsWaitingOverCPUBetweenOneAndTheCap(t *testing.T) {
	usage := func(cpu, waited time.Duration) hostslowness.Usage {
		return hostslowness.Usage{CPU: cpu, Waited: waited}
	}
	began := usage(40*time.Second, 90*time.Second) // a long, slow history before the stretch
	for _, tc := range []struct {
		name        string
		cpu, waited time.Duration
		want        float64
	}{
		{"no waiting is a quiet host", 2 * time.Second, 0, 1},
		{"waiting half as long as running", 2 * time.Second, time.Second, 1.5},
		{"waiting as long as running", 2 * time.Second, 2 * time.Second, 2},
		{"exactly the cap", 2 * time.Second, 4 * time.Second, 3},
		{"past the cap", 2 * time.Second, 20 * time.Second, 3},
		{"too little CPU to be a measurement", 9 * time.Millisecond, 5 * time.Second, 1},
		{"a record that ran backwards", -time.Second, time.Second, 1},
		{"waiting that ran backwards", 2 * time.Second, -time.Second, 1},
	} {
		got := hostslowness.Stretch(began, usage(began.CPU+tc.cpu, began.Waited+tc.waited))
		if got != tc.want {
			t.Errorf("%s: %v of CPU and %v of waiting stretch %v, want %v", tc.name, tc.cpu, tc.waited, got, tc.want)
		}
	}
	if hostslowness.Max != 3 {
		t.Errorf("the cap is %v, want 3: a default bound of 2.1 s + 3 x 0.9 s = 4.8 s is the most a load effect explains", hostslowness.Max)
	}
	// A missing reading at either end is no record, not a stretch counted from the process's start.
	slow := usage(2*time.Second, 20*time.Second)
	for name, got := range map[string]float64{
		"no record at all":   hostslowness.Stretch(hostslowness.Usage{}, hostslowness.Usage{}),
		"no record at start": hostslowness.Stretch(hostslowness.Usage{}, slow),
		"no record at end":   hostslowness.Stretch(slow, hostslowness.Usage{}),
	} {
		if got != 1 {
			t.Errorf("%s stretches %v, want 1", name, got)
		}
	}
}
