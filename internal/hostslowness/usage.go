package hostslowness

import "time"

// Usage is the kernel's running account of this process at one instant: the CPU time its
// threads have used and the time they have spent ready to run with no CPU to run on. Two
// readings bracket a stretch of the run, and Stretch says how much the host slowed it.
// The zero Usage is "no record".
type Usage struct {
	CPU, Waited time.Duration
}

// minCPU is the least CPU time a stretch must have used for its waiting to be a
// measurement: under it the ratio is two near-zero figures, and the answer is 1.
const minCPU = 10 * time.Millisecond

// Stretch is how much longer the process's own work took between two readings than the CPU
// time it used: 1 when its threads never waited for a CPU, 2 when they waited as long as
// they ran, and at most Max. It is the kernel's record of the work the process really did
// in that stretch, so it counts other work on the host (a second test job, a busy
// neighbour) and not the process's own goroutines, which wait for each other inside the Go
// scheduler and never on a kernel run queue while the host has a CPU free (BUG-1132). No
// record, or a record that ran backwards because a thread exited, is 1: the bound it
// scales stays where it was instead of widening on a guess.
func Stretch(from, to Usage) float64 {
	if from == (Usage{}) || to == (Usage{}) {
		return 1
	}
	cpu, waited := to.CPU-from.CPU, to.Waited-from.Waited
	if cpu < minCPU || waited <= 0 {
		return 1
	}
	return min(1+float64(waited)/float64(cpu), Max)
}
