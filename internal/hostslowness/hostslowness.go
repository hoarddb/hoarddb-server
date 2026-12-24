// Package hostslowness says how much a host slowed this process over a stretch of a run,
// from the kernel's own account of the process: the CPU time its threads used and the time
// they spent ready to run with no CPU to run on. A wall-clock budget is a budget for a quiet
// host; on a host that runs other work at the same time the same work takes longer, so a
// wall-clock test scales the part of its bound that is slack for that work by this record of
// the stretch it is judging, instead of raising the bound for every host (BUG-1132).
//
// It is a record, not a probe. A probe measures a loop of its own, at a moment of its own:
// one thread under-read a half-loaded host, and a probe on every CPU, run while the cluster
// under test was still running, read that cluster's goroutines as load (2.5 on a quiet VM).
package hostslowness

// Max is the largest factor Stretch returns. It caps the scaling at three times the slack:
// past that the overrun is not a load effect on a working cluster, and a bound past
// 2.1 s + 3 x 0.9 s = 4.8 s would start hiding a real refusal window (BUG-1132).
const Max = 3.0
