package wire

import (
	"strconv"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
)

// fillLeaseLapsed sets the figures of the LEASE_LAPSED detail from the lease decision the refusal
// was made on, and returns the text's condition: lapsed (on a write, or lapsedRead on a read), or the
// never-held text for a node not yet granted a lease since it started. The figures are how long ago
// validity ended, by the lease clock, and the committed step_down_ms. A lease that was never granted
// served nothing before, so its age in the detail is the least a refusal can say, one millisecond,
// rather than the host's uptime, and its text names neither figure (A0a review, F4).
func fillLeaseLapsed(args map[string]string, lease machine.LeaseDecision, now time.Duration, topo Topology, read bool) cluster.Condition {
	lapsedMs := int64(1)
	if lease.Cause != machine.LapseNone && lease.Cause != machine.LapseNeverHeld {
		lapsedMs = max(1, (now - lease.LapsedAt).Milliseconds())
	}
	args["lapsed_ms"] = strconv.FormatInt(lapsedMs, 10)
	args["step_down_ms"] = strconv.FormatInt(topo.StepDownMs(), 10)
	switch {
	case lease.Cause == machine.LapseNeverHeld && read:
		return cluster.CondLeaseNeverHeldRead
	case lease.Cause == machine.LapseNeverHeld:
		return cluster.CondLeaseNeverHeld
	case read:
		return cluster.CondLeaseLapsedRead
	default:
		return cluster.CondLeaseLapsed
	}
}
