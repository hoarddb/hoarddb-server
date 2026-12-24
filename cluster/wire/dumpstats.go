package wire

import "time"

// DumpSnapshotStats is what a node reports of its dump snapshots to /metrics and to tests: the
// pins it holds now, the age of the oldest, and how many pins have ended, by reason. Nothing in
// it is per bucket, per database or per pair.
type DumpSnapshotStats struct {
	// Open is the pins this node holds now.
	Open int
	// OldestSeconds is the age of the oldest held pin, 0 when none.
	OldestSeconds float64
	// Ended is the number of pins this node has ended, by the metric's reason label:
	// closed, max_age, idle, epoch, released, writes and stopped.
	Ended map[string]uint64
}

// dumpSnapshotEndedLabels are the seven reason labels of hoarddb_ring_dump_snapshots_ended_total,
// the same values endReason.metric returns for the reasons a pin can end with.
var dumpSnapshotEndedLabels = []string{"closed", "max_age", "idle", "epoch", "released", "writes", "stopped"}

// DumpSnapshotStats is the node's dump snapshot counts for /metrics: the zero value when the node
// has no cluster or its dump registry is not built yet.
func (n *Node) DumpSnapshotStats() DumpSnapshotStats {
	ended := make(map[string]uint64, len(dumpSnapshotEndedLabels))
	for _, label := range dumpSnapshotEndedLabels {
		ended[label] = 0
	}
	if n.cl == nil || n.cl.dumps == nil {
		return DumpSnapshotStats{Ended: ended}
	}
	open, oldest, counts := n.cl.dumps.stats()
	for _, label := range dumpSnapshotEndedLabels {
		ended[label] = counts[label]
	}
	return DumpSnapshotStats{Open: open, OldestSeconds: oldest, Ended: ended}
}

// stats reads the registry at one moment. The age is measured on the registry's clock.
func (d *DumpPins) stats() (open int, oldestSeconds float64, ended map[string]uint64) {
	now := d.cfg.Now()
	d.mu.Lock()
	open = len(d.pins)
	var oldest time.Time
	for _, pin := range d.pins {
		if oldest.IsZero() || pin.openedAt.Before(oldest) {
			oldest = pin.openedAt
		}
	}
	d.mu.Unlock()
	if open > 0 && now.After(oldest) {
		oldestSeconds = now.Sub(oldest).Seconds()
	}
	return open, oldestSeconds, map[string]uint64{
		"closed":   d.endedCounts[endClosed].Load(),
		"max_age":  d.endedCounts[endMaxAge].Load(),
		"idle":     d.endedCounts[endIdle].Load(),
		"epoch":    d.endedCounts[endEpoch].Load(),
		"released": d.endedCounts[endReleased].Load(),
		"writes":   d.endedCounts[endWrites].Load(),
		"stopped":  d.endedCounts[endStopped].Load(),
	}
}
