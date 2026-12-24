package harness

import (
	"context"
	"fmt"

	"github.com/hoarddb/hoarddb-server/cluster/wire"
)

// SmallLogSegments makes a node's log rotate every size bytes, so a test that writes a few
// hundred records leaves segments that TruncateLogBelow can drop. Call it before the writes.
func (c *Cluster) SmallLogSegments(id string, size int64) { c.Node(id).SetLogSegmentBytes(size) }

// TruncateLogBelow drops the segments of a node's log that hold only sequences below seq,
// through the guarded seam wire.Node.TruncateLogBelow: it refuses a seq at or above a floor
// that a catch-up or a seed on that node pins, and the error says which. A seq past the log's
// tail leaves only the segment still being written. It returns the node's refusal so a test
// can assert it.
func (c *Cluster) TruncateLogBelow(id string, seq uint64) error {
	if err := c.Node(id).TruncateLogBelow(seq); err != nil {
		return fmt.Errorf("truncating the log of %s: %w", id, err)
	}
	return nil
}

// AttemptLogCut runs one attempt of the armed log cut on node id now, whether or not the node is armed,
// and returns what it did (wire.Node.AttemptLogCut). A harness node's retention tick is a minute apart
// unless Options.RetentionCheck shortens it, so a test drives the attempt itself.
func (c *Cluster) AttemptLogCut(id string) wire.LogCutOutcome {
	return c.Node(id).AttemptLogCut(context.Background())
}

// OversizeNextRecord makes the next record appended to a node's log read back over the 16 MiB
// one member can send another, and stay so on every later read: the state an old oversize record
// leaves (BUG-0946), which no write reaches now that the owner refuses one. The write itself
// applies and is acknowledged as an ordinary one; only the replication stream and catch-up that
// read the log see the oversize record.
func (c *Cluster) OversizeNextRecord(id string) { c.members[id].disk.padNext.Store(true) }
