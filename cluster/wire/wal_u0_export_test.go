package wire

import (
	"context"
	"errors"
)

// ServeCatchUpForTest answers one served catch-up directly, for a test in package
// wire_test that needs the exact LOG_BELOW_HORIZON answer a harness node gives.
func (n *Node) ServeCatchUpForTest(ctx context.Context, req CatchUpRequest) (CatchUpChunk, error) {
	if n.cl == nil || n.cl.repl == nil {
		return CatchUpChunk{}, errors.New("ServeCatchUpForTest: the node has no cluster replicator")
	}
	return n.cl.repl.ServeCatchUp(ctx, req)
}
