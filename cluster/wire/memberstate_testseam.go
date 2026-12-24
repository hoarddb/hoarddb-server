package wire

import "context"

// SetMemberStateForTest commits member id's state as the failure detector does, through the Raft
// leader, without the member having stopped answering: a test commits a live member down to see
// what the members that take over its slots do while it still holds leases. A test seam: a server
// never calls it.
func (n *Node) SetMemberStateForTest(ctx context.Context, id, state string) error {
	return n.setMemberState(ctx, id, state)
}
