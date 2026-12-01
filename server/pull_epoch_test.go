package server

import (
	"fmt"
	"sync/atomic"
	"testing"
)

// Dispatch 6, step 6.3: a pull across membership epochs (spec §19.3.7).

// holdOnOldEpoch makes the node nodeID refuse to adopt any epoch after from
// until the returned release is called: a member that has not learned a
// membership change yet.
func holdOnOldEpoch(t *testing.T, nodeID string, from uint64) (release func()) {
	t.Helper()
	var held atomic.Bool
	held.Store(true)
	refuse := func(adopting string, epoch uint64) error {
		if held.Load() && adopting == nodeID && epoch > from {
			return fmt.Errorf("test seam: %s is held on membership epoch %d", nodeID, from)
		}
		return nil
	}
	adoptMembershipHook.Store(&refuse)
	t.Cleanup(func() { adoptMembershipHook.Store(nil) })
	return func() { held.Store(false) }
}
