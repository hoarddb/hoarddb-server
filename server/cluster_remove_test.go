package server

import (
	"context"
	"strings"
	"testing"
	"time"
)

// TestRemoveNodeRejectsInvalidTargets pins the removal edges.
func TestRemoveNodeRejectsInvalidTargets(t *testing.T) {
	tc := newTestCluster(t, 3, 3)
	defer tc.stop()

	oc0 := tc.nodes[0].server.core.cluster
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	// A non-member cannot be removed.
	if err := oc0.proposeRemoval(ctx, "ghost@1.2.3.4:1"); err == nil || !strings.Contains(err.Error(), ErrNotMember.Error()) {
		t.Fatalf("expected %q, got %v", ErrNotMember, err)
	}
	// A node cannot remove itself.
	if err := oc0.proposeRemoval(ctx, oc0.self.ID); err == nil || !strings.Contains(err.Error(), ErrRemoveSelf.Error()) {
		t.Fatalf("expected %q, got %v", ErrRemoveSelf, err)
	}
	// A removal is refused while another transition is in progress.
	oc0.transition.Store(true)
	if err := oc0.proposeRemoval(ctx, tc.addrs[1]); err == nil || !strings.Contains(err.Error(), ErrEpochInProgress.Error()) {
		t.Fatalf("expected %q during a held transition, got %v", ErrEpochInProgress, err)
	}
	oc0.transition.Store(false)
	if oc0.Epoch() != InitialEpoch {
		t.Fatalf("epoch changed despite rejected operations: %d", oc0.Epoch())
	}
}
