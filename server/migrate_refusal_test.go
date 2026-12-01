package server

import (
	"context"
	"strings"
	"testing"
	"time"
)

// refuseMigrateOn makes every migrate of bucket on node nodeID answer refusal
// until the test ends.
func refuseMigrateOn(t *testing.T, nodeID, bucket string, refusal func() error) {
	t.Helper()
	hook := func(onNode, _, name string) error {
		if onNode != nodeID || name != bucket {
			return nil
		}
		return refusal()
	}
	ensureMigratedHook.Store(&hook)
	t.Cleanup(func() { ensureMigratedHook.Store(nil) })
}

// TestAPeersRefusedMigrateCarriesItsReason is BUG-0507 on the hand-off's path:
// a member asked by a peer to migrate, refusing, tells the asker why. Guard:
// return the refusal as a handler error — the asker reads an error frame as an
// empty MigrateResponse and reports "node <id>: " with no reason.
func TestAPeersRefusedMigrateCarriesItsReason(t *testing.T) {
	tc := newTestCluster(t, 2, 1)
	defer tc.stop()
	asker, member := clusterOf(tc, 0), clusterOf(tc, 1)
	refuseMigrateOn(t, member.self.ID, testBucket, func() error { return member.handoffInProgress(testDatabase, testBucket) })

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	err := asker.askNodeToMigrate(ctx, mustNode(t, asker, member.self.ID), testDatabase, testBucket)
	if err == nil {
		t.Fatal("a refused migrate reached the asker as a success")
	}
	if !strings.Contains(err.Error(), "is moving to this node") {
		t.Errorf("a peer's refused migrate reads %q, want the refusal's reason", err)
	}
}
