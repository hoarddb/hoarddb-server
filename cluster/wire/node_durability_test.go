package wire

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// refusedBeforeProposed runs one create the node must refuse on its own pre-checks and fails
// unless it answered want, was not created and appended nothing to the Raft log.
func refusedBeforeProposed(t *testing.T, node *Node, ctx context.Context, what string, req CreateDatabaseRequest, want string) {
	t.Helper()
	before := node.RaftLastIndex()
	_, err := node.CreateDatabaseWithOptions(ctx, req)
	if err == nil {
		t.Fatalf("%s was created", what)
	}
	if err.Error() != want {
		t.Errorf("%s answers %q, want %q: a refusal from a proposal carries the create's own context, so only the node's pre-check answers the state machine's words alone", what, err.Error(), want)
	}
	var refusal *cluster.Error
	if !errors.As(err, &refusal) || refusal.Code != cluster.CodeInvalidArgument {
		t.Errorf("%s answers %v, want a %s error", what, err, cluster.CodeInvalidArgument)
	}
	if logged := node.RaftLastIndex(); logged != before {
		t.Errorf("%s moved the Raft log from %d to %d: a refused create must not be appended", what, before, logged)
	}
	if id, ok := node.topology.DatabaseID(req.Name); ok {
		t.Errorf("%s created database %q with id %d", what, req.Name, id)
	}
}

// TestABufferedCreateIsRefusedBeforeItIsProposed covers Node.CreateDatabaseWithOptions' own
// refusals of a buffered create (wire/node_cluster.go:Node.bufferedCreateRefusal), which the spec
// requires ahead of the proposal: R9's RequireFeature sentence below the cluster version that
// carries durability, and R1 and R2 with the state machine's exact text at it.
// The state machine refuses the same command with the same words, so the text alone is not enough:
// this test compares it exactly, and a create that reached a proposal carries the create's context
// ("creating database ...: ") around the refusal, while the node's pre-check answers the sentence
// alone. It also reads the Raft log, which a refused create must not grow, and asserts nothing was
// created. The creates at the end are the control: at the level they are appended and they apply.
// Against: deleting the RequireFeature call (a create below the level is proposed and answered by
// the leader's own vocabulary check), deleting the copies check (R1) or the memory check (R2).
func TestABufferedCreateIsRefusedBeforeItIsProposed(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	// A directory written at the level below (a fresh node bootstraps at its declared Max), then
	// reopened with the range this build declares, so the node can finalize to the level afterwards.
	below := cluster.StateLevel - 1
	dir := filepath.Join(t.TempDir(), "ring")
	written := ru1MustOpen(t, dir, ru1Range(below, below, below), nil)
	if got := written.raft.ClusterVersion(); got != below {
		t.Fatalf("the writing node publishes cluster version %d, want %d", got, below)
	}
	ru1Close(t, written)
	node := ru1MustOpen(t, dir, ru1Range(below, cluster.StateLevel, below), nil)
	defer ru1Close(t, node)
	if got := node.raft.ClusterVersion(); got != below {
		t.Fatalf("the test node publishes cluster version %d, want %d, the one below the level that carries durability", got, below)
	}
	want := cluster.RequireFeature(below, cluster.FeatureBufferedDurability)
	if want == nil {
		t.Fatalf("cluster version %d carries durability: the test needs a node one level below it", below)
	}
	refusedBeforeProposed(t, node, ctx, "a buffered create below the level", CreateDatabaseRequest{Name: "log", RF: 1, Durability: "buffered"}, want.Error())

	ru1Finalize(t, node, below, cluster.StateLevel)
	if got := node.raft.ClusterVersion(); got != cluster.StateLevel {
		t.Fatalf("the node publishes cluster version %d after the finalize, want %d", got, cluster.StateLevel)
	}
	refusedBeforeProposed(t, node, ctx, "a buffered create with two copies", CreateDatabaseRequest{Name: "log", RF: 2, Durability: "buffered"}, cluster.BufferedRFRefusal("log", 2))
	refusedBeforeProposed(t, node, ctx, "a buffered memory create", CreateDatabaseRequest{Name: "log", RF: 1, Storage: AdminStorageMemory, Durability: "buffered"}, cluster.BufferedMemoryRefusal("log"))

	// The write path is not built (D1b), so the test opens the switch on this node.
	// The control: at the level, the creates the refusals prescribed are proposed and apply.
	before := node.RaftLastIndex()
	if _, err := node.CreateDatabaseWithOptions(ctx, CreateDatabaseRequest{Name: "log", RF: 1, Durability: "buffered"}); err != nil {
		t.Fatalf("a buffered create at cluster version %d: %v", cluster.StateLevel, err)
	}
	if logged := node.RaftLastIndex(); logged <= before {
		t.Fatalf("a buffered create left the Raft log at %d (it was %d): the reads above prove nothing", logged, before)
	}
	id, ok := node.topology.DatabaseID("log")
	if !ok {
		t.Fatal("the buffered create that answered created no database")
	}
	if row, ok := node.topology.Database(id); !ok || !row.Buffered {
		t.Errorf("the topology holds database %q as %+v, want it buffered", "log", row)
	}
	if _, err := node.CreateDatabaseWithOptions(ctx, CreateDatabaseRequest{Name: "kept", RF: 1}); err != nil {
		t.Fatalf("a create with no durability: %v", err)
	}
}
