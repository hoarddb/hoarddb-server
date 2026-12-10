package wire

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/x/bsonx/bsoncore"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// durabilityCreateBody is a create command body with the durability element written by hand, so
// the test does not depend on how createDatabaseBody takes its arguments.
func durabilityCreateBody(name string, id uint64, durability string) []byte {
	elems := joinElements(bsoncore.AppendStringElement(nil, "name", name), bsoncore.AppendInt64Element(nil, "id", int64(id)),
		bsoncore.AppendInt32Element(nil, "rf", 1), bsoncore.AppendInt64Element(nil, "schema_version", 1))
	if durability != "" {
		elems = append(elems, bsoncore.AppendStringElement(nil, "durability", durability)...)
	}
	return bsoncore.BuildDocument(nil, elems)
}

func durabilityAlterBody(id uint64, durability string) []byte {
	return bsoncore.BuildDocument(nil, joinElements(bsoncore.AppendInt64Element(nil, "id", int64(id)), bsoncore.AppendStringElement(nil, "durability", durability)))
}

// TestARetriedCreateIsItsOwnEffectOnlyWithItsDurability is T17: a create is its own effect only
// when a row has the same name, id, copies, storage and durability; an alter naming durability is
// done only when the row is durable; and the node refuses a raise of a buffered row with the
// state machine's text. Against: a committedEffect that ignores durability (a retried buffered
// create reported done against a durable row, and the reverse).
func TestARetriedCreateIsItsOwnEffectOnlyWithItsDurability(t *testing.T) {
	node, _ := u30iFresh(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	durableID, err := node.CreateDatabase(ctx, "kept")
	if err != nil {
		t.Fatal(err)
	}
	if _, done := node.committedEffect(cluster.CommandCreateDatabase, durabilityCreateBody("kept", durableID, "")); !done {
		t.Fatal("a create naming no durability shows no effect against a durable row")
	}
	if _, done := node.committedEffect(cluster.CommandCreateDatabase, durabilityCreateBody("kept", durableID, "durable")); !done {
		t.Fatal("a create naming durable shows no effect against a durable row")
	}
	if _, done := node.committedEffect(cluster.CommandCreateDatabase, durabilityCreateBody("kept", durableID, "buffered")); done {
		t.Fatal("a buffered create was read as the effect of the durable row")
	}
	if _, done := node.committedEffect(cluster.CommandAlterDatabase, durabilityAlterBody(durableID, "durable")); !done {
		t.Fatal("an alter to durable shows no effect on a durable row")
	}

	bufferedID := uint64(node.topology.Refresh().NextDatabaseID)
	if _, err := node.propose(ctx, cluster.CommandCreateDatabase, durabilityCreateBody("fast", bufferedID, "buffered")); err != nil {
		t.Fatalf("a buffered create: %v", err)
	}
	if _, done := node.committedEffect(cluster.CommandCreateDatabase, durabilityCreateBody("fast", bufferedID, "buffered")); !done {
		t.Fatal("the buffered create that committed shows no effect")
	}
	if _, done := node.committedEffect(cluster.CommandCreateDatabase, durabilityCreateBody("fast", bufferedID, "")); done {
		t.Fatal("a durable create was read as the effect of a buffered row")
	}
	if _, done := node.committedEffect(cluster.CommandAlterDatabase, durabilityAlterBody(bufferedID, "durable")); done {
		t.Fatal("an alter to durable shows an effect on a row that is still buffered")
	}

	_, err = node.AlterDatabaseRF(ctx, "fast", 2)
	if err == nil || !strings.Contains(err.Error(), `Database "fast" is buffered (durability: buffered)`) {
		t.Fatalf("the node's pre-check of a raise of a buffered row reads %v", err)
	}
}
