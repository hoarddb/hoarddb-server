package wire

import (
	"context"
	"fmt"

	"github.com/hoarddb/hoarddb-bson/x/bsonx/bsoncore"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// AlterResult is what a raise of a database's copies did.
type AlterResult struct {
	Was, RF int
	// Changed is false when the database already had the factor asked for: nothing was committed.
	Changed bool
}

// alterSeams are the two things alterDatabaseRF needs from a node: the committed state and a
// proposal through the relay, which commits on the leader whichever member it is sent to and
// stamps the command again after STATE_MOVED.
type alterSeams struct {
	state   func() cluster.ClusterState
	propose func(ctx context.Context, body []byte) error
}

// alterDatabaseRF raises a database's replication factor. The state machine holds the rule
// (cluster.CheckAlterRF, applied when the command is applied, at whatever state that is); this
// function runs the same check first so a refusal names the fix before anything is proposed, and
// so a raise to the factor in force commits nothing. Raise only (owner ruling 2026-11-23).
func alterDatabaseRF(ctx context.Context, seams alterSeams, name string, rf int) (AlterResult, error) {
	state := seams.state()
	index := -1
	for i, row := range state.Databases {
		if row.Name == name {
			index = i
		}
	}
	if index < 0 {
		return AlterResult{}, &cluster.Error{Code: cluster.CodeNotFound, Message: fmt.Sprintf(
			"database %q does not exist. Nothing was changed. Run 'show databases' to list them", name)}
	}
	database := state.Databases[index]
	if err := cluster.CheckAlterRF(state, database, rf); err != nil {
		return AlterResult{}, err
	}
	if int(database.RF) == rf {
		return AlterResult{Was: rf, RF: rf}, nil
	}
	body := bsoncore.BuildDocument(nil, joinElements(bsoncore.AppendInt64Element(nil, "id", database.ID), bsoncore.AppendInt32Element(nil, "rf", int32(rf))))
	if err := seams.propose(ctx, body); err != nil {
		return AlterResult{}, fmt.Errorf("setting database %q to %d copies: %w", name, rf, err)
	}
	return AlterResult{Was: int(database.RF), RF: rf, Changed: true}, nil
}

// AlterDatabaseRF raises the copy count of database name, sent to any member: the relay carries
// it to the leader, whose state machine checks it again at apply time against the state it then
// holds, so a member that went down since this node read the state is a refusal and not a raise.
// It moves copy sets without moving the epoch.
func (n *Node) AlterDatabaseRF(ctx context.Context, name string, rf int) (AlterResult, error) {
	seams := alterSeams{
		state: n.raft.State,
		propose: func(ctx context.Context, body []byte) error {
			_, err := n.propose(ctx, cluster.CommandAlterDatabase, body)
			return err
		},
	}
	return alterDatabaseRF(ctx, seams, name, rf)
}

// copiesReady counts the slot copies of database that hold their committed SEEDED bit, out of every
// slot copy of its factor; see cluster.CopiesReady for what a bit does and does not prove.
func copiesReady(state cluster.ClusterState, database cluster.Database) (ready, total int) {
	return cluster.CopiesReady(state, database)
}
