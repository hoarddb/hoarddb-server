package wire

import (
	"context"
	"fmt"
	"sync"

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
// so a raise to the factor in force commits nothing. Raise only.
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

// DurabilityAlterResult is what an alter to durable did.
type DurabilityAlterResult struct {
	DatabaseID int64
	// Changed is false when the row was already durable: nothing was committed, and the log was still
	// confirmed.
	Changed bool
	// SyncedNodes is how many members confirmed their log is on disk.
	SyncedNodes int
}

// AlterDatabaseDurability makes a buffered database durable, then confirms every write acknowledged while it
// was buffered: the commit moves the row, and the log sync that follows makes the entries answered before the
// commit durable on every member. The sync runs even when the row is already durable, so a repeat after an
// UNAVAILABLE finishes the confirmation (buffered-durability spec 5.3). A write that re-reads the row after a
// member applied the commit takes the durable path, and one that read it before appended its entry before the
// member's log sync, which LOG_SYNC's wait for the sender's state seq orders after the commit. The caller holds
// ringServer.adminMu.
func (n *Node) AlterDatabaseDurability(ctx context.Context, name string) (DurabilityAlterResult, error) {
	return n.alterDurable(ctx, name, nil)
}

// alterDurable is AlterDatabaseDurability with the lock that serializes declaration changes taken for the
// propose only: the fan-out that follows is idempotent and can wait 30 s on a down member, and a create
// on the same node must not wait with it. A nil lock takes none.
func (n *Node) alterDurable(ctx context.Context, name string, declarations sync.Locker) (DurabilityAlterResult, error) {
	if declarations != nil {
		declarations.Lock()
	}
	row, changed, err := n.proposeDurable(ctx, name)
	if declarations != nil {
		declarations.Unlock()
	}
	if err != nil {
		return DurabilityAlterResult{}, err
	}
	result := DurabilityAlterResult{DatabaseID: row.ID, Changed: changed}
	synced, err := n.syncLogsOf(ctx, name, uint64(row.ID))
	if err != nil {
		return DurabilityAlterResult{}, err
	}
	result.SyncedNodes = synced
	return result, nil
}

// proposeDurable commits the durable row when the database is buffered and reports whether it changed it.
func (n *Node) proposeDurable(ctx context.Context, name string) (cluster.Database, bool, error) {
	row, err := n.databaseRowForSync(name)
	if err != nil {
		return cluster.Database{}, false, err
	}
	if err := cluster.RequireFeature(n.raft.ClusterVersion(), cluster.FeatureAlterDurability); err != nil {
		return cluster.Database{}, false, err
	}
	changed := false
	if row.Durability == cluster.DurabilityBuffered {
		body := bsoncore.BuildDocument(nil, joinElements(bsoncore.AppendInt64Element(nil, "id", row.ID), bsoncore.AppendStringElement(nil, "durability", cluster.DurabilityWordDurable)))
		if _, err := n.propose(ctx, cluster.CommandAlterDatabase, body); err != nil {
			return cluster.Database{}, false, fmt.Errorf("making database %q durable: %w", name, err)
		}
		changed = true
	}
	return row, changed, nil
}

// SyncResult is what a sync_database confirmed.
type SyncResult struct {
	DatabaseID  int64
	SyncedNodes int
}

// SyncDatabase makes every write acknowledged to the database before the call durable on every member
// (buffered-durability spec 4.1). It is accepted on a durable database, so a loader needs no branch.
func (n *Node) SyncDatabase(ctx context.Context, name string) (SyncResult, error) {
	row, err := n.databaseRowForSync(name)
	if err != nil {
		return SyncResult{}, err
	}
	if err := cluster.RequireFeature(n.raft.ClusterVersion(), cluster.FeatureSyncDatabase); err != nil {
		return SyncResult{}, err
	}
	synced, err := n.syncLogsOf(ctx, name, uint64(row.ID))
	if err != nil {
		return SyncResult{}, err
	}
	return SyncResult{DatabaseID: row.ID, SyncedNodes: synced}, nil
}

// databaseRowForSync is the committed row of database name, or NOT_FOUND with the fix.
func (n *Node) databaseRowForSync(name string) (cluster.Database, error) {
	for _, row := range n.topology.Refresh().Databases {
		if row.Name == name {
			return row, nil
		}
	}
	return cluster.Database{}, &cluster.Error{Code: cluster.CodeNotFound, Message: fmt.Sprintf(
		"database %q does not exist. Nothing was changed. Run 'show databases' to list them", name)}
}

// syncLogsOf runs the log sync fan-out, through the seam a test replaces.
func (n *Node) syncLogsOf(ctx context.Context, name string, db uint64) (int, error) {
	if n.syncLogs != nil {
		return n.syncLogs(ctx, name, db)
	}
	return n.syncDatabaseLogs(ctx, name, db)
}
