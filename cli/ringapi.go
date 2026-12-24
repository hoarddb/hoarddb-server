package cli

import (
	"context"
	"errors"

	"github.com/hoarddb/hoarddb-bson/bson"
	"github.com/hoarddb/hoarddb-go/ring"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// RingAPI is the part of a ring.Client the ring statements use. The CLI
// talks to it so a test can stand in a fake server; ringConnection adapts the
// real client.
type RingAPI interface {
	// CreateDatabaseWithStorage creates a database; rf 0 leaves the replication factor to the server and
	// storage "" is disk.
	CreateDatabaseWithStorage(ctx context.Context, name string, rf int32, storage string) (ring.DatabaseInfo, error)
	// CreateDatabaseBuffered creates a database that answers a write before its log entry is fsynced; it
	// keeps one copy, and rf and storage are as CreateDatabaseWithStorage's.
	CreateDatabaseBuffered(ctx context.Context, name string, rf int32, storage string) (ring.DatabaseInfo, error)
	// SyncDatabase makes every write answered to the database so far durable on every member and says
	// how many members confirmed.
	SyncDatabase(ctx context.Context, database string) (ring.DatabaseSync, error)
	// AlterDatabaseDurable makes a buffered database durable and confirms every member's log first.
	AlterDatabaseDurable(ctx context.Context, database string) (ring.DatabaseSync, error)
	// AlterDatabase raises a database's replication factor; the copies are made in the background, and
	// the answer says how many are ready and what the factor was.
	AlterDatabase(ctx context.Context, database string, rf int32) (ring.DatabaseAlter, error)
	// CreateBucket declares a bucket and every field.
	CreateBucket(ctx context.Context, database, name string, fields []ring.FieldDecl) (ring.BucketInfo, error)
	// CreateBucketExpiring is CreateBucket for a bucket with an expiry: expireField is the datetime field
	// its documents expire at, and a field's ExpirePath is a queue's element path.
	CreateBucketExpiring(ctx context.Context, database, name, expireField string, fields []ring.FieldDecl) (ring.BucketInfo, error)
	// AlterBucket adds and drops fields and returns the declaration in force afterwards.
	AlterBucket(ctx context.Context, database, name string, change ring.AlterChange) (ring.BucketInfo, error)
	// DropBucket drops a bucket and its documents. confirm is the name typed to confirm the drop; the
	// server refuses a confirm that is not the bucket's name.
	DropBucket(ctx context.Context, database, name, confirm string) error
	// DescribeBucket reads the declaration in force.
	DescribeBucket(ctx context.Context, database, name string) (ring.BucketInfo, error)
	// ShowBuckets lists one page of a database's buckets.
	ShowBuckets(ctx context.Context, database string, page ring.PageRequest) (ring.BucketPage, error)
	// ShowDatabases lists one page of the databases the session may see.
	ShowDatabases(ctx context.Context, page ring.PageRequest) (ring.DatabasePage, error)
	// DescribeDatabase reads a database's id and replication factor and one page of its buckets.
	DescribeDatabase(ctx context.Context, database string, page ring.PageRequest) (ring.DatabaseDescription, error)
	// DescribeNode reads the facts of the node the session is on, for the banner.
	DescribeNode(ctx context.Context) (ring.NodeDescription, error)
	// SeedingStatus lists one page of the slot pulls of the node the session is on.
	SeedingStatus(ctx context.Context, query ring.SeedingQuery) (ring.SeedingPage, error)
	// UpgradeStatus asks what every member of the cluster can run.
	UpgradeStatus(ctx context.Context) (ring.UpgradeReport, error)
	// Finalize moves the cluster version to the one given.
	Finalize(ctx context.Context, to int) (ring.MembershipResult, error)
	// SeedingRetry starts the pull of one slot again from a fresh cut.
	SeedingRetry(ctx context.Context, database string, slot int) error
	// SeedingForget removes the retired record of one slot and keeps its range. anyway forgets a
	// record although this node may hold the only copy of the slot's data.
	SeedingForget(ctx context.Context, database string, slot int, anyway bool) error
	// Join registers a running node as a member; the answer is the server's line.
	Join(ctx context.Context, id, addr, keyID string, witness bool) (ring.MembershipResult, error)
	// Promote makes a member a voter.
	Promote(ctx context.Context, id string) (ring.MembershipResult, error)
	// ReplaceNode brings back a down or dead member that lost its data, at its own address;
	// acceptLoss accepts losing the pairs only it held.
	ReplaceNode(ctx context.Context, id, addr, keyID string, acceptLoss bool) (ring.MembershipResult, error)
	// ClusterView reads the members and the epoch the node holds, for nodes and status.
	ClusterView(ctx context.Context) (*ring.Topology, error)
	// Bucket returns the handle the keyed statements run on.
	Bucket(database, name string) RingBucket
	RingUsers
}

// RingBucket is the part of a ring.Bucket the keyed statements use.
type RingBucket interface {
	// Info returns the bucket's declaration.
	Info(ctx context.Context) (ring.BucketInfo, error)
	// Insert adds a document; an existing id is refused.
	Insert(ctx context.Context, id string, doc ring.Doc, options ...ring.CallOption) (ring.WriteResult, error)
	// Upsert adds a document or replaces its scalar fields.
	Upsert(ctx context.Context, id string, doc ring.Doc, options ...ring.CallOption) (ring.WriteResult, error)
	// Update changes scalar fields of an existing document with MongoDB's operators.
	Update(ctx context.Context, id string, change ring.Update, options ...ring.CallOption) (ring.WriteResult, error)
	// Delete removes a document and its stores.
	Delete(ctx context.Context, id string, options ...ring.CallOption) (ring.WriteResult, error)
	// Get reads one document.
	Get(ctx context.Context, id string) (bson.Raw, error)
	// GetFields reads one document and returns _id_ and only the named scalar fields.
	GetFields(ctx context.Context, id string, fields []string) (bson.Raw, error)
	// Push appends to a fifoStore or lifoStore field.
	Push(ctx context.Context, id, field string, element any, options ...ring.CallOption) (ring.WriteResult, error)
	// Put stores an element under a key of a hashStore or btreeStore field.
	Put(ctx context.Context, id, field, key string, element any, options ...ring.CallOption) (ring.WriteResult, error)
	// Inc adds to the numbers of an element of a hashStore or btreeStore field, creating it.
	Inc(ctx context.Context, id, field, key string, increments map[string]any, options ...ring.CallOption) (ring.WriteResult, error)
	// IncAfter is Inc returning the element as it stands after the add.
	IncAfter(ctx context.Context, id, field, key string, increments map[string]any, options ...ring.CallOption) (bson.Raw, ring.WriteResult, error)
	// Pop removes the next element of a fifoStore or lifoStore field.
	Pop(ctx context.Context, id, field string, options ...ring.CallOption) (bson.Raw, error)
	// Take removes the element under a key of a hashStore or btreeStore field.
	Take(ctx context.Context, id, field, key string, options ...ring.CallOption) (bson.Raw, error)
	// PeekKeyed reads the next elements without removing them, with the keys of a heapStore's.
	PeekKeyed(ctx context.Context, id, field string, count int) (ring.ElementPage, error)
	// PopN removes up to n elements in one write.
	PopN(ctx context.Context, id, field string, n int, options ...ring.CallOption) ([]bson.Raw, error)
	// StoreGet reads one element of a hashStore, btreeStore or heapStore field by key.
	StoreGet(ctx context.Context, id, field, key string) (bson.Raw, error)
	// StoreList reads one page of a store field.
	StoreList(ctx context.Context, id, field string, limit int, after []byte) (ring.ElementPage, error)
	// StoreCount counts a store field's elements.
	StoreCount(ctx context.Context, id, field string) (int64, error)
	// Nearest reads the elements of a store field closest to a vector, best first, with their scores.
	Nearest(ctx context.Context, id, field string, query ring.NearestQuery) (ring.NearestResult, error)
	// Aggregate reads a maintained sum or count of a store field, or describes them all.
	Aggregate(ctx context.Context, id, field string, query ring.AggregateQuery) (ring.AggregatePage, error)
	// LeaseGet reads the messages a lease still holds.
	LeaseGet(ctx context.Context, id, field string, lease [16]byte) (ring.LeaseRead, error)
	// Claim leases messages from a fifoStore or lifoStore field.
	Claim(ctx context.Context, id, field string, count int, options ...ring.CallOption) (ring.Lease, error)
	// Ack confirms a lease.
	Ack(ctx context.Context, id, field string, lease [16]byte, options ...ring.CallOption) (ring.LeaseChange, error)
	// Release gives a lease back.
	Release(ctx context.Context, id, field string, lease [16]byte, options ...ring.CallOption) (ring.LeaseChange, error)
	// Extend moves a live lease's deadline.
	Extend(ctx context.Context, id, field string, lease [16]byte, leaseMs int64, options ...ring.CallOption) (ring.LeaseChange, error)
	// List reads one page of the bucket's documents.
	List(ctx context.Context, filter any, page ring.PageRequest) (ring.EntryPage, error)
	// Count counts the bucket's documents.
	Count(ctx context.Context, filter any) (int64, error)
}

// RingUsers is the part of a ring.Client the user and role statements use. A new password is
// handed to CreateUser or AlterUser, which derive the credential in this process and send only
// that.
type RingUsers interface {
	// CreateUser creates an account; expectDropSeq is the DropSeq of the user list read before it.
	CreateUser(ctx context.Context, name, password string, roles []ring.UserGrant, expectDropSeq int64, options ...ring.CallOption) (ring.UserResult, error)
	// AlterUser changes an account's password, enabled flag or whole role list.
	AlterUser(ctx context.Context, name string, change ring.UserChange, options ...ring.CallOption) (ring.UserResult, error)
	// DropUser removes an account.
	DropUser(ctx context.Context, name string, expectSeq *int64, options ...ring.CallOption) (ring.UserResult, error)
	// GrantRole adds one grant.
	GrantRole(ctx context.Context, name string, grant ring.UserGrant, expectSeq *int64, options ...ring.CallOption) (ring.UserResult, error)
	// RevokeRole removes one grant.
	RevokeRole(ctx context.Context, name string, grant ring.UserGrant, expectSeq *int64, options ...ring.CallOption) (ring.UserResult, error)
	// ShowUsers lists the accounts with the store's revision and drop fence.
	ShowUsers(ctx context.Context) (ring.UserList, error)
	// DescribeUser reads one account and the drop fence.
	DescribeUser(ctx context.Context, name string) (ring.UserDescription, error)
	// PasswordMinLength is the server's minimum new password length, as it reported at login.
	PasswordMinLength() int
}

// RingWaitingAPI is optionally implemented by a RingAPI that can read describe_node's waiting
// members through the in-repo decoder. The pinned driver drops the top-level waiting members it
// does not know, so a real session supplies this reader beside the driver; it returns the whole
// node description from the one request, so status never mixes two describe_node moments.
type RingWaitingAPI interface {
	DescribeNodeWithWaiting(ctx context.Context) (ring.NodeDescription, cluster.CatchUp, bool, error)
}

// ringConnection adapts a *ring.Client to RingAPI. The user and role statements run on the
// embedded client itself, over the session's own connection pool: one login per session.
type ringConnection struct {
	*ring.Client
	waiting RingWaitingAPI
}

// DescribeNodeWithWaiting reads describe_node and catch_up's waiting members through the in-repo
// decoder when the adapter was given one; otherwise it reports them absent so the driver's
// catch_up is used.
func (c ringConnection) DescribeNodeWithWaiting(ctx context.Context) (ring.NodeDescription, cluster.CatchUp, bool, error) {
	if c.waiting == nil {
		return ring.NodeDescription{}, cluster.CatchUp{}, false, nil
	}
	return c.waiting.DescribeNodeWithWaiting(ctx)
}

// The embedded client serves RingUsers with no adapter methods.
var _ RingAPI = ringConnection{}

// DescribeNode reads the node's facts from the connected driver client; without a client it
// refuses instead of panicking, so status reports the missing connection.
func (c ringConnection) DescribeNode(ctx context.Context) (ring.NodeDescription, error) {
	if c.Client == nil {
		return ring.NodeDescription{}, errors.New("this CLI has no connected ring client: connect to a node before asking for status or nodes")
	}
	return c.Client.DescribeNode(ctx)
}

// Bucket returns the client's bucket handle as a RingBucket.
func (c ringConnection) Bucket(database, name string) RingBucket {
	return c.Client.Bucket(database, name)
}

// ClusterView asks the node for its topology without holding an earlier view.
func (c ringConnection) ClusterView(ctx context.Context) (*ring.Topology, error) {
	return c.Topology(ctx, nil)
}

// Join registers a running node; the driver's call takes the key id the operator gave.
func (c ringConnection) Join(ctx context.Context, id, addr, keyID string, witness bool) (ring.MembershipResult, error) {
	return c.JoinWithKey(ctx, id, addr, keyID, witness)
}

// ReplaceNode brings a member back at its own address.
func (c ringConnection) ReplaceNode(ctx context.Context, id, addr, keyID string, acceptLoss bool) (ring.MembershipResult, error) {
	return c.ReplaceNodeWithKey(ctx, id, addr, keyID, acceptLoss)
}

// NewRingAPI wraps a connected driver client for a RingSession.
func NewRingAPI(client *ring.Client) RingAPI {
	return ringConnection{Client: client}
}

// NewRingAPIWithWaiting wraps a connected driver client and the in-repo reader of describe_node's
// waiting members.
func NewRingAPIWithWaiting(client *ring.Client, waiting RingWaitingAPI) RingAPI {
	return ringConnection{Client: client, waiting: waiting}
}
