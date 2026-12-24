package cli

import (
	"context"
	"fmt"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-go/ring"
)

// ringDumpSource is every ring call a dump makes, in one place, so a test can answer them
// without a server and check how often each was called. It gains one method per step of
// the slice: Da2 needs the database and bucket listings and the two declarations. The
// methods take exactly what a dump has, and the implementations here are one line each
// over ring.
type ringDumpSource interface {
	// ShowDatabases is one page of the databases this session may see.
	ShowDatabases(ctx context.Context, page ring.PageRequest) (ring.DatabasePage, error)
	// DescribeDatabase is a database's replication factor and storage, and one page of its
	// buckets, which the dump ignores.
	DescribeDatabase(ctx context.Context, database string, page ring.PageRequest) (ring.DatabaseDescription, error)
	// ShowBuckets is one page of the buckets of database.
	ShowBuckets(ctx context.Context, database string, page ring.PageRequest) (ring.BucketPage, error)
	// DescribeBucket is the declaration in force of one bucket.
	DescribeBucket(ctx context.Context, database, bucket string) (ring.BucketInfo, error)
	// ListDocuments is one page of the documents of a bucket, with the fields the request
	// projects; a nil filter lists every document.
	ListDocuments(ctx context.Context, database, bucket string, page ring.PageRequest) (ring.EntryPage, error)
	// StoreList is one page of one store field of one document, in the store's own order;
	// the dump follows its cursor until More is false.
	StoreList(ctx context.Context, database, bucket, id, field string, limit int, after []byte) (ring.ElementPage, error)
	// GetDocument reads one document by id, in one frame. The dump uses it only for a page
	// whose list was refused as over the ceiling.
	GetDocument(ctx context.Context, database, bucket, id string) (bson.Raw, error)
	// StoreCount is how many elements a store field holds now; --settle-queues reads it
	// after each ack.
	StoreCount(ctx context.Context, database, bucket, id, field string) (int64, error)
	// AckLease acknowledges a lease id nobody issued on a queue field. The ring answers
	// "unknown" and removes nothing, but runs the field's return step first, which is the
	// only way a 1.1 client can make due leases give their messages back.
	AckLease(ctx context.Context, database, bucket, id, field string, lease [16]byte) error
	// DescribeServers is every member the dump reads, in member id order, with the release
	// each runs: the source record's servers. describe_node answers for the member it is sent to,
	// so a cluster needs one call per member. clusterVersion is the highest any of them has
	// applied: a version is committed before a member applies it, and it never goes back.
	DescribeServers(ctx context.Context) (servers []dumpServer, clusterVersion int32, err error)
	// OpenSnapshot opens a dump session on every data member over databases, or over every database
	// the user can read when it is nil.
	OpenSnapshot(ctx context.Context, databases []string) (dumpSnapshot, error)
	// KeepSnapshot resets the session's idle time on every member that holds it.
	KeepSnapshot(ctx context.Context, id [16]byte) error
	// CloseSnapshot ends the session.
	CloseSnapshot(ctx context.Context, id [16]byte) error
	// Through is the same source with ListDocuments, StoreList and GetDocument answered from the
	// session's snapshot. Declarations have no snapshot and are read as they are now.
	Through(id [16]byte) ringDumpSource
}

// dumpBucketReads is the three reads of a bucket that a snapshot can answer.
type dumpBucketReads interface {
	List(ctx context.Context, filter any, page ring.PageRequest) (ring.EntryPage, error)
	Get(ctx context.Context, id string) (bson.Raw, error)
	StoreList(ctx context.Context, id, field string, limit int, after []byte) (ring.ElementPage, error)
}

// ringClientSource is the ring itself: one client, one line per method.
type ringClientSource struct {
	client *ring.Client
	// snapshot is the session the reads go through, all zeros for none.
	snapshot [16]byte
}

// reads is a bucket through the source's snapshot, when it has one.
func (s ringClientSource) reads(database, bucket string) dumpBucketReads {
	return bucketReads(s.client.Bucket(database, bucket), s.snapshot)
}

// OpenSnapshot opens a dump session through the client.
func (s ringClientSource) OpenSnapshot(ctx context.Context, databases []string) (dumpSnapshot, error) {
	return openDriverSnapshot(ctx, s.client, databases)
}

// KeepSnapshot sends one keepalive.
func (s ringClientSource) KeepSnapshot(ctx context.Context, id [16]byte) error {
	return keepDriverSnapshot(ctx, s.client, id)
}

// CloseSnapshot ends the session.
func (s ringClientSource) CloseSnapshot(ctx context.Context, id [16]byte) error {
	return closeDriverSnapshot(ctx, s.client, id)
}

// Through is the source reading through the session.
func (s ringClientSource) Through(id [16]byte) ringDumpSource {
	s.snapshot = id
	return s
}

// ShowDatabases is one page of the databases this session may see. The server leaves out
// the databases the user may not see (cluster/wire/ringadmin_serve.go:ringServer.showDatabases),
// so the dump is a subset by construction and its report says so.
func (s ringClientSource) ShowDatabases(ctx context.Context, page ring.PageRequest) (ring.DatabasePage, error) {
	return s.client.ShowDatabases(ctx, page)
}

// DescribeDatabase reads a database's replication factor and storage. The bucket page in
// the reply is not used: ShowBuckets pages the buckets where a dropping one is named.
func (s ringClientSource) DescribeDatabase(ctx context.Context, database string, page ring.PageRequest) (ring.DatabaseDescription, error) {
	return s.client.DescribeDatabase(ctx, database, page)
}

// ShowBuckets is one page of the buckets of database, in the server's name-slot order.
func (s ringClientSource) ShowBuckets(ctx context.Context, database string, page ring.PageRequest) (ring.BucketPage, error) {
	return s.client.ShowBuckets(ctx, database, page)
}

// DescribeBucket reads the declaration in force, which the dump writes as the bucket
// record and the later steps read the documents with.
func (s ringClientSource) DescribeBucket(ctx context.Context, database, bucket string) (ring.BucketInfo, error) {
	return s.client.DescribeBucket(ctx, database, bucket)
}

// ListDocuments is one page of a bucket's documents. The filter is nil: a dump carries
// every document the bucket holds.
//
// An empty Fields cannot go on the wire: cluster/wire.EncodeRingList refuses it before it
// is sent ("fields is empty. Send at least one field name ... or leave fields out to get
// every field", cluster/wire/projection.go:checkFieldNames), so a request that names no
// scalar field is sent with the member left out. The node then answers every field, store
// markers included, and the dump drops those members by name from the declaration
// (cli/ringdump_docs.go:ringDumpDocumentBody): the fallback.
func (s ringClientSource) ListDocuments(ctx context.Context, database, bucket string, page ring.PageRequest) (ring.EntryPage, error) {
	if len(page.Fields) == 0 {
		page.Fields = nil
	}
	return s.reads(database, bucket).List(ctx, nil, page)
}

// DescribeServers is the one server the client is connected to.
func (s ringClientSource) DescribeServers(ctx context.Context) ([]dumpServer, int32, error) {
	node, err := s.client.DescribeNode(ctx)
	if err != nil {
		return nil, 0, fmt.Errorf("asking the server which member it is: %w", err)
	}
	return []dumpServer{{ID: node.NodeID, Version: node.Version}}, node.ClusterVersion, nil
}

// StoreList is one page of a store field of a document, read through the bucket the dump
// enumerated. The store's own order is the order the dump records; a fifoStore and a
// lifoStore list in arrival order.
func (s ringClientSource) StoreList(ctx context.Context, database, bucket, id, field string, limit int, after []byte) (ring.ElementPage, error) {
	return s.reads(database, bucket).StoreList(ctx, id, field, limit, after)
}

// StoreCount is the field's element count, read through the connection the operator dialled:
// a keyed read is forwarded to the entity's owner.
func (s ringClientSource) StoreCount(ctx context.Context, database, bucket, id, field string) (int64, error) {
	return s.client.Bucket(database, bucket).StoreCount(ctx, id, field)
}

// AckLease sends the ack of an unissued lease; its answer (unknown) carries nothing the settle needs.
func (s ringClientSource) AckLease(ctx context.Context, database, bucket, id, field string, lease [16]byte) error {
	_, err := s.client.Bucket(database, bucket).Ack(ctx, id, field, lease)
	return err
}

// GetDocument reads one document by key through the connection the operator dialled, which
// forwards it to the owner.
func (s ringClientSource) GetDocument(ctx context.Context, database, bucket, id string) (bson.Raw, error) {
	return s.reads(database, bucket).Get(ctx, id)
}
