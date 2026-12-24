package cli

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-go/ring"
	"github.com/hoarddb/hoarddb-server/version"
)

// A server of an older release answers a request it does not know with one of three
// refusals: an admin command it does not have (cluster/wire/ringadmin.go), a keyed request
// class it does not have (cluster/wire/ringkeyed.go:ringClassRefusal), or an opcode it does
// not have (server/dispatch.go:dispatch). The client sends protocol_version 0, so no version
// exchange fails first: the mismatch shows on the request.
var unknownRequestRefusals = []string{
	"is not an admin command",
	"is neither a write",
	"unsupported opcode",
}

// isUnknownRequestRefusal reports whether err is a server saying it does not know the request.
func isUnknownRequestRefusal(err error) bool {
	text := err.Error()
	for _, refusal := range unknownRequestRefusals {
		if strings.Contains(text, refusal) {
			return true
		}
	}
	return false
}

// oldServerRefusalFormat is the refusal of a dump whose server cannot answer a request the
// dump needs: the run stops, leaves no file and names the dump that server can take.
// The run's closing sentence says that no file was written, so the format does not repeat it.
const oldServerRefusalFormat = "This server (%s) does not answer %s, which hoarddb %s needs to dump %s. Dump it with the hoarddb that came with that server; that file leaves out %s"

// ringDumpOldServerGuard is the dump's source with every call's unknown-request refusal turned
// into the old-server refusal, exit 2, naming the request and what it reads. versions is
// filled from the source record's servers once they are known.
type ringDumpOldServerGuard struct {
	inner    ringDumpSource
	versions *string
}

// refuse maps err when it is an unknown-request refusal and returns it unchanged otherwise.
func (g ringDumpOldServerGuard) refuse(err error, request, what string) error {
	if err == nil || !isUnknownRequestRefusal(err) {
		return err
	}
	versions := "version unknown"
	if *g.versions != "" {
		versions = *g.versions
	}
	return &RingError{Exit: ExitRefused, Err: err, Message: fmt.Sprintf(oldServerRefusalFormat,
		terminalSafeText(versions), request, version.Version, what, what)}
}

// ShowDatabases guards show_databases.
func (g ringDumpOldServerGuard) ShowDatabases(ctx context.Context, page ring.PageRequest) (ring.DatabasePage, error) {
	listed, err := g.inner.ShowDatabases(ctx, page)
	return listed, g.refuse(err, "show_databases", "the list of databases")
}

// DescribeDatabase guards describe_database.
func (g ringDumpOldServerGuard) DescribeDatabase(ctx context.Context, database string, page ring.PageRequest) (ring.DatabaseDescription, error) {
	described, err := g.inner.DescribeDatabase(ctx, database, page)
	return described, g.refuse(err, "describe_database", "each database's copies and storage")
}

// ShowBuckets guards show_buckets.
func (g ringDumpOldServerGuard) ShowBuckets(ctx context.Context, database string, page ring.PageRequest) (ring.BucketPage, error) {
	listed, err := g.inner.ShowBuckets(ctx, database, page)
	return listed, g.refuse(err, "show_buckets", "the list of buckets")
}

// DescribeBucket guards describe_bucket.
func (g ringDumpOldServerGuard) DescribeBucket(ctx context.Context, database, bucket string) (ring.BucketInfo, error) {
	described, err := g.inner.DescribeBucket(ctx, database, bucket)
	return described, g.refuse(err, "describe_bucket", "each bucket's declaration")
}

// ListDocuments guards the document list.
func (g ringDumpOldServerGuard) ListDocuments(ctx context.Context, database, bucket string, page ring.PageRequest) (ring.EntryPage, error) {
	listed, err := g.inner.ListDocuments(ctx, database, bucket, page)
	return listed, g.refuse(err, "the document list", "the documents")
}

// StoreList guards the store list.
func (g ringDumpOldServerGuard) StoreList(ctx context.Context, database, bucket, id, field string, limit int, after []byte) (ring.ElementPage, error) {
	listed, err := g.inner.StoreList(ctx, database, bucket, id, field, limit, after)
	return listed, g.refuse(err, "the store list", "the store elements")
}

// GetDocument guards the get.
func (g ringDumpOldServerGuard) GetDocument(ctx context.Context, database, bucket, id string) (bson.Raw, error) {
	body, err := g.inner.GetDocument(ctx, database, bucket, id)
	return body, g.refuse(err, "the document get", "the documents")
}

// StoreCount guards the store count.
func (g ringDumpOldServerGuard) StoreCount(ctx context.Context, database, bucket, id, field string) (int64, error) {
	count, err := g.inner.StoreCount(ctx, database, bucket, id, field)
	return count, g.refuse(err, "the store count", "the queue fields' contents")
}

// AckLease guards the ack.
func (g ringDumpOldServerGuard) AckLease(ctx context.Context, database, bucket, id, field string, lease [16]byte) error {
	return g.refuse(g.inner.AckLease(ctx, database, bucket, id, field, lease), "ack", "the queue fields' contents")
}

// DescribeServers guards describe_node and records the releases the members run, which every
// later refusal names.
func (g ringDumpOldServerGuard) DescribeServers(ctx context.Context) ([]dumpServer, int32, error) {
	servers, clusterVersion, err := g.inner.DescribeServers(ctx)
	if err != nil {
		return nil, 0, g.refuse(err, "describe_node", "the list of members the file was read from")
	}
	var releases []string
	for _, server := range servers {
		if !slices.Contains(releases, server.Version) {
			releases = append(releases, server.Version)
		}
	}
	*g.versions = strings.Join(releases, " and ")
	return servers, clusterVersion, nil
}

// OpenSnapshot guards dump_open.
func (g ringDumpOldServerGuard) OpenSnapshot(ctx context.Context, databases []string) (dumpSnapshot, error) {
	snapshot, err := g.inner.OpenSnapshot(ctx, databases)
	return snapshot, g.refuse(err, "dump_open", "each node's data from one moment")
}

// KeepSnapshot needs no guard: the server that answered dump_open knows it.
func (g ringDumpOldServerGuard) KeepSnapshot(ctx context.Context, id [16]byte) error {
	return g.inner.KeepSnapshot(ctx, id)
}

// CloseSnapshot needs no guard: the server that answered dump_open knows it.
func (g ringDumpOldServerGuard) CloseSnapshot(ctx context.Context, id [16]byte) error {
	return g.inner.CloseSnapshot(ctx, id)
}

// Through guards the reads of the session.
func (g ringDumpOldServerGuard) Through(id [16]byte) ringDumpSource {
	g.inner = g.inner.Through(id)
	return g
}
