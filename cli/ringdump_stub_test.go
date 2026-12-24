package cli

import (
	"bytes"
	"context"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"
	ringwire "github.com/hoarddb/hoarddb-wire"

	"github.com/hoarddb/hoarddb-go/ring"
	"github.com/hoarddb/hoarddb-server/cluster"
)

// belowDumpSnapshotVersion is the last cluster version whose dump reads without a snapshot.
var belowDumpSnapshotVersion = int32(cluster.FeatureDumpSnapshot.Level) - 1

// dumpStub answers the dump's ring calls from scripted pages and declarations, so a test
// can run the verb without a server and count what it asked for. It grows one method per
// step of the slice.
type dumpStub struct {
	// databasePages are served in order; the cursor of a page names the next.
	databasePages []ring.DatabasePage
	// bucketPages are served per database, in order, the same way.
	bucketPages map[string][]ring.BucketPage
	// descriptions answer DescribeDatabase, by database name.
	descriptions map[string]ring.DatabaseDescription
	// declarations answer DescribeBucket, by "database/bucket".
	declarations map[string]ring.BucketInfo
	// documentPages are served per bucket, in order, the same way as the listings.
	documentPages map[string][]ring.EntryPage
	// elementPages are served per "<db>/<bucket>/<id>/<field>", in order, the same way.
	elementPages map[string][]ring.ElementPage
	// failures answer a call instead of its scripted answer, by the key the call is logged
	// under: "ShowDatabases", "DescribeDatabase <db>", "ShowBuckets <db>",
	// "DescribeBucket <db>/<bucket>", "ListDocuments <db>/<bucket>",
	// "StoreList <db>/<bucket>/<id>/<field>".
	failures map[string]error
	// failuresFirst makes the calls of a key answer a scripted error for a while and then
	// answer normally, so a test can have a page refused and then served. It is a second
	// table rather than a field of failures because a refusal that passes is a different
	// answer from a key that always fails.
	failuresFirst map[string]failFirst
	// beforeStoreList runs with a StoreList call's arguments before its answer, so a test
	// can act at that moment: a write that lands between an entity's List entry and its
	// store chain, or a Ctrl-C in the middle of a chain. A parallel dump calls it from
	// several goroutines at once, so a hook that blocks or records anything guards itself.
	beforeStoreList func(database, bucket, id, field string)
	// elementPageSource, when set, answers a StoreList call with a page it builds on demand
	// from the field's key and the cursor asked for, instead of the scripted table. The
	// size-gated memory tests of step Db3 generate their elements here, so the stub does
	// not hold the hundreds of megabytes it serves. A page it returns carries its own More
	// and Cursor.
	elementPageSource func(key string, after []byte) (ring.ElementPage, error)
	// servers answers DescribeServers; nil answers one member, stubDumpServer.
	servers []dumpServer
	// clusterVersion is the cluster version the members report; 0 is the first that has dump snapshots.
	clusterVersion int32
	// storeCounts answers StoreCount per "<db>/<bucket>/<id>/<field>": the counts in order, the
	// last one repeating, so a settle loop reads a scripted sequence.
	storeCounts map[string][]int64
	// unprojectedTooLarge answers a ListDocuments of a "<db>/<bucket>" that does not project
	// exactly the id with the error, as a page whose first document is over the ceiling does.
	unprojectedTooLarge map[string]error
	// documents answers GetDocument by "<db>/<bucket>/<id>"; a missing one is NOT_FOUND.
	documents map[string]bson.Raw
	// beforeGetDocument runs with a GetDocument call's key before its answer.
	beforeGetDocument func(key string)
	// describeHook, when set, may answer DescribeBucket instead of the table: call is the
	// 1-based count of calls for that bucket, and ok says the hook answered.
	describeHook  func(database, bucket string, call int) (info ring.BucketInfo, err error, ok bool)
	describeCalls map[string]int
	// storeCountFailAt makes the nth (1-based) StoreCount of a "<db>/<bucket>/<id>/<field>" answer
	// storeCountErr, and the others normally.
	storeCountFailAt map[string]int
	storeCountErr    error
	storeCountCalls  map[string]int
	// storeCountFn, when set, answers StoreCount instead of the table.
	storeCountFn func(key string) int64
	// snapshot is the dump snapshot the stub serves; nil serves one that never fails.
	snapshot *dumpStubSnapshot
	// mu guards calls and the logs in it: a dump with --parallel N reads N entities at
	// once, so every counter and every log below is touched from several goroutines.
	mu    sync.Mutex
	calls dumpStubCalls
}

// callCounts returns a copy of what the dump asked the stub for, so a test can read it
// while a parallel dump is still running.
func (s *dumpStub) callCounts() dumpStubCalls {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls
}

// failFirst is one key's scripted refusals: skip calls answer normally, the next count
// calls answer err, and every later call answers its page. skip is what lets a test refuse
// a chain's second page rather than its first.
type failFirst struct {
	skip  int
	count int
	err   error
}

// firstFailure is the error one call of key must answer with, and it consumes one of the
// key's scripted refusals. The caller holds the stub's mutex.
func (s *dumpStub) firstFailure(key string) error {
	scripted, scriptedAny := s.failuresFirst[key]
	if !scriptedAny {
		return nil
	}
	if scripted.skip > 0 {
		scripted.skip--
		s.failuresFirst[key] = scripted
		return nil
	}
	if scripted.count <= 0 {
		return nil
	}
	scripted.count--
	s.failuresFirst[key] = scripted
	return scripted.err
}

// dumpStubCalls counts what the dump asked the stub for, so a test can pin that the dump
// reads one page at a time and never asks about a bucket it must skip.
type dumpStubCalls struct {
	ShowDatabases, DescribeDatabase, ShowBuckets, DescribeBucket int
	// describedDatabases is every database DescribeDatabase was called for, in order.
	describedDatabases []string
	// largestBucketPage is the most buckets one ShowBuckets answer held.
	largestBucketPage int
	ListDocuments     int
	// documentFields is the Fields of every ListDocuments request, in order.
	documentFields [][]string
	// documentLimits is the Limit of every ListDocuments request, in order.
	documentLimits []int32
	// documentAfters is the cursor of every ListDocuments request, in order, so a test can
	// check that a retried page was asked for with the cursor the refusal was given.
	documentAfters [][]byte
	// largestDocumentPage is the most documents one ListDocuments answer held.
	largestDocumentPage int
	// StoreList is how many element pages the dump asked for, over every field.
	StoreList int
	// storeListFields is "<db>/<bucket>/<id>/<field>" of every StoreList request, in order.
	storeListFields []string
	// storeListLimits is the Limit of every StoreList request, in order.
	storeListLimits []int
	// storeListAfters is the cursor of every StoreList request, in order.
	storeListAfters [][]byte
	// documentGets is "<db>/<bucket>/<id>" of every GetDocument request, in order.
	documentGets []string
	// acks is "<db>/<bucket>/<id>/<field>" of every AckLease request, in order.
	acks []string
	// storeCounts is how many StoreCount requests were made.
	storeCounts int
}

// acksFor is how many acks were sent to one store field.
func (c dumpStubCalls) acksFor(key string) int {
	count := 0
	for _, asked := range c.acks {
		if asked == key {
			count++
		}
	}
	return count
}

// storeListCallsFor is how many pages the dump asked the stub for one store field.
func (c dumpStubCalls) storeListCallsFor(key string) int {
	count := 0
	for _, asked := range c.storeListFields {
		if asked == key {
			count++
		}
	}
	return count
}

// ShowDatabases answers one scripted page.
func (s *dumpStub) ShowDatabases(ctx context.Context, page ring.PageRequest) (ring.DatabasePage, error) {
	if err := ctx.Err(); err != nil {
		return ring.DatabasePage{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls.ShowDatabases++
	if err := s.failures["ShowDatabases"]; err != nil {
		return ring.DatabasePage{}, err
	}
	if len(s.databasePages) == 0 {
		return ring.DatabasePage{}, nil
	}
	index, err := dumpStubPageIndex(page.Cursor, len(s.databasePages), "databases")
	if err != nil {
		return ring.DatabasePage{}, err
	}
	return s.databasePages[index], nil
}

// stubDumpServer is the member a stub with no scripted servers says the dump read.
var stubDumpServer = dumpServer{ID: "stub-node", Version: "devel"}

// DescribeServers answers the scripted members, or the one stub member.
func (s *dumpStub) DescribeServers(ctx context.Context) ([]dumpServer, int32, error) {
	if err := ctx.Err(); err != nil {
		return nil, 0, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.failures["DescribeServers"]; err != nil {
		return nil, 0, err
	}
	clusterVersion := s.clusterVersion
	if clusterVersion == 0 {
		clusterVersion = int32(cluster.FeatureDumpSnapshot.Level)
	}
	if s.servers == nil {
		return []dumpServer{stubDumpServer}, clusterVersion, nil
	}
	return s.servers, clusterVersion, nil
}

// DescribeDatabase answers with the scripted description.
func (s *dumpStub) DescribeDatabase(ctx context.Context, name string, _ ring.PageRequest) (ring.DatabaseDescription, error) {
	if err := ctx.Err(); err != nil {
		return ring.DatabaseDescription{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls.DescribeDatabase++
	s.calls.describedDatabases = append(s.calls.describedDatabases, name)
	if err := s.failures["DescribeDatabase "+name]; err != nil {
		return ring.DatabaseDescription{}, err
	}
	description, scripted := s.descriptions[name]
	if !scripted {
		return ring.DatabaseDescription{}, &ring.Error{Code: ringwire.CodeNotFound,
			Message: fmt.Sprintf("database %q not found. Run 'show databases' to list what exists.", name)}
	}
	return description, nil
}

// ShowBuckets answers one scripted page of the database. A database the stub was given no
// page for holds no bucket, as an empty database on the ring does.
func (s *dumpStub) ShowBuckets(ctx context.Context, database string, page ring.PageRequest) (ring.BucketPage, error) {
	if err := ctx.Err(); err != nil {
		return ring.BucketPage{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls.ShowBuckets++
	if err := s.failures["ShowBuckets "+database]; err != nil {
		return ring.BucketPage{}, err
	}
	pages := s.bucketPages[database]
	if len(pages) == 0 {
		return ring.BucketPage{}, nil
	}
	index, err := dumpStubPageIndex(page.Cursor, len(pages), "the buckets of "+database)
	if err != nil {
		return ring.BucketPage{}, err
	}
	if held := len(pages[index].Buckets); held > s.calls.largestBucketPage {
		s.calls.largestBucketPage = held
	}
	return pages[index], nil
}

// DescribeBucket answers with the scripted declaration.
func (s *dumpStub) DescribeBucket(ctx context.Context, database, bucket string) (ring.BucketInfo, error) {
	if err := ctx.Err(); err != nil {
		return ring.BucketInfo{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls.DescribeBucket++
	if s.describeHook != nil {
		if s.describeCalls == nil {
			s.describeCalls = map[string]int{}
		}
		s.describeCalls[database+"/"+bucket]++
		if info, err, ok := s.describeHook(database, bucket, s.describeCalls[database+"/"+bucket]); ok {
			return info, err
		}
	}
	if err := s.failures["DescribeBucket "+database+"/"+bucket]; err != nil {
		return ring.BucketInfo{}, err
	}
	declaration, scripted := s.declarations[database+"/"+bucket]
	if !scripted {
		return ring.BucketInfo{}, &ring.Error{Code: ringwire.CodeNotFound,
			Message: fmt.Sprintf("Bucket %q not found in database %q. Run 'show buckets in %s' to list what exists.", bucket, database, database)}
	}
	return declaration, nil
}

// ListDocuments answers one scripted page of a bucket's documents. A bucket the stub was
// given no page for holds no document, as an empty bucket on the ring does.
func (s *dumpStub) ListDocuments(ctx context.Context, database, bucket string, page ring.PageRequest) (ring.EntryPage, error) {
	s.noteUnpinned()
	return s.listDocuments(ctx, database, bucket, page)
}

func (s *dumpStub) listDocuments(ctx context.Context, database, bucket string, page ring.PageRequest) (ring.EntryPage, error) {
	if err := ctx.Err(); err != nil {
		return ring.EntryPage{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls.ListDocuments++
	s.calls.documentFields = append(s.calls.documentFields, page.Fields)
	s.calls.documentLimits = append(s.calls.documentLimits, page.Limit)
	s.calls.documentAfters = append(s.calls.documentAfters, page.Cursor)
	if tooLarge := s.unprojectedTooLarge[database+"/"+bucket]; tooLarge != nil && !slices.Equal(page.Fields, []string{"_id_"}) {
		return ring.EntryPage{}, tooLarge
	}
	if err := s.failures["ListDocuments "+database+"/"+bucket]; err != nil {
		return ring.EntryPage{}, err
	}
	if err := s.firstFailure("ListDocuments " + database + "/" + bucket); err != nil {
		return ring.EntryPage{}, err
	}
	pages := s.documentPages[database+"/"+bucket]
	if len(pages) == 0 {
		return ring.EntryPage{}, nil
	}
	index, err := dumpStubPageIndex(page.Cursor, len(pages), "the documents of "+database+"."+bucket)
	if err != nil {
		return ring.EntryPage{}, err
	}
	if held := len(pages[index].Entries); held > s.calls.largestDocumentPage {
		s.calls.largestDocumentPage = held
	}
	return pages[index], nil
}

// StoreList answers one scripted page of a store field of a document. A field the stub was
// given no page for holds no element, as an empty store on the ring does.
func (s *dumpStub) StoreList(ctx context.Context, database, bucket, id, field string, limit int, after []byte) (ring.ElementPage, error) {
	s.noteUnpinned()
	return s.storeList(ctx, database, bucket, id, field, limit, after)
}

func (s *dumpStub) storeList(ctx context.Context, database, bucket, id, field string, limit int, after []byte) (ring.ElementPage, error) {
	if err := ctx.Err(); err != nil {
		return ring.ElementPage{}, err
	}
	if s.beforeStoreList != nil {
		s.beforeStoreList(database, bucket, id, field)
	}
	key := database + "/" + bucket + "/" + id + "/" + field
	// The lazy source builds its page before the lock is taken: building one is the slow
	// part of a large test, and two workers must be able to build their pages at once.
	var generated ring.ElementPage
	var sourceErr error
	if s.elementPageSource != nil {
		generated, sourceErr = s.elementPageSource(key, after)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls.StoreList++
	s.calls.storeListFields = append(s.calls.storeListFields, key)
	s.calls.storeListLimits = append(s.calls.storeListLimits, limit)
	s.calls.storeListAfters = append(s.calls.storeListAfters, after)
	if err := s.failures["StoreList "+key]; err != nil {
		return ring.ElementPage{}, err
	}
	if err := s.firstFailure("StoreList " + key); err != nil {
		return ring.ElementPage{}, err
	}
	if sourceErr != nil {
		return ring.ElementPage{}, sourceErr
	}
	if s.elementPageSource != nil {
		return generated, nil
	}
	pages := s.elementPages[key]
	if len(pages) == 0 {
		return ring.ElementPage{}, nil
	}
	index, err := dumpStubPageIndex(after, len(pages), "the elements of "+key)
	if err != nil {
		return ring.ElementPage{}, err
	}
	return pages[index], nil
}

// dumpStubElementPages splits one store field's elements into pages of size, carrying the
// cursor of the page after each, and keeps the keys and priorities lined up with their
// elements.
func dumpStubElementPages(page ring.ElementPage, size int) []ring.ElementPage {
	pages := make([]ring.ElementPage, 0, (len(page.Elements)+size-1)/size)
	for start := 0; start < len(page.Elements); start += size {
		end := start + size
		if end > len(page.Elements) {
			end = len(page.Elements)
		}
		sliced := ring.ElementPage{Elements: page.Elements[start:end]}
		if len(page.Keys) == len(page.Elements) {
			sliced.Keys = page.Keys[start:end]
		}
		if len(page.Priorities) == len(page.Elements) {
			sliced.Priorities = page.Priorities[start:end]
		}
		pages = append(pages, sliced)
	}
	for index := range pages {
		pages[index].More = index+1 < len(pages)
		if pages[index].More {
			pages[index].Cursor = []byte{byte(index + 1)}
		}
	}
	return pages
}

// dumpStubDocumentPages is dumpStubBucketPages for one bucket's documents.
func dumpStubDocumentPages(entries []ring.Entry, size int) []ring.EntryPage {
	pages := make([]ring.EntryPage, 0, (len(entries)+size-1)/size)
	for start := 0; start < len(entries); start += size {
		end := start + size
		if end > len(entries) {
			end = len(entries)
		}
		pages = append(pages, ring.EntryPage{Entries: entries[start:end]})
	}
	for index := range pages {
		pages[index].More = index+1 < len(pages)
		if pages[index].More {
			pages[index].Cursor = []byte{byte(index + 1)}
		}
	}
	return pages
}

// dumpStubPageIndex reads the page a cursor names. A cursor the stub never issued is an
// error, so a dump that forgets to follow the cursor fails the test instead of silently
// reading the first page again.
func dumpStubPageIndex(cursor []byte, pages int, what string) (int, error) {
	if len(cursor) == 0 {
		return 0, nil
	}
	if len(cursor) != 1 || int(cursor[0]) >= pages {
		return 0, fmt.Errorf("the dump asked for %s with a cursor of %d bytes the stub never issued for its %d pages", what, len(cursor), pages)
	}
	return int(cursor[0]), nil
}

// dumpStubDatabasePages splits databases into pages of size, each carrying the cursor of
// the page after it, so the dump's loop follows cursors as it does against a server.
func dumpStubDatabasePages(databases []ring.DatabaseSummary, size int) []ring.DatabasePage {
	pages := make([]ring.DatabasePage, 0, (len(databases)+size-1)/size)
	for start := 0; start < len(databases); start += size {
		end := start + size
		if end > len(databases) {
			end = len(databases)
		}
		pages = append(pages, ring.DatabasePage{Databases: databases[start:end]})
	}
	for index := range pages {
		pages[index].More = index+1 < len(pages)
		if pages[index].More {
			pages[index].Cursor = []byte{byte(index + 1)}
		}
	}
	return pages
}

// dumpStubBucketPages is dumpStubDatabasePages for one database's buckets.
func dumpStubBucketPages(buckets []ring.BucketSummary, size int) []ring.BucketPage {
	pages := make([]ring.BucketPage, 0, (len(buckets)+size-1)/size)
	for start := 0; start < len(buckets); start += size {
		end := start + size
		if end > len(buckets) {
			end = len(buckets)
		}
		pages = append(pages, ring.BucketPage{Buckets: buckets[start:end]})
	}
	for index := range pages {
		pages[index].More = index+1 < len(pages)
		if pages[index].More {
			pages[index].Cursor = []byte{byte(index + 1)}
		}
	}
	return pages
}

// runStubDump runs the verb against a stub source, named as root so the report reads as it
// does on the test host.
func runStubDump(t *testing.T, stub *dumpStub, args ...string) (code int, stdout, stderr string) {
	t.Helper()
	var out, errOut bytes.Buffer
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	code = runRingDumpWithSource(ctx, args, ringDumpEnv{stdout: &out, stderr: &errOut}, stub, "root")
	return code, out.String(), errOut.String()
}

// StoreCount answers the scripted counts of a field in order, the last repeating; a field with
// none holds nothing.
func (s *dumpStub) StoreCount(ctx context.Context, database, bucket, id, field string) (int64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	key := database + "/" + bucket + "/" + id + "/" + field
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls.storeCounts++
	if nth, scripted := s.storeCountFailAt[key]; scripted {
		if s.storeCountCalls == nil {
			s.storeCountCalls = map[string]int{}
		}
		s.storeCountCalls[key]++
		if s.storeCountCalls[key] == nth {
			return 0, s.storeCountErr
		}
	}
	if err := s.failures["StoreCount "+key]; err != nil {
		return 0, err
	}
	if s.storeCountFn != nil {
		return s.storeCountFn(key), nil
	}
	counts := s.storeCounts[key]
	if len(counts) == 0 {
		return 0, nil
	}
	count := counts[0]
	if len(counts) > 1 {
		s.storeCounts[key] = counts[1:]
	}
	return count, nil
}

// AckLease records an ack of a lease id nobody issued, which the ring answers as unknown.
func (s *dumpStub) AckLease(ctx context.Context, database, bucket, id, field string, _ [16]byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.snapshot != nil && s.snapshot.opened.Load() {
		s.snapshot.acksAfterOpen.Add(1)
	}
	key := database + "/" + bucket + "/" + id + "/" + field
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls.acks = append(s.calls.acks, key)
	return s.failures["AckLease "+key]
}

// GetDocument answers the scripted document of the key, or NOT_FOUND.
func (s *dumpStub) GetDocument(ctx context.Context, database, bucket, id string) (bson.Raw, error) {
	s.noteUnpinned()
	return s.getDocument(ctx, database, bucket, id)
}

func (s *dumpStub) getDocument(ctx context.Context, database, bucket, id string) (bson.Raw, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	key := database + "/" + bucket + "/" + id
	if s.beforeGetDocument != nil {
		s.beforeGetDocument(key)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls.documentGets = append(s.calls.documentGets, key)
	if err := s.failures["GetDocument "+key]; err != nil {
		return nil, err
	}
	body, scripted := s.documents[key]
	if !scripted {
		return nil, &ring.Error{Code: ringwire.CodeNotFound, Message: "no such document"}
	}
	return body, nil
}
