package cli

import (
	"context"
	"fmt"
	"sort"
	"strings"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-go/ring"
	ringwire "github.com/hoarddb/hoarddb-wire"
)

// u52Fake is an in-memory ring: databases, buckets, documents and fifo, lifo
// and hash stores, enough to check every statement's output and error text.
type u52Fake struct {
	databases map[string]int32
	buckets   map[string]*u52Bucket
	order     []string // "db.bucket" in creation order
	failures  map[string]error
	calls     []string
	// returnDocuments makes Update answer with the document after and Delete with the document before,
	// as a statement with return: "after" or "before" gets from the owner.
	returnDocuments bool
	// dropConfirms records each DropBucket as "db.bucket confirm=<what was sent>".
	dropConfirms []string
	// node is what DescribeNode answers; the zero value is a healthy one-node cluster.
	node ring.NodeDescription
	// seeding is what SeedingStatus answers; seedingQueries and seedingActions record what it was sent.
	seeding        []ring.SeedingRow
	seedingQueries []ring.SeedingQuery
	seedingActions []string
	// seedingStuck makes SeedingStatus answer more with no rows, as a broken server could.
	seedingStuck bool
	// upgrade is what UpgradeStatus answers and finalized what Finalize answers.
	upgrade   ring.UpgradeReport
	finalized ring.MembershipResult
	// membership is what Join and Promote answer; the calls are recorded in calls.
	membership ring.MembershipResult
	// view is what ClusterView answers; nil is a one-member view of the default node.
	view *ring.Topology
	// storages is each database's storage word; memoryUsed and memoryCap are what the node's memory store reports.
	storages map[string]string
	// durabilities is each database's durability word, "" for durable; syncedNodes is how many nodes a sync or an alter to durable reports.
	durabilities map[string]string
	syncedNodes  int32
	// createBufferedAnswers, when set, is the durability word CreateDatabaseBuffered answers with.
	createBufferedAnswers string
	// copies is each database's ready and total slot copies as describe database reports them; absent means no progress.
	copies     map[string][2]int32
	memoryUsed int64
	memoryCap  int64
	// users is the user store the user statements change; nil until one runs.
	users *u52Users
}

type u52Bucket struct {
	info   ring.BucketInfo
	ids    []string
	docs   map[string]ring.Doc
	stores map[string][]bson.Raw
	keyed  map[string]map[string]bson.Raw
	leases map[[16]byte][]bson.Raw
	// nextID is the next field id an alter gives; an id is never reused.
	nextID uint16
	// updates records every update statement the bucket was sent.
	updates []ring.Update
	// optionCounts is how many call options each Update and Delete was sent.
	optionCounts []int
}

func newU52Fake() *u52Fake {
	return &u52Fake{databases: map[string]int32{}, buckets: map[string]*u52Bucket{}, failures: map[string]error{}, storages: map[string]string{}, durabilities: map[string]string{}, syncedNodes: 3}
}

func (f *u52Fake) fail(method string) error {
	f.calls = append(f.calls, method)
	return f.failures[method]
}

// CreateDatabaseWithStorage is the request a create database with a storage word makes.
func (f *u52Fake) CreateDatabaseWithStorage(_ context.Context, name string, rf int32, storage string) (ring.DatabaseInfo, error) {
	if err := f.fail("CreateDatabaseWithStorage"); err != nil {
		return ring.DatabaseInfo{}, err
	}
	return f.createDatabase(name, rf, storage)
}

// CreateDatabaseBuffered is the request a buffered create makes; like the server it keeps one copy.
func (f *u52Fake) CreateDatabaseBuffered(_ context.Context, name string, rf int32, storage string) (ring.DatabaseInfo, error) {
	if err := f.fail("CreateDatabaseBuffered"); err != nil {
		return ring.DatabaseInfo{}, err
	}
	if rf > 1 {
		return ring.DatabaseInfo{}, &ring.Error{Code: ringwire.CodeInvalidArgument, Message: fmt.Sprintf("Database %q: durability: buffered keeps one copy in this release", name)}
	}
	info, err := f.createDatabase(name, rf, storage)
	if err != nil {
		return info, err
	}
	f.durabilities[name] = "buffered"
	info.Durability = "buffered"
	if f.createBufferedAnswers != "" {
		info.Durability = f.createBufferedAnswers
	}
	return info, nil
}

// SyncDatabase confirms every member's log, on a durable database too.
func (f *u52Fake) SyncDatabase(_ context.Context, database string) (ring.DatabaseSync, error) {
	if err := f.fail("SyncDatabase"); err != nil {
		return ring.DatabaseSync{}, err
	}
	if _, ok := f.databases[database]; !ok {
		return ring.DatabaseSync{}, &ring.Error{Code: ringwire.CodeNotFound, Message: fmt.Sprintf("database %q not found", database)}
	}
	return ring.DatabaseSync{ID: 0x10, SyncedNodes: f.syncedNodes}, nil
}

// AlterDatabaseDurable makes a buffered database durable and confirms, and confirms again on a durable one.
func (f *u52Fake) AlterDatabaseDurable(_ context.Context, database string) (ring.DatabaseSync, error) {
	if err := f.fail("AlterDatabaseDurable"); err != nil {
		return ring.DatabaseSync{}, err
	}
	if _, ok := f.databases[database]; !ok {
		return ring.DatabaseSync{}, &ring.Error{Code: ringwire.CodeNotFound, Message: fmt.Sprintf("database %q not found", database)}
	}
	delete(f.durabilities, database)
	return ring.DatabaseSync{ID: 0x10, SyncedNodes: f.syncedNodes}, nil
}

// createDatabase keeps the fake's rules: an empty storage word is disk, and a database name is taken once.
func (f *u52Fake) createDatabase(name string, rf int32, storage string) (ring.DatabaseInfo, error) {
	if _, ok := f.databases[name]; ok {
		return ring.DatabaseInfo{}, &ring.Error{Code: ringwire.CodeConflict,
			Message: fmt.Sprintf("database %q already exists. Run 'use %s' to select it", name, name)}
	}
	if rf == 0 {
		rf = 1
	}
	if storage == "" {
		storage = "disk"
	}
	f.databases[name] = rf
	f.storages[name] = storage
	return ring.DatabaseInfo{ID: int64(len(f.databases)), RF: rf, Storage: storage}, nil
}

func (f *u52Fake) CreateBucket(ctx context.Context, database, name string, fields []ring.FieldDecl) (ring.BucketInfo, error) {
	return f.CreateBucketExpiring(ctx, database, name, "", fields)
}

// CreateBucketExpiring records the expiry the statement named, as the server's declaration would hold it.
func (f *u52Fake) CreateBucketExpiring(_ context.Context, database, name, expireField string, fields []ring.FieldDecl) (ring.BucketInfo, error) {
	if err := f.fail("CreateBucket"); err != nil {
		return ring.BucketInfo{}, err
	}
	if _, ok := f.databases[database]; !ok {
		return ring.BucketInfo{}, &ring.Error{Code: ringwire.CodeNotFound, Message: fmt.Sprintf("database %q not found", database)}
	}
	key := database + "." + name
	if _, ok := f.buckets[key]; ok {
		return ring.BucketInfo{}, &ring.Error{Code: ringwire.CodeBucketExists,
			Message: fmt.Sprintf("bucket %q already exists in database %q. Run 'describe bucket %s in %s' to see its fields", name, database, name, database)}
	}
	info := ring.BucketInfo{Database: database, Name: name, ID: 0x1f4a2c9b7de30015, State: "active", DeclVersion: 1,
		Fields: []ring.FieldInfo{{ID: 0, Name: "_id_", Type: "any"}}}
	for i, field := range fields {
		info.Fields = append(info.Fields, ring.FieldInfo{ID: uint16(i + 1), Name: field.Name, Type: field.Type, Of: field.Of})
		if field.ExpirePath != "" {
			info.ExpireStores = append(info.ExpireStores, ring.ExpireStoreInfo{Field: field.Name, Path: field.ExpirePath})
		}
		for _, aggregate := range field.Aggregates {
			info.Aggregates = append(info.Aggregates, ring.AggregateInfo{Store: field.Name, ID: uint8(len(info.Aggregates) + 1), Kind: aggregate.Kind, Field: aggregate.Field, By: aggregate.By, State: "ready"})
		}
	}
	info.ExpireField = expireField
	f.buckets[key] = &u52Bucket{info: info, docs: map[string]ring.Doc{}, stores: map[string][]bson.Raw{},
		keyed: map[string]map[string]bson.Raw{}, leases: map[[16]byte][]bson.Raw{}}
	f.order = append(f.order, key)
	return info, nil
}

// AlterBucket mirrors the server: drops retire an id, adds take the next id, a name already
// declared with its type is left alone, and the declaration version moves only when the table does.
func (f *u52Fake) AlterBucket(_ context.Context, database, name string, change ring.AlterChange) (ring.BucketInfo, error) {
	if err := f.fail("AlterBucket"); err != nil {
		return ring.BucketInfo{}, err
	}
	bucket, err := f.bucketOf(database, name)
	if err != nil {
		return ring.BucketInfo{}, err
	}
	if bucket.nextID == 0 {
		bucket.nextID = uint16(len(bucket.info.Fields))
	}
	fields := append([]ring.FieldInfo(nil), bucket.info.Fields...)
	moved := false
	for _, drop := range change.Drop {
		for i, field := range fields {
			if field.Name == drop {
				fields = append(fields[:i], fields[i+1:]...)
				moved = true
				break
			}
		}
	}
	for _, add := range change.Add {
		declared := false
		for _, field := range fields {
			if field.Name == add.Name {
				if field.Type != add.Type {
					return ring.BucketInfo{}, &ring.Error{Code: ringwire.CodeInvalidArgument, Message: fmt.Sprintf(
						"field %q in %s.%s is declared %s and this statement declares it %s; a declared type never changes", add.Name, database, name, field.Type, add.Type)}
				}
				declared = true
			}
		}
		if !declared {
			fields = append(fields, ring.FieldInfo{ID: bucket.nextID, Name: add.Name, Type: add.Type})
			bucket.nextID++
			moved = true
		}
	}
	if change.SetExpire != "" && bucket.info.ExpireField != change.SetExpire {
		bucket.info.ExpireField = change.SetExpire
		moved = true
	}
	if change.DropExpire && bucket.info.ExpireField != "" {
		bucket.info.ExpireField = ""
		moved = true
	}
	if moved {
		bucket.info.Fields = fields
		bucket.info.DeclVersion++
	}
	return bucket.info, nil
}

// DropBucket forgets the bucket; one that is not there is NOT_FOUND, as a finished drop is on the server.
func (f *u52Fake) DropBucket(_ context.Context, database, name, confirm string) error {
	if err := f.fail("DropBucket"); err != nil {
		return err
	}
	f.dropConfirms = append(f.dropConfirms, database+"."+name+" confirm="+confirm)
	if _, err := f.bucketOf(database, name); err != nil {
		return err
	}
	delete(f.buckets, database+"."+name)
	for i, key := range f.order {
		if key == database+"."+name {
			f.order = append(f.order[:i], f.order[i+1:]...)
			break
		}
	}
	return nil
}

func (f *u52Fake) bucketOf(database, name string) (*u52Bucket, error) {
	if bucket, ok := f.buckets[database+"."+name]; ok {
		return bucket, nil
	}
	return nil, &ring.Error{Code: ringwire.CodeNotFound, Message: fmt.Sprintf(
		"bucket %q not found in database %q: the declaration fetch returned no document under that name in %s._buckets. "+
			"Run 'show buckets in %s' to list what exists, or 'create bucket %s { <Field> string }' to create it", name, database, database, database, name)}
}

func (f *u52Fake) DescribeBucket(_ context.Context, database, name string) (ring.BucketInfo, error) {
	if err := f.fail("DescribeBucket"); err != nil {
		return ring.BucketInfo{}, err
	}
	bucket, err := f.bucketOf(database, name)
	if err != nil {
		return ring.BucketInfo{}, err
	}
	return bucket.info, nil
}

func (f *u52Fake) ShowBuckets(_ context.Context, database string, page ring.PageRequest) (ring.BucketPage, error) {
	f.calls = append(f.calls, "ShowBuckets")
	// The server looks the database up before it reads any owner, so a missing one is
	// NOT_FOUND even while an owner is down.
	if _, ok := f.databases[database]; !ok {
		return ring.BucketPage{}, &ring.Error{Code: ringwire.CodeNotFound, Message: fmt.Sprintf("database %q not found. Run 'create database %s'", database, database)}
	}
	if err := f.failures["ShowBuckets"]; err != nil {
		return ring.BucketPage{}, err
	}
	var all []ring.BucketSummary
	for _, key := range f.order {
		if bucket := f.buckets[key]; bucket.info.Database == database {
			all = append(all, ring.BucketSummary{Name: bucket.info.Name, ID: bucket.info.ID, State: bucket.info.State})
		}
	}
	start := 0
	if len(page.Cursor) == 1 {
		start = int(page.Cursor[0])
	}
	limit := int(page.Limit)
	if limit == 0 {
		limit = 100
	}
	end := min(start+limit, len(all))
	out := ring.BucketPage{Buckets: all[start:end]}
	if end < len(all) {
		out.More, out.Cursor = true, []byte{byte(end)}
	}
	return out, nil
}

// DescribeNode answers with the fake's node, or the failure injected under "DescribeNode".
func (f *u52Fake) DescribeNode(context.Context) (ring.NodeDescription, error) {
	if err := f.fail("DescribeNode"); err != nil {
		return ring.NodeDescription{}, err
	}
	if f.node.NodeID == "" {
		return ring.NodeDescription{NodeID: "node-a", Version: "1.1.0-dev", UptimeMS: 312000, MemberState: "active", Members: 1, Voters: 1,
			Epoch: 1, Leader: "node-a", DefaultRF: 1, Serving: "ok"}, nil
	}
	return f.node, nil
}

// ClusterView answers with the fake's view, or the failure injected under "ClusterView".
func (f *u52Fake) ClusterView(context.Context) (*ring.Topology, error) {
	if err := f.fail("ClusterView"); err != nil {
		return nil, err
	}
	if f.view == nil {
		return &ring.Topology{Epoch: 1, StateSeq: 3, Members: []ring.Member{{ID: "node-a", Addr: "192.0.2.10:7433", State: "active"}}}, nil
	}
	return f.view, nil
}

// ShowDatabases lists the fake's databases by name, paged like the server: the cursor is the index to resume at.
func (f *u52Fake) ShowDatabases(_ context.Context, page ring.PageRequest) (ring.DatabasePage, error) {
	if err := f.fail("ShowDatabases"); err != nil {
		return ring.DatabasePage{}, err
	}
	names := make([]string, 0, len(f.databases))
	for name := range f.databases {
		names = append(names, name)
	}
	sort.Strings(names)
	start := 0
	if len(page.Cursor) == 1 {
		start = int(page.Cursor[0])
	}
	limit := int(page.Limit)
	if limit == 0 {
		limit = 100
	}
	end := min(start+limit, len(names))
	out := ring.DatabasePage{}
	for i, name := range names[start:end] {
		out.Databases = append(out.Databases, ring.DatabaseSummary{Name: name, ID: int64(0x10 + start + i), RF: f.databases[name]})
	}
	if end < len(names) {
		out.More, out.Cursor = true, []byte{byte(end)}
	}
	return out, nil
}

// DescribeDatabase reads one fake database with its buckets paged as ShowBuckets pages them.
func (f *u52Fake) DescribeDatabase(ctx context.Context, database string, page ring.PageRequest) (ring.DatabaseDescription, error) {
	if err := f.fail("DescribeDatabase"); err != nil {
		return ring.DatabaseDescription{}, err
	}
	factor, ok := f.databases[database]
	if !ok {
		return ring.DatabaseDescription{}, &ring.Error{Code: ringwire.CodePermissionDenied, Message: "this session cannot run that command"}
	}
	buckets, err := f.ShowBuckets(ctx, database, page)
	if err != nil {
		return ring.DatabaseDescription{}, err
	}
	return ring.DatabaseDescription{Name: database, ID: 0x10, RF: factor, Storage: f.storages[database], Durability: f.durabilities[database],
		MemoryBytes: f.memoryUsed, MemoryCapBytes: f.memoryCap, CopiesReady: f.copies[database][0], CopiesTotal: f.copies[database][1],
		Buckets: buckets.Buckets, More: buckets.More, Cursor: buckets.Cursor}, nil
}

// AlterDatabase mirrors the server's raise: a factor in force is a no-op, a lower factor is refused
// with the sentence of the build doc, and a raise leaves every slot copy to be pulled (0 ready of
// 16384). The reply carries the factor before it, so the CLI can word 'was'.
func (f *u52Fake) AlterDatabase(_ context.Context, database string, rf int32) (ring.DatabaseAlter, error) {
	if err := f.fail("AlterDatabase"); err != nil {
		return ring.DatabaseAlter{}, err
	}
	was, ok := f.databases[database]
	if !ok {
		return ring.DatabaseAlter{}, &ring.Error{Code: ringwire.CodePermissionDenied, Message: "this session cannot run that command"}
	}
	if rf < was {
		return ring.DatabaseAlter{}, &ring.Error{Code: ringwire.CodeInvalidArgument, Message: fmt.Sprintf(
			"database %q has replication factor %d, and lowering it is not available yet: dropping a copy can drop the only copy of recent writes while any copy is behind. Nothing was changed. The factor can only be raised in this build",
			database, was)}
	}
	if rf > was {
		f.databases[database] = rf
		if f.copies == nil {
			f.copies = map[string][2]int32{}
		}
		f.copies[database] = [2]int32{0, 16384}
	}
	return ring.DatabaseAlter{ID: 0x10, RF: rf, WasRF: was,
		CopiesReady: f.copies[database][0], CopiesTotal: f.copies[database][1]}, nil
}

func (f *u52Fake) Bucket(database, name string) RingBucket {
	return &u52Handle{fake: f, database: database, name: name}
}

type u52Handle struct {
	fake           *u52Fake
	database, name string
}

func (h *u52Handle) get() (*u52Bucket, error) { return h.fake.bucketOf(h.database, h.name) }

func (h *u52Handle) Info(ctx context.Context) (ring.BucketInfo, error) {
	if err := h.fake.fail("Info"); err != nil {
		return ring.BucketInfo{}, err
	}
	return h.fake.DescribeBucket(ctx, h.database, h.name)
}

func (h *u52Handle) write(id string, doc ring.Doc, replace bool) (ring.WriteResult, error) {
	bucket, err := h.get()
	if err != nil {
		return ring.WriteResult{}, err
	}
	if _, exists := bucket.docs[id]; exists {
		if !replace {
			return ring.WriteResult{}, &ring.Error{Code: ringwire.CodeDocumentExists, Message: fmt.Sprintf(
				"document %q is already in %s.%s, and insert never replaces. Run 'db.%s.upsert({_id_: %q, …})' to replace it, or 'db.%s[%q].get()' to read what is there",
				id, h.database, h.name, h.name, id, h.name, id)}
		}
	} else {
		bucket.ids = append(bucket.ids, id)
	}
	bucket.docs[id] = doc
	return ring.WriteResult{Outcome: "applied", Copies: 1}, nil
}

func (h *u52Handle) Insert(_ context.Context, id string, doc ring.Doc, _ ...ring.CallOption) (ring.WriteResult, error) {
	if err := h.fake.fail("Insert"); err != nil {
		return ring.WriteResult{}, err
	}
	return h.write(id, doc, false)
}

func (h *u52Handle) Upsert(_ context.Context, id string, doc ring.Doc, _ ...ring.CallOption) (ring.WriteResult, error) {
	if err := h.fake.fail("Upsert"); err != nil {
		return ring.WriteResult{}, err
	}
	return h.write(id, doc, true)
}

// Update records the statement and applies its set and unset, which is all the CLI tests read
// back; the operators themselves are the server's and are tested there.
func (h *u52Handle) Update(_ context.Context, id string, change ring.Update, options ...ring.CallOption) (ring.WriteResult, error) {
	if err := h.fake.fail("Update"); err != nil {
		return ring.WriteResult{}, err
	}
	bucket, err := h.get()
	if err != nil {
		return ring.WriteResult{}, err
	}
	bucket.optionCounts = append(bucket.optionCounts, len(options))
	if refused, err := h.refuse(id, options); err != nil || refused.NotApplied {
		return refused, err
	}
	doc, ok := bucket.docs[id]
	if !ok {
		return ring.WriteResult{}, &ring.Error{Code: ringwire.CodeNotFound, Message: fmt.Sprintf("document %q does not exist in %s.%s, so it cannot be updated", id, h.database, h.name)}
	}
	bucket.updates = append(bucket.updates, change)
	for _, element := range change.Set {
		doc[element.Key] = element.Value
	}
	for _, name := range change.Unset {
		delete(doc, name)
	}
	if h.fake.returnDocuments {
		return ring.WriteResult{Outcome: "applied", Copies: 1, Document: h.render(bucket, id)}, nil
	}
	return ring.WriteResult{Outcome: "applied", Copies: 1}, nil
}

func (h *u52Handle) Delete(_ context.Context, id string, options ...ring.CallOption) (ring.WriteResult, error) {
	if err := h.fake.fail("Delete"); err != nil {
		return ring.WriteResult{}, err
	}
	bucket, err := h.get()
	if err != nil {
		return ring.WriteResult{}, err
	}
	bucket.optionCounts = append(bucket.optionCounts, len(options))
	if refused, err := h.refuse(id, options); err != nil || refused.NotApplied {
		return refused, err
	}
	var before bson.Raw
	if h.fake.returnDocuments {
		before = h.render(bucket, id)
	}
	delete(bucket.docs, id)
	for i, existing := range bucket.ids {
		if existing == id {
			bucket.ids = append(bucket.ids[:i], bucket.ids[i+1:]...)
			break
		}
	}
	return ring.WriteResult{Outcome: "applied", Copies: 1, Document: before}, nil
}

// refuse answers what a guard on "refuse-me" gets: nothing written, and the current
// document back with the first field that differed.
func (h *u52Handle) refuse(id string, options []ring.CallOption) (ring.WriteResult, error) {
	if id != "refuse-me" || len(options) == 0 {
		return ring.WriteResult{}, nil
	}
	current, err := bson.Marshal(bson.D{{Key: "_id_", Value: id}, {Key: "Status", Value: "cancelled"}})
	if err != nil {
		return ring.WriteResult{}, err
	}
	return ring.WriteResult{Outcome: "not_applied", NotApplied: true, Reason: "guard", GuardField: "Status", Document: current}, nil
}

func (h *u52Handle) render(bucket *u52Bucket, id string) bson.Raw {
	doc := bson.D{{Key: "_id_", Value: id}}
	for _, field := range bucket.info.Fields[1:] {
		if value, ok := bucket.docs[id][field.Name]; ok && !strings.HasSuffix(field.Type, "Store") {
			doc = append(doc, bson.E{Key: field.Name, Value: value})
		}
	}
	for _, field := range bucket.info.Fields[1:] {
		if !strings.HasSuffix(field.Type, "Store") {
			continue
		}
		count := len(bucket.stores[storeKey(id, field.Name)]) + len(bucket.keyed[storeKey(id, field.Name)])
		noun := "elements"
		if count == 1 {
			noun = "element"
		}
		doc = append(doc, bson.E{Key: field.Name, Value: fmt.Sprintf("%s (%d %s)", field.Type, count, noun)})
	}
	raw, _ := bson.Marshal(doc)
	return raw
}

func (h *u52Handle) Get(_ context.Context, id string) (bson.Raw, error) {
	if err := h.fake.fail("Get"); err != nil {
		return nil, err
	}
	bucket, err := h.get()
	if err != nil {
		return nil, err
	}
	if _, ok := bucket.docs[id]; !ok {
		return nil, fmt.Errorf("ring: no document %q in bucket %s.%s: %w", id, h.database, h.name, ring.ErrNotFound)
	}
	return h.render(bucket, id), nil
}

// projected is the body of id holding _id_ and the named declared scalar fields in
// declaration order, and a FIELD_TYPE refusal for a name the bucket does not declare.
func (h *u52Handle) projected(bucket *u52Bucket, id string, fields []string) (bson.Raw, error) {
	keep := map[string]bool{}
	for _, name := range fields {
		declared := name == "_id_"
		for _, field := range bucket.info.Fields[1:] {
			declared = declared || field.Name == name && !strings.HasSuffix(field.Type, "Store")
		}
		if !declared {
			return nil, &ring.Error{Code: ringwire.CodeFieldType, Message: fmt.Sprintf(
				"field %q is not declared in %s.%s. Run 'describe bucket %s in %s'", name, h.database, h.name, h.name, h.database)}
		}
		keep[name] = true
	}
	doc := bson.D{{Key: "_id_", Value: id}}
	for _, field := range bucket.info.Fields[1:] {
		if value, ok := bucket.docs[id][field.Name]; ok && keep[field.Name] {
			doc = append(doc, bson.E{Key: field.Name, Value: value})
		}
	}
	raw, err := bson.Marshal(doc)
	return raw, err
}

func (h *u52Handle) GetFields(_ context.Context, id string, fields []string) (bson.Raw, error) {
	if err := h.fake.fail("GetFields"); err != nil {
		return nil, err
	}
	bucket, err := h.get()
	if err != nil {
		return nil, err
	}
	if _, ok := bucket.docs[id]; !ok {
		return nil, fmt.Errorf("ring: no document %q in bucket %s.%s: %w", id, h.database, h.name, ring.ErrNotFound)
	}
	return h.projected(bucket, id, fields)
}

func storeKey(id, field string) string { return id + "/" + field }

func (h *u52Handle) Push(_ context.Context, id, field string, element any, _ ...ring.CallOption) (ring.WriteResult, error) {
	if err := h.fake.fail("Push"); err != nil {
		return ring.WriteResult{}, err
	}
	bucket, err := h.get()
	if err != nil {
		return ring.WriteResult{}, err
	}
	raw, err := bson.Marshal(element)
	if err != nil {
		return ring.WriteResult{}, err
	}
	bucket.stores[storeKey(id, field)] = append(bucket.stores[storeKey(id, field)], raw)
	return ring.WriteResult{Outcome: "applied", Copies: 1}, nil
}

func (h *u52Handle) Put(_ context.Context, id, field, key string, element any, _ ...ring.CallOption) (ring.WriteResult, error) {
	if err := h.fake.fail("Put"); err != nil {
		return ring.WriteResult{}, err
	}
	bucket, err := h.get()
	if err != nil {
		return ring.WriteResult{}, err
	}
	raw, err := bson.Marshal(element)
	if err != nil {
		return ring.WriteResult{}, err
	}
	if bucket.keyed[storeKey(id, field)] == nil {
		bucket.keyed[storeKey(id, field)] = map[string]bson.Raw{}
	}
	bucket.keyed[storeKey(id, field)][key] = raw
	return ring.WriteResult{Outcome: "applied", Copies: 1}, nil
}

// Inc adds the increments to the flat numeric fields of the element under key, creating it, as the owner does for a plain path.
func (h *u52Handle) Inc(ctx context.Context, id, field, key string, increments map[string]any, options ...ring.CallOption) (ring.WriteResult, error) {
	_, result, err := h.IncAfter(ctx, id, field, key, increments, options...)
	return result, err
}

func (h *u52Handle) IncAfter(_ context.Context, id, field, key string, increments map[string]any, _ ...ring.CallOption) (bson.Raw, ring.WriteResult, error) {
	if err := h.fake.fail("Inc"); err != nil {
		return nil, ring.WriteResult{}, err
	}
	bucket, err := h.get()
	if err != nil {
		return nil, ring.WriteResult{}, err
	}
	if bucket.keyed[storeKey(id, field)] == nil {
		bucket.keyed[storeKey(id, field)] = map[string]bson.Raw{}
	}
	var current bson.D
	if old, ok := bucket.keyed[storeKey(id, field)][key]; ok {
		if err := bson.Unmarshal(old, &current); err != nil {
			return nil, ring.WriteResult{}, err
		}
	}
	for path, amount := range increments {
		var added int64
		switch number := amount.(type) {
		case int32:
			added = int64(number)
		case int64:
			added = number
		}
		found := false
		for i := range current {
			if current[i].Key == path {
				current[i].Value = current[i].Value.(int64) + added
				found = true
			}
		}
		if !found {
			current = append(current, bson.E{Key: path, Value: added})
		}
	}
	raw, err := bson.Marshal(current)
	if err != nil {
		return nil, ring.WriteResult{}, err
	}
	bucket.keyed[storeKey(id, field)][key] = raw
	return raw, ring.WriteResult{Outcome: "applied", Copies: 1}, nil
}

func (h *u52Handle) Pop(_ context.Context, id, field string, _ ...ring.CallOption) (bson.Raw, error) {
	if err := h.fake.fail("Pop"); err != nil {
		return nil, err
	}
	bucket, err := h.get()
	if err != nil {
		return nil, err
	}
	elements := bucket.stores[storeKey(id, field)]
	if len(elements) == 0 {
		return nil, fmt.Errorf("ring: pop of field %q found nothing: %w", field, ring.ErrNotFound)
	}
	bucket.stores[storeKey(id, field)] = elements[1:]
	return elements[0], nil
}

func (h *u52Handle) Take(_ context.Context, id, field, key string, _ ...ring.CallOption) (bson.Raw, error) {
	if err := h.fake.fail("Take"); err != nil {
		return nil, err
	}
	bucket, err := h.get()
	if err != nil {
		return nil, err
	}
	element, ok := bucket.keyed[storeKey(id, field)][key]
	if !ok {
		return nil, fmt.Errorf("ring: take of %q found nothing: %w", key, ring.ErrNotFound)
	}
	delete(bucket.keyed[storeKey(id, field)], key)
	return element, nil
}

func (h *u52Handle) PeekKeyed(_ context.Context, id, field string, count int) (ring.ElementPage, error) {
	if err := h.fake.fail("Peek"); err != nil {
		return ring.ElementPage{}, err
	}
	bucket, err := h.get()
	if err != nil {
		return ring.ElementPage{}, err
	}
	elements := bucket.stores[storeKey(id, field)]
	return ring.ElementPage{Elements: elements[:min(count, len(elements))]}, nil
}

func (h *u52Handle) PopN(_ context.Context, id, field string, n int, _ ...ring.CallOption) ([]bson.Raw, error) {
	if err := h.fake.fail("PopN"); err != nil {
		return nil, err
	}
	bucket, err := h.get()
	if err != nil {
		return nil, err
	}
	elements := bucket.stores[storeKey(id, field)]
	taken := elements[:min(n, len(elements))]
	bucket.stores[storeKey(id, field)] = elements[len(taken):]
	return taken, nil
}

func (h *u52Handle) StoreGet(_ context.Context, id, field, key string) (bson.Raw, error) {
	if err := h.fake.fail("StoreGet"); err != nil {
		return nil, err
	}
	bucket, err := h.get()
	if err != nil {
		return nil, err
	}
	element, ok := bucket.keyed[storeKey(id, field)][key]
	if !ok {
		return nil, fmt.Errorf("ring: get of %q found nothing: %w", key, ring.ErrNotFound)
	}
	return element, nil
}

func (h *u52Handle) StoreList(_ context.Context, id, field string, limit int, after []byte) (ring.ElementPage, error) {
	if err := h.fake.fail("StoreList"); err != nil {
		return ring.ElementPage{}, err
	}
	bucket, err := h.get()
	if err != nil {
		return ring.ElementPage{}, err
	}
	elements := bucket.stores[storeKey(id, field)]
	start := 0
	if len(after) == 1 {
		start = int(after[0])
	}
	if limit == 0 {
		limit = 100
	}
	end := min(start+limit, len(elements))
	page := ring.ElementPage{Elements: elements[start:end]}
	if end < len(elements) {
		page.More, page.Cursor = true, []byte{byte(end)}
	}
	return page, nil
}

func (h *u52Handle) StoreCount(_ context.Context, id, field string) (int64, error) {
	if err := h.fake.fail("StoreCount"); err != nil {
		return 0, err
	}
	bucket, err := h.get()
	if err != nil {
		return 0, err
	}
	return int64(len(bucket.stores[storeKey(id, field)]) + len(bucket.keyed[storeKey(id, field)])), nil
}

func (h *u52Handle) LeaseGet(_ context.Context, id, field string, lease [16]byte) (ring.LeaseRead, error) {
	if err := h.fake.fail("LeaseGet"); err != nil {
		return ring.LeaseRead{}, err
	}
	bucket, err := h.get()
	if err != nil {
		return ring.LeaseRead{}, err
	}
	elements, ok := bucket.leases[lease]
	return ring.LeaseRead{Found: ok, Elements: elements}, nil
}

func (h *u52Handle) Claim(_ context.Context, id, field string, count int, _ ...ring.CallOption) (ring.Lease, error) {
	if err := h.fake.fail("Claim"); err != nil {
		return ring.Lease{}, err
	}
	bucket, err := h.get()
	if err != nil {
		return ring.Lease{}, err
	}
	elements := bucket.stores[storeKey(id, field)]
	if len(elements) == 0 {
		return ring.Lease{Write: ring.WriteResult{Outcome: "applied", Copies: 1}}, nil
	}
	taken := elements[:min(count, len(elements))]
	lease := [16]byte{0xaa, 0xbb, 15: 0x01}
	bucket.leases[lease] = taken
	return ring.Lease{ID: lease, Elements: taken, Write: ring.WriteResult{Outcome: "applied", Copies: 1}}, nil
}

func (h *u52Handle) change(id, field string, lease [16]byte, ack bool) (ring.LeaseChange, error) {
	bucket, err := h.get()
	if err != nil {
		return ring.LeaseChange{}, err
	}
	_, live := bucket.leases[lease]
	if live && ack {
		elements := bucket.stores[storeKey(id, field)]
		bucket.stores[storeKey(id, field)] = elements[len(bucket.leases[lease]):]
	}
	delete(bucket.leases, lease)
	return ring.LeaseChange{Write: ring.WriteResult{Outcome: "applied", Copies: 1}, Live: live}, nil
}

func (h *u52Handle) Ack(_ context.Context, id, field string, lease [16]byte, _ ...ring.CallOption) (ring.LeaseChange, error) {
	if err := h.fake.fail("Ack"); err != nil {
		return ring.LeaseChange{}, err
	}
	return h.change(id, field, lease, true)
}

func (h *u52Handle) Release(_ context.Context, id, field string, lease [16]byte, _ ...ring.CallOption) (ring.LeaseChange, error) {
	if err := h.fake.fail("Release"); err != nil {
		return ring.LeaseChange{}, err
	}
	return h.change(id, field, lease, false)
}

func (h *u52Handle) Extend(_ context.Context, id, field string, lease [16]byte, _ int64, _ ...ring.CallOption) (ring.LeaseChange, error) {
	if err := h.fake.fail("Extend"); err != nil {
		return ring.LeaseChange{}, err
	}
	bucket, err := h.get()
	if err != nil {
		return ring.LeaseChange{}, err
	}
	_, live := bucket.leases[lease]
	return ring.LeaseChange{Write: ring.WriteResult{Outcome: "applied", Copies: 1}, Live: live}, nil
}

func (h *u52Handle) List(_ context.Context, filter any, page ring.PageRequest) (ring.EntryPage, error) {
	if err := h.fake.fail("List"); err != nil {
		return ring.EntryPage{}, err
	}
	bucket, err := h.get()
	if err != nil {
		return ring.EntryPage{}, err
	}
	var matched []string
	for _, id := range bucket.ids {
		if u52Matches(bucket.docs[id], filter) {
			matched = append(matched, id)
		}
	}
	start := 0
	if len(page.Cursor) == 1 {
		start = int(page.Cursor[0])
	}
	limit := int(page.Limit)
	if limit == 0 {
		limit = 100
	}
	end := min(start+limit, len(matched))
	out := ring.EntryPage{}
	for _, id := range matched[start:end] {
		body := h.render(bucket, id)
		if page.Fields != nil {
			if body, err = h.projected(bucket, id, page.Fields); err != nil {
				return ring.EntryPage{}, err
			}
		}
		out.Entries = append(out.Entries, ring.Entry{ID: id, Body: body})
	}
	if end < len(matched) {
		out.More, out.Cursor = true, []byte{byte(end)}
	}
	return out, nil
}

func u52Matches(doc ring.Doc, filter any) bool {
	want, ok := filter.(bson.D)
	if !ok {
		return true
	}
	for _, entry := range want {
		if fmt.Sprint(doc[entry.Key]) != fmt.Sprint(entry.Value) {
			return false
		}
	}
	return true
}

func (h *u52Handle) Count(ctx context.Context, filter any) (int64, error) {
	if err := h.fake.fail("Count"); err != nil {
		return 0, err
	}
	page, err := h.List(ctx, filter, ring.PageRequest{Limit: 1000})
	return int64(len(page.Entries)), err
}

// u52Run runs statements in order on one session and returns everything printed.
func u52Run(session *RingSession, statements ...string) (string, error) {
	var out strings.Builder
	for _, statement := range statements {
		printed, err := session.Execute(context.Background(), statement)
		for _, line := range printed.Lines {
			out.WriteString(line + "\n")
		}
		if err != nil {
			return out.String(), err
		}
	}
	return out.String(), nil
}

func (f *u52Fake) Join(_ context.Context, id, addr, keyID string, witness bool) (ring.MembershipResult, error) {
	f.calls = append(f.calls, fmt.Sprintf("join %s@%s key=%s witness=%t", id, addr, keyID, witness))
	return f.membership, f.fail("Join")
}

func (f *u52Fake) Promote(_ context.Context, id string) (ring.MembershipResult, error) {
	f.calls = append(f.calls, "promote "+id)
	return f.membership, f.fail("Promote")
}

func (f *u52Fake) ReplaceNode(_ context.Context, id, addr, keyID string, acceptLoss bool) (ring.MembershipResult, error) {
	f.calls = append(f.calls, fmt.Sprintf("replace-node %s@%s accept_loss=%t", id, addr, acceptLoss))
	return f.membership, f.fail("ReplaceNode")
}

// Nearest answers with the first K elements of the field, keyed ones in key order, each at score 1: the
// fake compares no vectors, so the scores only show which elements the bucket was asked for.
func (h *u52Handle) Nearest(_ context.Context, id, field string, query ring.NearestQuery) (ring.NearestResult, error) {
	if err := h.fake.fail("Nearest"); err != nil {
		return ring.NearestResult{}, err
	}
	bucket, err := h.get()
	if err != nil {
		return ring.NearestResult{}, err
	}
	k := query.K
	if k == 0 {
		k = 10
	}
	var result ring.NearestResult
	if keyed := bucket.keyed[storeKey(id, field)]; len(keyed) > 0 {
		keys := make([]string, 0, len(keyed))
		for key := range keyed {
			keys = append(keys, key)
		}
		sort.Strings(keys)
		for _, key := range keys {
			result.Elements = append(result.Elements, keyed[key])
			result.Keys = append(result.Keys, key)
		}
	} else {
		result.Elements = bucket.stores[storeKey(id, field)]
	}
	result.Scanned = len(result.Elements)
	result.Elements = result.Elements[:min(k, len(result.Elements))]
	if len(result.Keys) > 0 {
		result.Keys = result.Keys[:len(result.Elements)]
	}
	for range result.Elements {
		result.Scores = append(result.Scores, 1)
	}
	return result, nil
}

// Aggregate answers from the elements the fake holds: a sum or count per by value over the
// field's elements, refusing an aggregate the bucket did not declare as the server does.
func (h *u52Handle) Aggregate(_ context.Context, id, field string, query ring.AggregateQuery) (ring.AggregatePage, error) {
	if err := h.fake.fail("Aggregate"); err != nil {
		return ring.AggregatePage{}, err
	}
	bucket, err := h.get()
	if err != nil {
		return ring.AggregatePage{}, err
	}
	var kept []ring.AggregateInfo
	for _, aggregate := range bucket.info.Aggregates {
		if aggregate.Store == field {
			kept = append(kept, aggregate)
		}
	}
	elements := append([][]byte(nil), rawBytes(bucket.stores[storeKey(id, field)])...)
	for _, element := range bucket.keyed[storeKey(id, field)] {
		elements = append(elements, element)
	}
	if query.Kind == "describe" {
		listed := bson.A{}
		for _, aggregate := range kept {
			listed = append(listed, bson.D{{Key: "id", Value: int32(aggregate.ID)}, {Key: "aggregate", Value: ringAggregateText(AggregateDecl{Kind: aggregate.Kind, Field: aggregate.Field, By: aggregate.By})}, {Key: "state", Value: "ready"}})
		}
		document, err := bson.Marshal(bson.D{{Key: "aggregates", Value: listed}})
		return ring.AggregatePage{Document: document}, err
	}
	found := false
	for _, aggregate := range kept {
		found = found || aggregate.Kind == query.Kind && aggregate.Field == query.Field && aggregate.By == query.By
	}
	if !found {
		return ring.AggregatePage{}, &ring.Error{Code: ringwire.CodeInvalidArgument, Message: fmt.Sprintf(
			"AGGREGATE_NOT_DECLARED: %s.%s.%s keeps no %q", bucket.info.Database, bucket.info.Name, field, query.Kind)}
	}
	sums, counts := map[string]int64{}, map[string]int64{}
	var order []string
	var total int64
	for _, element := range elements {
		raw := bson.Raw(element)
		amount := int64(0)
		if query.Field != "" {
			amount, _ = raw.Lookup(query.Field).Int64OK()
			if amount == 0 {
				if narrow, ok := raw.Lookup(query.Field).Int32OK(); ok {
					amount = int64(narrow)
				}
			}
		}
		total += amount
		if query.By != "" {
			by := raw.Lookup(query.By).StringValue()
			if _, seen := counts[by]; !seen {
				order = append(order, by)
			}
			sums[by] += amount
			counts[by]++
		}
	}
	if query.Kind == "sum" {
		document, err := bson.Marshal(bson.D{{Key: "sum", Value: total}})
		return ring.AggregatePage{Document: document}, err
	}
	sort.Strings(order)
	values := bson.A{}
	for _, by := range order {
		row := bson.D{{Key: "by", Value: by}}
		if query.Kind == "sum by" {
			row = append(row, bson.E{Key: "sum", Value: sums[by]})
		}
		values = append(values, append(row, bson.E{Key: "n", Value: counts[by]}))
	}
	document, err := bson.Marshal(bson.D{{Key: "values", Value: values}})
	return ring.AggregatePage{Document: document}, err
}

// rawBytes converts the fake's stored elements to plain byte slices.
func rawBytes(elements []bson.Raw) [][]byte {
	out := make([][]byte, len(elements))
	for i, element := range elements {
		out[i] = element
	}
	return out
}
