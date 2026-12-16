package cli

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/hoarddb/hoarddb-go/ring"
	ringwire "github.com/hoarddb/hoarddb-wire"
)

// restoreCreateSource is the create side of a restore's target: the creates, the two calls that
// confirm a buffered database's writes, and the two read-backs a create whose outcome is unknown makes before it decides. The driver's *ring.Client
// is the production one; a test answers it without a node.
type restoreCreateSource interface {
	CreateDatabaseWithStorage(ctx context.Context, name string, rf int32, storage string) (ring.DatabaseInfo, error)
	CreateDatabaseBuffered(ctx context.Context, name string, rf int32, storage string) (ring.DatabaseInfo, error)
	SyncDatabase(ctx context.Context, database string) (ring.DatabaseSync, error)
	AlterDatabaseDurable(ctx context.Context, database string) (ring.DatabaseSync, error)
	CreateBucketExpiring(ctx context.Context, database, name, expireField string, fields []ring.FieldDecl) (ring.BucketInfo, error)
	DescribeDatabase(ctx context.Context, database string, page ring.PageRequest) (ring.DatabaseDescription, error)
	DescribeBucket(ctx context.Context, database, name string) (ring.BucketInfo, error)
}

// The driver's client is the production source: the port must not need an adapter for it.
var _ restoreCreateSource = (*ring.Client)(nil)

// restoreFieldDecls turns a bucket record back into the declaration a create carries. The
// dump keeps the fields in declared order and the aggregates as a flat list, so the
// aggregates are put back on the store field each was declared on; their values are not in
// a dump and the server rebuilds them from the documents the restore writes.
func restoreFieldDecls(bucket *dumpBucket) []ring.FieldDecl {
	decls := make([]ring.FieldDecl, len(bucket.Fields))
	for index, field := range bucket.Fields {
		decls[index] = ring.FieldDecl{
			Name:       field.Name,
			Type:       field.Type,
			Of:         field.Of,
			ExpirePath: field.ExpirePath,
		}
	}
	// Both lists come from dumpBucketRecord, which writes an aggregate only for a field it
	// also writes, so every Store names a field here.
	for index, field := range bucket.Fields {
		for _, aggregate := range bucket.Aggregates {
			if aggregate.Store != field.Name {
				continue
			}
			decls[index].Aggregates = append(decls[index].Aggregates, ring.AggregateDecl{
				Kind:  aggregate.Kind,
				Field: aggregate.Field,
				By:    aggregate.By,
			})
		}
	}
	return decls
}

// restoreCreateDatabase sends one create_database on source with the record's factor and storage.
// A create that came back with an error the caller can read (CONFLICT, a refusal) is returned
// unchanged, so the caller keeps its own handling. A create whose outcome ringFrameUnknown says
// is unknown is never sent again: the row is read back with one DescribeDatabase and decided by
// restoreDatabaseCreateUnknown, which compares what the row holds with what the dump asks for and
// names the difference when they disagree. The applier's create path calls it, and it is the only
// place a create_database is sent.
func restoreCreateDatabase(ctx context.Context, source restoreCreateSource, record *dumpDB, name string, buffered bool) error {
	var err error
	if buffered {
		_, err = source.CreateDatabaseBuffered(ctx, name, record.RF, record.Storage)
	} else {
		_, err = source.CreateDatabaseWithStorage(ctx, name, record.RF, record.Storage)
	}
	if err == nil || !ringFrameUnknown(err) {
		return err
	}
	row, describeErr := source.DescribeDatabase(ctx, name, ring.PageRequest{Limit: 1})
	if describeErr != nil {
		if isRingNotFound(describeErr) {
			return restoreRefusal(`Creating database %q may or may not have been applied, and no database of that name is there now. Nothing was written into it. Read the cluster back with 'describe database %s' before you run the restore again; if the row appears, drop it and restore again.`,
				terminalSafeText(name), terminalSafeText(name))
		}
		return restoreRefusal(`Creating database %q may or may not have been applied, and the read back of its row failed: %v. Nothing is known about that database, so read it back with 'describe database %s' before you run the restore again.`,
			terminalSafeText(name), describeErr, terminalSafeText(name))
	}
	if buffered && row.Durability != ringwire.AdminDurabilityBuffered {
		return restoreRefusal(`Creating database %q may or may not have been applied, and the database that exists is durable, not buffered. Nothing was written into it. Read it with 'describe database %s', drop it if it belongs to another attempt, and run the restore again.`,
			terminalSafeText(name), terminalSafeText(name))
	}
	if difference := databaseCreateDifference(record, row); difference != "" {
		return restoreRefusal(`Creating database %q may or may not have been applied, and the database that exists is not the record's: %s. Nothing was written into it. Read it with 'describe database %s', drop it if it belongs to another attempt, and run the restore again.`,
			terminalSafeText(name), difference, terminalSafeText(name))
	}
	return nil
}

// databaseCreateDifference names how the row a create's read-back found differs from the record
// the restore asked for, or "" when the row is the record's. An empty storage word asks the server
// for its default, which is disk, so it is compared as disk.
func databaseCreateDifference(record *dumpDB, row ring.DatabaseDescription) string {
	wantStorage := record.Storage
	if wantStorage == "" {
		wantStorage = ringwire.AdminStorageDisk
	}
	if row.RF != record.RF {
		return fmt.Sprintf("it holds replication factor %d and the dump asks for %d", row.RF, record.RF)
	}
	if row.Storage != wantStorage {
		return fmt.Sprintf("it holds storage %q and the dump asks for %q", row.Storage, wantStorage)
	}
	return ""
}

// restoreCreateBucket is restoreCreateDatabase for create_bucket, with the declaration the create
// carries (decls, after the restore's link renaming) so that the read-back compares exactly what
// was asked for: the field table in order (the server's _id_ row is not part of it), each link
// target, the expire field and the aggregates. It is the only place a create_bucket is sent.
func restoreCreateBucket(ctx context.Context, source restoreCreateSource, record *dumpBucket, database string, decls []ring.FieldDecl) error {
	_, err := source.CreateBucketExpiring(ctx, database, record.Name, record.ExpireField, decls)
	if err == nil || !ringFrameUnknown(err) {
		return err
	}
	row, describeErr := source.DescribeBucket(ctx, database, record.Name)
	if describeErr != nil {
		if isRingNotFound(describeErr) {
			return restoreRefusal(`Creating bucket %q in database %q may or may not have been applied, and no bucket of that name is there now. Nothing was written into it. Read the cluster back with 'describe bucket %s in %s' before you run the restore again; if the row appears, drop it and restore again.`,
				terminalSafeText(record.Name), terminalSafeText(database), terminalSafeText(record.Name), terminalSafeText(database))
		}
		return restoreRefusal(`Creating bucket %q in database %q may or may not have been applied, and the read back of its row failed: %v. Nothing is known about that bucket, so read it back with 'describe bucket %s in %s' before you run the restore again.`,
			terminalSafeText(record.Name), terminalSafeText(database), describeErr, terminalSafeText(record.Name), terminalSafeText(database))
	}
	if difference := bucketCreateDifference(record, decls, row); difference != "" {
		return restoreRefusal(`Creating bucket %q in database %q may or may not have been applied, and the bucket that exists is not the dump's declaration: %s. Nothing was written into it. Read it with 'describe bucket %s in %s', drop it if it belongs to another attempt, and run the restore again.`,
			terminalSafeText(record.Name), terminalSafeText(database), difference, terminalSafeText(record.Name), terminalSafeText(database))
	}
	return nil
}

// bucketCreateDifference names how the row a create's read-back found differs from the
// declaration the create sent, or "" when the row is the declaration's. It compares what a
// create can differ in: the field table in order without the server's _id_ row (each name and
// type, and each link target as the create sent it, so a target the restore renamed is compared
// after the renaming), each queue field's expire path, the bucket's expire field and every
// aggregate. A row that matches only in names and types would let a restore fill somebody else's
// layout, and a double-counted aggregate lives for the life of the bucket.
func bucketCreateDifference(record *dumpBucket, decls []ring.FieldDecl, row ring.BucketInfo) string {
	fields := row.Fields
	if len(fields) > 0 && fields[0].Name == dumpBucketIDField {
		fields = fields[1:]
	}
	for index, decl := range decls {
		if index >= len(fields) {
			return fmt.Sprintf("the create asked for a field %q and the row holds only %d fields", terminalSafeText(decl.Name), len(fields))
		}
		got := fields[index]
		if got.Name != decl.Name {
			return fmt.Sprintf("field %d is %q and the create asked for %q", index+1, terminalSafeText(got.Name), terminalSafeText(decl.Name))
		}
		if got.Type != decl.Type {
			return fmt.Sprintf("field %q is a %s and the create asked for a %s", terminalSafeText(decl.Name), terminalSafeText(got.Type), terminalSafeText(decl.Type))
		}
		if got.Of != decl.Of {
			return fmt.Sprintf("field %q links to %q and the create asked for %q", terminalSafeText(decl.Name), terminalSafeText(got.Of), terminalSafeText(decl.Of))
		}
	}
	if len(fields) > len(decls) {
		return fmt.Sprintf("the row holds the extra field %q, and the create asked for %d fields", terminalSafeText(fields[len(decls)].Name), len(decls))
	}
	if row.ExpireField != record.ExpireField {
		return fmt.Sprintf("the bucket expires documents at %q and the create asked for %q", terminalSafeText(row.ExpireField), terminalSafeText(record.ExpireField))
	}
	for _, decl := range decls {
		if decl.ExpirePath == "" {
			continue
		}
		if path, found := rowExpirePath(row, decl.Name); found && path != decl.ExpirePath {
			return fmt.Sprintf("queue field %q expires its elements at %q and the create asked for %q", terminalSafeText(decl.Name), terminalSafeText(path), terminalSafeText(decl.ExpirePath))
		}
	}
	for _, decl := range decls {
		for _, aggregate := range decl.Aggregates {
			if difference := aggregateDifference(decl.Name, aggregate, row); difference != "" {
				return difference
			}
		}
	}
	return ""
}

// rowExpirePath is the element path a queue field of the row expires its elements at.
func rowExpirePath(row ring.BucketInfo, field string) (string, bool) {
	for _, expire := range row.ExpireStores {
		if expire.Field == field {
			return expire.Path, true
		}
	}
	return "", false
}

// aggregateDifference names the aggregate of one store field the row does not hold, when one
// differs, or "" when the row holds it.
func aggregateDifference(store string, aggregate ring.AggregateDecl, row ring.BucketInfo) string {
	for _, held := range row.Aggregates {
		if held.Store != store {
			continue
		}
		if held.Kind == aggregate.Kind && held.Field == aggregate.Field && held.By == aggregate.By {
			return ""
		}
		return fmt.Sprintf("the aggregate of field %q is %s, and the create asked for %s", terminalSafeText(store),
			aggregateWords(held.Kind, held.Field, held.By), aggregateWords(aggregate.Kind, aggregate.Field, aggregate.By))
	}
	return fmt.Sprintf("the create asked for %s on field %q, and the row holds none",
		aggregateWords(aggregate.Kind, aggregate.Field, aggregate.By), terminalSafeText(store))
}

// aggregateWords renders one aggregate the way a person would say it: its kind, the element path
// it sums when it sums one, and the path it groups by when it groups.
func aggregateWords(kind, field, by string) string {
	words := kind
	if field != "" {
		words += " of " + terminalSafeText(field)
	}
	if by != "" {
		words += " on " + terminalSafeText(by)
	}
	return words
}

// createDatabase makes the target database with the record's replication factor and
// storage. name is the target name and may differ from record.Name, because --as restores
// one database under another name. It is safe to repeat, so a restore resumed after an
// interruption asks for the same database again; the ring refuses every existing name with
// CONFLICT, so the existing row is read to tell a repeat from a name now holding other
// options, and only a repeat is left alone.
func (r *ringRestoreRun) createDatabase(record *dumpDB, name string) error {
	source := r.createSource()
	if err := restoreCreateDatabase(r.ctx, source, record, name, r.buffered); err != nil {
		holds, durability := r.databaseHoldsRecordOptions(source, record, name, err)
		if !holds {
			return fmt.Errorf("creating database %q: %w", name, err)
		}
		if durability == ringwire.AdminDurabilityBuffered {
			r.noteBufferedTarget(name)
		}
		return nil
	}
	if r.buffered {
		r.noteBufferedTarget(name)
	}
	return nil
}

// createSource is the client, unless a test injected one: the applier's own create path sends on
// the source a test replaces, so what a test drives is what a run sends.
func (r *ringRestoreRun) createSource() restoreCreateSource {
	if r.creates != nil {
		return r.creates
	}
	return r.client
}

// databaseHoldsRecordOptions reports whether createErr is the CONFLICT of a database that
// already exists with the record's replication factor and storage. Any other error, and a
// row that differs, stays the caller's to report. An unreadable row keeps the create's own
// error, which is the one that says what the create asked for. Durability is not one of the
// options compared: an existing empty buffered database is the repeat of a buffered run, and its
// durability word is returned so the run can end by confirming it.
func (r *ringRestoreRun) databaseHoldsRecordOptions(source restoreCreateSource, record *dumpDB, name string, createErr error) (holds bool, durability string) {
	code, isRefusal := ringRefusalCodeOf(createErr)
	if !isRefusal || code != ringwire.CodeConflict {
		return false, ""
	}
	existing, err := source.DescribeDatabase(r.ctx, name, ring.PageRequest{Limit: 1})
	if err != nil {
		return false, ""
	}
	return databaseCreateDifference(record, existing) == "", existing.Durability
}

// noteBufferedTarget records a buffered database this run wrote into, once.
func (r *ringRestoreRun) noteBufferedTarget(name string) {
	if !slices.Contains(r.bufferedTargets, name) {
		r.bufferedTargets = append(r.bufferedTargets, name)
	}
}

// ringRestoreConfirmed is what the closing confirmation reported for one database.
type ringRestoreConfirmed struct {
	Database    string `json:"database"`
	Durability  string `json:"durability"`
	SyncedNodes int32  `json:"synced_nodes"`
}

// confirmDurability ends a run that wrote into buffered databases. With --buffered each is made
// durable, which confirms every write the run made before it answers; without it a database found
// buffered stays buffered and is only synced. Every database is attempted even after one fails, so
// the run can name each one it could not confirm with the statement that finishes it; the error
// returned is the first, which is what the exit code is read from.
func (r *ringRestoreRun) confirmDurability() error {
	source := r.createSource()
	var first error
	for _, name := range r.bufferedTargets {
		safeName := terminalSafeText(name)
		var confirmed ring.DatabaseSync
		var err error
		if r.buffered {
			confirmed, err = source.AlterDatabaseDurable(r.ctx, name)
		} else {
			confirmed, err = source.SyncDatabase(r.ctx, name)
		}
		switch {
		case err != nil:
			_, _ = fmt.Fprintf(r.stderr, "durable: NOT confirmed: %s\n", terminalSafeText(strings.TrimPrefix(err.Error(), "ring: ")))
			r.unconfirmed = append(r.unconfirmed, name)
			if first == nil {
				first = fmt.Errorf("confirming database %q: %w", name, err)
			}
		case r.buffered:
			_, _ = fmt.Fprintf(r.stderr, "durable: confirmed on %s; database %s is now durable\n", syncedNodesText(confirmed.SyncedNodes), safeName)
			r.confirmed = append(r.confirmed, ringRestoreConfirmed{Database: name, Durability: "durable", SyncedNodes: confirmed.SyncedNodes})
		default:
			_, _ = fmt.Fprintf(r.stderr, "durable: confirmed on %s (database %s stays buffered: when the load is done run 'alter database %s { durability: durable }')\n",
				syncedNodesText(confirmed.SyncedNodes), safeName, safeName)
			r.confirmed = append(r.confirmed, ringRestoreConfirmed{Database: name, Durability: "buffered", SyncedNodes: confirmed.SyncedNodes})
		}
	}
	for _, name := range r.unconfirmed {
		_, _ = fmt.Fprintf(r.stderr, "Database %s is still buffered: writes answered to it are not confirmed on disk. Run 'alter database %s { durability: durable }'\n",
			terminalSafeText(name), terminalSafeText(name))
	}
	return first
}

// createBucket makes the target bucket with the record's declaration: same fields in the
// same order, each queue field's expiry path, the bucket's expiry field and its aggregates.
func (r *ringRestoreRun) createBucket(record *dumpBucket, database string) error {
	decls := restoreFieldDecls(record)
	dead := r.links.deadFields(record)
	for index := range decls {
		if slices.Contains(dead, decls[index].Name) {
			decls[index].Of = ""
			continue
		}
		decls[index].Of = r.flags.restoreOf(decls[index].Of)
	}
	if err := restoreCreateBucket(r.ctx, r.createSource(), record, database, decls); err != nil {
		return fmt.Errorf("creating bucket %q in database %q: %w", record.Name, database, err)
	}
	for _, name := range dead {
		// A failed write to stderr cannot be acted on and must not undo a bucket already made.
		_, _ = fmt.Fprintf(r.stderr, restoreDeadLinkFormat+"\n", terminalSafeText(record.Name), terminalSafeText(name), terminalSafeText(database))
		r.linksDropped++
	}
	return nil
}

// restoreDeadLinkFormat is the line printed for a field created without its link: the bucket
// it linked to was gone, or hidden from the session that dumped it, so the link pointed at
// nothing and no element is lost (spec 4.3 item 3).
const restoreDeadLinkFormat = "Bucket %q field %q of database %q was created without its link: the bucket it linked to was gone (or hidden from the session that dumped it) when the dump was taken. Its elements are restored as written."

// restoreBlobFieldLines is what the restore tells an operator about the fields a dump could
// not carry: a blobStore keeps its payloads outside the dump, so the field is recreated
// empty and the run says so instead of looking complete.
func restoreBlobFieldLines(bucket *dumpBucket, database string) []string {
	lines := make([]string, len(bucket.Unsupported))
	for index, fieldName := range bucket.Unsupported {
		lines[index] = fmt.Sprintf("Bucket %s field %s (blobStore): payloads are not in a dump, so this field restored empty.",
			terminalSafeText(database+"."+bucket.Name), terminalSafeText(fieldName))
	}
	return lines
}
