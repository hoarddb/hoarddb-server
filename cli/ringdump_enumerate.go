package cli

import (
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"

	"github.com/hoarddb/hoarddb-go/ring"
	ringwire "github.com/hoarddb/hoarddb-wire"
)

// The words of a bucket's declaration and of its state that the enumeration acts on.
const (
	// dumpBucketIDField is the id member of a bucket's field table. The doc record's id
	// carries it, so it is not a declared field of the bucket record.
	dumpBucketIDField = "_id_"
	// dumpBlobStoreWord is the store word of a blob field, whose payload no ring request
	// writes or lists (cluster/wire/node_ops.go:takesVerb takes only count on it).
	dumpBlobStoreWord = "blobStore"
	// dumpBucketDroppingState is the state of a bucket that is leaving. It is still listed
	// by ShowBuckets and is not dumped.
	dumpBucketDroppingState = "dropping"
)

// ringDumpDroppingBucketFormat is the warning of a bucket that is being dropped. A
// restore cannot recreate it from a record, so it is left out and the run says so
// instead of failing.
const ringDumpDroppingBucketFormat = "Bucket %s is being dropped, so it is not in this dump.\n"

// The warnings of a bucket that was dropped after the dump had begun to read it. What was
// read before the drop stays in the file and the run goes on. They say which part of the
// entity in progress is in the file, because that differs by mode: --parallel 1 writes an
// entity straight to the file, so a part of it can be there; a parallel run reads it into a
// buffer that is thrown away. The texts never carry the server's numeric ids: a developer
// cannot act on "bucket 7 in database 2".
const (
	ringDumpBucketDroppedSerialFormat   = "Bucket %s was dropped while the dump was reading it, so this file holds only what was read before the drop; the entity being read at that moment may be only partly in it.\n"
	ringDumpBucketDroppedParallelFormat = "Bucket %s was dropped while the dump was reading it, so this file holds only what was read before the drop; the entities being read at that moment are not in it.\n"
)

// ringDumpBucketDroppedBeforeReadFormat is the warning of a bucket that was listed and then
// dropped before its declaration could be read: nothing of it was written, and the run goes
// on with the next bucket.
const ringDumpBucketDroppedBeforeReadFormat = "Bucket %s was dropped before the dump could read it, so it is not in this file.\n"

// ringDumpBucketNotFoundFormat is the refusal of --bucket for a bucket the ring does not
// hold. It names the statement that lists what exists.
const ringDumpBucketNotFoundFormat = `Bucket %q not found in database %q. Run 'show buckets in %s' to list what exists.`

// errBucketLeftDuringTheDump ends one bucket's reading when the ring says the bucket is
// dropping or already gone. dumpBucket turns it into the by-name warning and goes on with
// the next bucket, so it never reaches the run's failure path and the exit stays 0.
var errBucketLeftDuringTheDump = errors.New("the bucket was dropped while the dump was reading it")

// bucketLeftDuringTheDump reports whether err is the ring saying the bucket this read names
// has left: the code BUCKET_DROPPING, a NOT_FOUND on a read that names no document, or the
// numeric sentence a node builds when it lost the bucket's declaration.
//
// forDocumentPage is true for a read that names no document - a ListDocuments page and
// DescribeBucket - because there a NOT_FOUND can only mean the
// bucket. A StoreList's NOT_FOUND is the document deleted after its List page, which the
// dump already handles as the "document deleted" case and which is not a bucket that left
// (cli/ringdump_stores.go:documentIsGone).
//
// The sentence is matched by its words and never by its ids: cluster/wire/node.go builds it
// from numeric ids ("bucket 7 in database 2 is being dropped or was dropped: ..."), and a
// developer cannot act on an id. Two conditions are the same event (a node that lost the
// declaration, and an owner that refuses a dropping bucket), so both are a warning.
func bucketLeftDuringTheDump(err error, forDocumentPage bool) bool {
	refusal, isRefusal := ringRefusalOf(err)
	if !isRefusal {
		return false
	}
	if refusal.Code == ringwire.CodeBucketDropping {
		return true
	}
	if strings.Contains(refusal.Message, "is being dropped or was dropped") {
		return true
	}
	return forDocumentPage && refusal.Code == ringwire.CodeNotFound
}

// ringDumpNoBucketsFormat is the refusal of a run that wrote no bucket at all: a file with
// no bucket would restore into nothing while looking like a backup.
const ringDumpNoBucketsFormat = `The ring holds no buckets in %s, so there is nothing to dump. Run 'show buckets in <database>' to list what exists, or 'create bucket <name> in <database> { Name string }' to create one.`

// ringDumpAnyDatabase names the scope of a run with no --db flag. Listing the databases
// the session may see would be work that grows with the ring, so the refusal says what
// the scope was instead of naming it.
const ringDumpAnyDatabase = "any database this session may see"

// enumerate writes the dump's db and bucket records: every database in scope, in the
// order the server lists it, each followed by its buckets. It pages and writes as it
// goes, so it holds one page and one declaration at a time and no list of names: the
// only names it keeps are the --db ones from the flags.
func (r *ringDumpRun) enumerate() error {
	if err := r.eachDatabase(r.dumpDatabase); err != nil {
		return err
	}
	return r.refuseWhenNoBucketWasWritten()
}

// eachDatabase calls visit for every database in scope, in the order the server lists them, one page
// at a time.
func (r *ringDumpRun) eachDatabase(visit func(name string) error) error {
	wanted := make(map[string]bool, len(r.flags.databases))
	for _, name := range r.flags.databases {
		wanted[name] = true
	}
	var cursor []byte
	for {
		page, err := r.source.ShowDatabases(r.ctx, ring.PageRequest{Cursor: cursor})
		if err != nil {
			return fmt.Errorf("listing the databases this session may see: %w", err)
		}
		for _, database := range page.Databases {
			if len(wanted) > 0 && !wanted[database.Name] {
				continue
			}
			if err := visit(database.Name); err != nil {
				return err
			}
		}
		if !page.More {
			return nil
		}
		cursor = page.Cursor
	}
}

// dumpDatabase writes a database's db record and then its buckets. The rf and storage
// come from DescribeDatabase; its bucket list is ignored, because the buckets are paged
// by ShowBuckets, where a dropping one can be told apart.
func (r *ringDumpRun) dumpDatabase(name string) error {
	description, err := r.source.DescribeDatabase(r.ctx, name, ring.PageRequest{Limit: 1})
	if err != nil {
		return fmt.Errorf("describing database %q: %w", name, err)
	}
	record := &dumpDB{T: dumpKindDB, Name: name, RF: description.RF, Storage: description.Storage}
	if err := r.writer.WriteRecord(record); err != nil {
		return fmt.Errorf("writing the db record of %q: %w", name, err)
	}
	r.counters.Databases++
	return r.dumpBuckets(name)
}

// dumpBuckets writes the bucket records of one database, one ShowBuckets page at a time.
// --bucket names one bucket instead, which is described without scanning the database.
func (r *ringDumpRun) dumpBuckets(database string) error {
	if r.flags.bucket != "" {
		return r.dumpBucket(database, r.flags.bucket, true)
	}
	var cursor []byte
	for {
		page, err := r.source.ShowBuckets(r.ctx, database, ring.PageRequest{Cursor: cursor})
		if err != nil {
			return fmt.Errorf("listing the buckets of database %q: %w", database, err)
		}
		for _, bucket := range page.Buckets {
			if bucket.State == dumpBucketDroppingState {
				r.warnDroppingBucket(database, bucket.Name)
				continue
			}
			if err := r.dumpBucket(database, bucket.Name, false); err != nil {
				return err
			}
		}
		if !page.More {
			return nil
		}
		cursor = page.Cursor
	}
}

// dumpBucket writes one bucket's record. named says the bucket came from --bucket, so a
// NOT_FOUND is the refusal that names the listing statement rather than an error the
// operator cannot act on: a named bucket keeps its refusal when it has vanished, and a
// listed one becomes a warning and the run goes on with the next bucket.
func (r *ringDumpRun) dumpBucket(database, name string, named bool) error {
	declaration, err := r.source.DescribeBucket(r.ctx, database, name)
	if err != nil {
		if code, isRefusal := ringRefusalCodeOf(err); named && isRefusal && code == ringwire.CodeNotFound {
			return &RingError{Exit: ExitRefused,
				Message: fmt.Sprintf(ringDumpBucketNotFoundFormat, name, database, database), Err: err}
		}
		// A bucket that was listed and dropped before its declaration was read left nothing to
		// write: say so by name and keep going. forDocumentPage is true here because a
		// DescribeBucket names no document, so its NOT_FOUND can only be the bucket.
		if !named && bucketLeftDuringTheDump(err, true) {
			r.warnBucketDroppedBeforeRead(database, name)
			return nil
		}
		return fmt.Errorf("describing bucket %s.%s: %w", database, name, err)
	}
	// A bucket can start dropping between the page and its declaration, and --bucket names
	// one without a page, so the state of the declaration is the one that decides.
	if declaration.State == dumpBucketDroppingState {
		r.warnDroppingBucket(database, name)
		return nil
	}
	if err := r.writer.WriteRecord(dumpBucketRecord(declaration)); err != nil {
		return fmt.Errorf("writing the bucket record of %s.%s: %w", database, name, err)
	}
	r.counters.Buckets++
	r.noteLinks(database, name, declaration)
	// The bucket's entities follow here, with this declaration in hand; nothing about the
	// bucket is kept once its records are written, so a run's memory is one page, one
	// declaration and one document page whatever the ring holds.
	if err := r.dumpDocuments(database, name, declaration); err != nil {
		if errors.Is(err, errBucketLeftDuringTheDump) {
			// The bucket left while its documents or stores were read. What was read is
			// already in the file, so the run warns by name and goes on: a dropped bucket is
			// not a failure of the dump, whose exit stays 0.
			r.warnBucketDroppedWhileRead(database, name)
			return nil
		}
		if errors.Is(err, errBucketNotInSnapshot) {
			r.warnBucketNotInSnapshot(database, name)
			return nil
		}
		return err
	}
	return nil
}

// refuseWhenNoBucketWasWritten is the empty-dump refusal: a run that enumerated
// every database in scope and wrote no bucket stops before the file is completed,
// so no final file and no .partial are left behind.
func (r *ringDumpRun) refuseWhenNoBucketWasWritten() error {
	if r.counters.Buckets > 0 {
		return nil
	}
	return &RingError{Message: fmt.Sprintf(ringDumpNoBucketsFormat, r.dumpScopeNames()), Exit: ExitRefused}
}

// dumpScopeNames is the database list the empty-dump refusal names: the --db flags,
// quoted and comma separated, or the phrase for the whole ring. It is built from the flags
// and never from the databases the run listed, so it costs nothing that grows with the ring.
func (r *ringDumpRun) dumpScopeNames() string {
	if len(r.flags.databases) == 0 {
		return ringDumpAnyDatabase
	}
	quoted := make([]string, len(r.flags.databases))
	for index, name := range r.flags.databases {
		quoted[index] = fmt.Sprintf("%q", terminalSafeText(name))
	}
	return strings.Join(quoted, ", ")
}

// warnDroppingBucket says on stderr that a bucket that is leaving is not in the dump.
func (r *ringDumpRun) warnDroppingBucket(database, name string) {
	_, _ = fmt.Fprintf(r.stderr, ringDumpDroppingBucketFormat, terminalSafeText(database+"."+name))
	r.leftOut.add(leftOutDroppedBucket, leftOutDroppedBucketWhy, leftOutDroppedBucketFix, database+"."+name)
}

// warnBucketDroppedWhileRead says that a bucket was dropped after part of it was written:
// the file holds what was read before the drop. It names the bucket as the developer writes
// it, never by the server's numeric ids.
func (r *ringDumpRun) warnBucketDroppedWhileRead(database, name string) {
	format := ringDumpBucketDroppedParallelFormat
	if r.parallel <= 1 {
		format = ringDumpBucketDroppedSerialFormat
	}
	_, _ = fmt.Fprintf(r.stderr, format, terminalSafeText(database+"."+name))
	r.leftOut.add(leftOutDroppedBucket, leftOutDroppedBucketWhy, leftOutDroppedBucketFix, database+"."+name)
}

// warnBucketDroppedBeforeRead says that a listed bucket was gone before its declaration
// could be read, so nothing of it is in the file.
func (r *ringDumpRun) warnBucketDroppedBeforeRead(database, name string) {
	_, _ = fmt.Fprintf(r.stderr, ringDumpBucketDroppedBeforeReadFormat, terminalSafeText(database+"."+name))
	r.leftOut.add(leftOutDroppedBucket, leftOutDroppedBucketWhy, leftOutDroppedBucketFix, database+"."+name)
}

// dumpBucketRecord is the bucket record of a declaration: the fields in the order the
// ring reports them (its declaration order) without _id_, each with the expire_path of
// its queue field, the bucket's own expire_field and its aggregates. unsupported stays
// empty: a format 2 dump leaves nothing of a field out, and a blob field holds no payload on
// the ring.
func dumpBucketRecord(declaration ring.BucketInfo) *dumpBucket {
	expirePaths := make(map[string]string, len(declaration.ExpireStores))
	for _, store := range declaration.ExpireStores {
		expirePaths[store.Field] = store.Path
	}
	record := &dumpBucket{
		T:           dumpKindBucket,
		DB:          declaration.Database,
		Name:        declaration.Name,
		Fields:      []dumpField{},
		ExpireField: declaration.ExpireField,
		Aggregates:  []dumpAggregate{},
		Unsupported: []string{},
	}
	for _, field := range declaration.Fields {
		if field.Name == dumpBucketIDField {
			continue
		}
		record.Fields = append(record.Fields, dumpField{
			Name:       field.Name,
			Type:       field.Type,
			Of:         field.Of,
			ExpirePath: expirePaths[field.Name],
		})
	}
	for _, aggregate := range declaration.Aggregates {
		record.Aggregates = append(record.Aggregates, dumpAggregate{
			Store: aggregate.Store,
			Kind:  aggregate.Kind,
			Field: aggregate.Field,
			By:    aggregate.By,
		})
	}
	return record
}

// noteLinks looks at the links of a bucket whose record was just written. A link the server
// prints as <unavailable> is dead at once. Any other link to a bucket of a database in the
// dump's scope adds its target to linkTargets, a set of distinct targets: no place string is
// kept, because the places are read back from the file at the end (resolveLinks), and a million
// buckets that link to one shared bucket cost one entry.
func (r *ringDumpRun) noteLinks(database, bucket string, declaration ring.BucketInfo) {
	own := linkBucketKey{db: database, name: bucket}
	for _, field := range declaration.Fields {
		switch field.Of {
		case "":
		case linkUnavailableWord:
			r.leftOut.add(leftOutDeadLink, leftOutDeadLinkWhy, leftOutDeadLinkFix, database+"."+bucket+"."+field.Name)
		default:
			target := linkTargetOf(&dumpBucket{DB: database}, field.Of)
			if target == own || !r.inScope(target.db) {
				continue
			}
			if r.linkTargets == nil {
				r.linkTargets = map[linkBucketKey]struct{}{}
			}
			r.linkTargets[target] = struct{}{}
		}
	}
}

// inScope reports whether a database is one this dump reads: any, or one named by --db.
func (r *ringDumpRun) inScope(database string) bool {
	return len(r.flags.databases) == 0 || slices.Contains(r.flags.databases, database)
}

// linkTargetState is what the ring said of one link target at the end of the dump.
type linkTargetState struct {
	// gone is true for a target the ring no longer describes, hides from this session, or is
	// dropping.
	gone bool
}

// linkSite is a field that links to a target, for the lines the dump prints.
type linkSite struct{ database, bucket, field, target string }

// resolveLinks decides every link target the run noted, once, after the last bucket. It asks the
// ring about each distinct target (gone, hidden from this session or dropping: gone), then reads
// the bucket records already written to the partial file, once, to learn which of the targets the
// file holds and which fields link to them. The file, not a set of every bucket written, is what
// remembers: memory stays one entry per distinct target.
//
//   - A gone target the file does not hold: its fields are dead links (restore creates them
//     without the link). A gone target the file holds is a link restore keeps: the bucket is
//     in the file, though dropped since.
//   - A target that still exists and the file does not hold (a scope that left it out, such as
//     --bucket) is no dead link, but restore refuses the file, so the dump says so now.
func (r *ringDumpRun) resolveLinks() error {
	if len(r.linkTargets) == 0 {
		return nil
	}
	states := make(map[linkBucketKey]linkTargetState, len(r.linkTargets))
	for target := range r.linkTargets {
		declaration, err := r.source.DescribeBucket(r.ctx, target.db, target.name)
		code, isRefusal := ringRefusalCodeOf(err)
		hidden := err != nil && isRefusal && (code == ringwire.CodeNotFound || code == ringwire.CodePermissionDenied)
		if err != nil && !hidden {
			return fmt.Errorf("checking that bucket %s.%s, which a field links to, still exists: %w", target.db, target.name, err)
		}
		states[target] = linkTargetState{gone: hidden || declaration.State == dumpBucketDroppingState}
	}
	held, goneSites, aliveLinks, err := r.readLinksFromTheFile(states)
	if err != nil {
		return err
	}
	for _, site := range goneSites {
		if !held[linkTargetOf(&dumpBucket{DB: site.database}, site.target)] {
			r.leftOut.add(leftOutDeadLink, leftOutDeadLinkWhy, leftOutDeadLinkFix, site.database+"."+site.bucket+"."+site.field)
		}
	}
	var leftOutSites []linkSite
	leftOutCount := 0
	for target, links := range aliveLinks {
		if held[target] {
			continue
		}
		leftOutCount += links.count
		leftOutSites = append(leftOutSites, links.first...)
	}
	slices.SortFunc(leftOutSites, func(a, b linkSite) int {
		return strings.Compare(a.database+"."+a.bucket+"."+a.field, b.database+"."+b.bucket+"."+b.field)
	})
	if len(leftOutSites) > leftOutPrintedPlaces {
		leftOutSites = leftOutSites[:leftOutPrintedPlaces]
	}
	if entry := r.leftOut.entry(leftOutDeadLink); entry != nil && entry.WhereMore > 0 {
		return &RingError{Exit: ExitRefused, Message: fmt.Sprintf(
			"This dump finds more than %s fields linked to buckets that no longer exist, more than a file can name. Drop those fields on the source ('alter bucket <bucket> in <db> { drop <field> }'), then dump again",
			formatCount(leftOutDeadLinkLimit))}
	}
	for _, site := range leftOutSites {
		_, _ = fmt.Fprintf(r.stderr, "Bucket %q field %q of database %q links to bucket %q, which is not in this file (this dump's scope left it out), so restore will refuse this file. Dump the whole database with 'hoarddb dump --db %s', or restore into a ring that already holds %q.\n",
			terminalSafeText(site.bucket), terminalSafeText(site.field), terminalSafeText(site.database), terminalSafeText(site.target), terminalSafeText(site.database), terminalSafeText(site.target))
	}
	if leftOutCount > len(leftOutSites) {
		_, _ = fmt.Fprintf(r.stderr, "and %s more fields link to buckets that are not in this file.\n", formatCount(int64(leftOutCount-len(leftOutSites))))
	}
	return nil
}

// aliveLinks is the fields that link to one target that still exists: how many, and the first
// few, which are all a printed line needs.
type aliveLinks struct {
	count int
	first []linkSite
}

// readLinksFromTheFile reads the bucket records written so far, in one pass, and returns which
// of the noted targets the file holds, the fields that link to a target that is gone (needed in
// full: they are the dead set), and for the targets that still exist only a count and the first
// few fields (needed only if the file turns out not to hold the target). Memory is the dead
// links, which the file names anyway, and a few lines per distinct target.
func (r *ringDumpRun) readLinksFromTheFile(states map[linkBucketKey]linkTargetState) (held map[linkBucketKey]bool, gone []linkSite, alive map[linkBucketKey]*aliveLinks, err error) {
	skimmer, err := openDumpSkimmer(r.writer.partialPath)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("reading back the buckets written so far to settle their links: %w", err)
	}
	defer func() { _ = skimmer.close() }()
	held = map[linkBucketKey]bool{}
	alive = map[linkBucketKey]*aliveLinks{}
	for {
		record, _, err := skimmer.next()
		if errors.Is(err, io.EOF) {
			return held, gone, alive, nil
		}
		if err != nil {
			return nil, nil, nil, fmt.Errorf("reading back the buckets written so far to settle their links: %w", err)
		}
		bucket, isBucket := record.(*dumpBucket)
		if !isBucket {
			continue
		}
		key := linkBucketKey{db: bucket.DB, name: bucket.Name}
		if _, noted := states[key]; noted {
			held[key] = true
		}
		for _, field := range bucket.Fields {
			if field.Of == "" || field.Of == linkUnavailableWord {
				continue
			}
			target := linkTargetOf(bucket, field.Of)
			state, noted := states[target]
			if !noted {
				continue
			}
			site := linkSite{database: bucket.DB, bucket: bucket.Name, field: field.Name, target: field.Of}
			if state.gone {
				gone = append(gone, site)
				continue
			}
			links := alive[target]
			if links == nil {
				links = &aliveLinks{}
				alive[target] = links
			}
			links.count++
			if len(links.first) < leftOutPrintedPlaces {
				links.first = append(links.first, site)
			}
		}
	}
}
