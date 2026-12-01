// Package dumpcheck reads a ring cluster back as canonical text and fills one with a known
// population, so a dump and restore can be judged by comparing two clusters and never by
// reading the dump file (the ring dump-complete spec, T1 and T7). The release
// gate scripts/dump-from-release.sh runs it through cmd/dumpcheck.
package dumpcheck

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"sort"
	"strings"

	"github.com/hoarddb/hoarddb-bson/x/bsonx/bsoncore"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/ringclient"
)

// Oracle reads everything a session can read back from a cluster. A cluster member answers
// listings only for the slots it owns (BUG-0903), so the bucket and document listings are
// asked of every member and merged; a keyed read goes through the first member, which
// forwards it to the owner. Reading through one member of three would compare two partial
// views and agree.
type Oracle struct {
	// Members is one connection per data member of the cluster, the first used for keyed reads.
	Members []*ringclient.Client
	// Databases limits the read to these databases; empty reads every one the session sees.
	Databases []string
}

// oracleValueLimit is the length above which a value prints as its length and digest.
const oracleValueLimit = 200

// oracleStoreLines is the number of elements above which a store prints as one digest.
const oracleStoreLines = 50

// Read writes the canonical text of the cluster to out, one fact per line, sorted, so two
// clusters compare with diff. It prints nothing a restore mints anew: no ids, versions,
// times or aggregate states. A document body leaves out its store-field members, which the
// server derives (a restored queue that was empty has none until its first push, spec 7).
func (o Oracle) Read(ctx context.Context, out io.Writer) error {
	databases, err := o.databases(ctx)
	if err != nil {
		return err
	}
	for _, database := range databases {
		if err := o.readDatabase(ctx, out, database); err != nil {
			return err
		}
	}
	return nil
}

// databases is the sorted list of databases to read.
func (o Oracle) databases(ctx context.Context) ([]string, error) {
	if len(o.Databases) > 0 {
		names := append([]string{}, o.Databases...)
		sort.Strings(names)
		return names, nil
	}
	var names []string
	var cursor []byte
	for {
		page, err := o.Members[0].ShowDatabases(ctx, ringclient.PageRequest{Limit: 100, Cursor: cursor})
		if err != nil {
			return nil, fmt.Errorf("listing databases: %w", err)
		}
		for _, database := range page.Databases {
			names = append(names, database.Name)
		}
		if !page.More {
			break
		}
		cursor = page.Cursor
	}
	sort.Strings(names)
	return names, nil
}

func (o Oracle) readDatabase(ctx context.Context, out io.Writer, database string) error {
	description, err := o.Members[0].DescribeDatabase(ctx, database, ringclient.PageRequest{Limit: 1})
	if err != nil {
		return fmt.Errorf("describing database %q: %w", database, err)
	}
	storage := description.Storage
	if storage == "" {
		storage = "disk"
	}
	_, _ = fmt.Fprintf(out, "DATABASE %s copies=%d storage=%s\n", quoted(database), description.RF, storage)
	buckets, err := o.buckets(ctx, database)
	if err != nil {
		return err
	}
	for _, bucket := range buckets {
		if err := o.readBucket(ctx, out, database, bucket); err != nil {
			return err
		}
	}
	return nil
}

// buckets is every active bucket of database, from every member, sorted. A bucket listed by
// two members is an overlap the fan-out rules out, so it is an error.
func (o Oracle) buckets(ctx context.Context, database string) ([]string, error) {
	seen := map[string]bool{}
	var names []string
	for index, member := range o.Members {
		var cursor []byte
		for {
			page, err := member.ShowBuckets(ctx, database, ringclient.PageRequest{Limit: 500, Cursor: cursor})
			if err != nil {
				return nil, fmt.Errorf("listing the buckets of %q on member %d: %w", database, index, err)
			}
			for _, bucket := range page.Buckets {
				if bucket.State == "dropping" {
					continue
				}
				if seen[bucket.Name] {
					return nil, fmt.Errorf("bucket %q of %q is listed by two members", bucket.Name, database)
				}
				seen[bucket.Name] = true
				names = append(names, bucket.Name)
			}
			if !page.More {
				break
			}
			cursor = page.Cursor
		}
	}
	sort.Strings(names)
	return names, nil
}

func (o Oracle) readBucket(ctx context.Context, out io.Writer, database, name string) error {
	where := database + "." + name
	info, err := o.Members[0].DescribeBucket(ctx, database, name)
	if err != nil {
		return fmt.Errorf("describing bucket %s: %w", where, err)
	}
	_, _ = fmt.Fprintf(out, "BUCKET %s expire_field=%q\n", quoted(where), info.ExpireField)
	storeFields := map[string]string{}
	for _, field := range info.Fields {
		_, _ = fmt.Fprintf(out, "  FIELD %s %s of=%q\n", quoted(field.Name), field.Type, field.Of)
		if strings.HasSuffix(field.Type, "Store") {
			storeFields[field.Name] = field.Type
		}
	}
	for _, expire := range info.ExpireStores {
		_, _ = fmt.Fprintf(out, "  EXPIRE-STORE %s path=%q\n", quoted(expire.Field), expire.Path)
	}
	aggregates := append([]ringclient.AggregateInfo(nil), info.Aggregates...)
	sort.Slice(aggregates, func(i, j int) bool { return aggregateKey(aggregates[i]) < aggregateKey(aggregates[j]) })
	for _, aggregate := range aggregates {
		_, _ = fmt.Fprintf(out, "  AGGREGATE %s\n", aggregateKey(aggregate))
	}
	documents, err := o.documents(ctx, database, name)
	if err != nil {
		return err
	}
	_, _ = fmt.Fprintf(out, "  LISTED %d\n", len(documents))
	bucket := o.Members[0].Bucket(database, name)
	for _, document := range documents {
		body, err := withoutMembers(document.Body, storeFields)
		if err != nil {
			return fmt.Errorf("reading the body of %s[%s]: %w", where, quoted(document.ID), err)
		}
		_, _ = fmt.Fprintf(out, "  DOC %s %s\n", quoted(document.ID), shown(body))
		for _, field := range info.Fields {
			if _, isStore := storeFields[field.Name]; !isStore {
				continue
			}
			if err := readStore(ctx, out, bucket, document.ID, field, aggregates); err != nil {
				return fmt.Errorf("reading %s[%s].%s: %w", where, quoted(document.ID), field.Name, err)
			}
		}
	}
	return nil
}

// documents is every document of the bucket from every member, sorted by id.
func (o Oracle) documents(ctx context.Context, database, name string) ([]ringclient.Entry, error) {
	var documents []ringclient.Entry
	seen := map[string]bool{}
	for index, member := range o.Members {
		bucket := member.Bucket(database, name)
		var cursor []byte
		for {
			page, err := bucket.List(ctx, nil, ringclient.PageRequest{Limit: 200, Cursor: cursor})
			var refusal *ringclient.Error
			if errors.As(err, &refusal) && refusal.Code == cluster.CodeResultTooLarge {
				// A first document over the 16 MiB page: list the ids alone and read each by key.
				page, err = projectedPage(ctx, bucket, cursor)
			}
			if err != nil {
				return nil, fmt.Errorf("listing %s.%s on member %d: %w", database, name, index, err)
			}
			for _, entry := range page.Entries {
				if seen[entry.ID] {
					return nil, fmt.Errorf("document %s of %s.%s is listed by two members", quoted(entry.ID), database, name)
				}
				seen[entry.ID] = true
				documents = append(documents, entry)
			}
			if !page.More {
				break
			}
			cursor = page.Cursor
		}
	}
	sort.Slice(documents, func(i, j int) bool { return documents[i].ID < documents[j].ID })
	return documents, nil
}

// projectedPage is the page a refused list would have been, read as its ids and then a get of
// each, so a document the page ceiling cannot carry is still read back.
func projectedPage(ctx context.Context, bucket *ringclient.Bucket, cursor []byte) (ringclient.EntryPage, error) {
	ids, err := bucket.List(ctx, nil, ringclient.PageRequest{Limit: 200, Cursor: cursor, Fields: []string{"_id_"}})
	if err != nil {
		return ringclient.EntryPage{}, fmt.Errorf("listing the ids of a page the list refused: %w", err)
	}
	entries := make([]ringclient.Entry, 0, len(ids.Entries))
	for _, entry := range ids.Entries {
		body, err := bucket.Get(ctx, entry.ID)
		if err != nil {
			return ringclient.EntryPage{}, fmt.Errorf("reading document %s by key: %w", quoted(entry.ID), err)
		}
		entries = append(entries, ringclient.Entry{ID: entry.ID, Body: body})
	}
	ids.Entries = entries
	return ids, nil
}

// readStore prints one store field of one document: its count, its elements in list order
// with keys and priorities, and the value of each aggregate declared on it. An empty store
// prints nothing, so a restored store that holds nothing reads as the source's.
func readStore(ctx context.Context, out io.Writer, bucket *ringclient.Bucket, id string, field ringclient.FieldInfo, aggregates []ringclient.AggregateInfo) error {
	count, err := bucket.StoreCount(ctx, id, field.Name)
	if err != nil {
		return fmt.Errorf("counting: %w", err)
	}
	if field.Type == "blobStore" {
		if count != 0 {
			_, _ = fmt.Fprintf(out, "    STORE %s blobStore count=%d\n", quoted(field.Name), count)
		}
		return nil
	}
	var lines []string
	var after []byte
	for {
		page, err := bucket.StoreList(ctx, id, field.Name, 1000, after)
		if err != nil {
			return fmt.Errorf("listing: %w", err)
		}
		for index, element := range page.Elements {
			line := fmt.Sprintf("      EL %d", len(lines))
			if index < len(page.Keys) {
				line += " key=" + quoted(page.Keys[index])
			}
			if index < len(page.Priorities) {
				line += fmt.Sprintf(" prio=%d", page.Priorities[index])
			}
			lines = append(lines, line+" "+shown(element))
		}
		if !page.More {
			break
		}
		after = page.Cursor
	}
	if count == 0 && len(lines) == 0 {
		return nil
	}
	_, _ = fmt.Fprintf(out, "    STORE %s %s count=%d listed=%d\n", quoted(field.Name), field.Type, count, len(lines))
	if len(lines) > oracleStoreLines {
		sum := sha256.Sum256([]byte(strings.Join(lines, "\n")))
		_, _ = fmt.Fprintf(out, "      ELEMENTS-DIGEST %x\n", sum[:12])
	} else {
		for _, line := range lines {
			_, _ = fmt.Fprintln(out, line)
		}
	}
	for _, aggregate := range aggregates {
		if aggregate.Store != field.Name {
			continue
		}
		page, err := bucket.Aggregate(ctx, id, field.Name, ringclient.AggregateQuery{Kind: aggregate.Kind, Field: aggregate.Field, By: aggregate.By, Limit: 1000})
		if err != nil {
			return fmt.Errorf("reading the aggregate %s: %w", aggregateKey(aggregate), err)
		}
		_, _ = fmt.Fprintf(out, "      AGGREGATE-VALUE %s %s more=%v\n", aggregateKey(aggregate), shown(page.Document), page.More)
	}
	return nil
}

// withoutMembers returns body without the members named in skip, byte for byte otherwise.
func withoutMembers(body []byte, skip map[string]string) ([]byte, error) {
	elements, err := bsoncore.Document(body).Elements()
	if err != nil {
		return nil, err
	}
	kept := make([][]byte, 0, len(elements))
	for _, element := range elements {
		if _, skipped := skip[element.Key()]; skipped {
			continue
		}
		kept = append(kept, element)
	}
	return bsoncore.BuildDocument(nil, kept...), nil
}

func aggregateKey(aggregate ringclient.AggregateInfo) string {
	return fmt.Sprintf("%s %s field=%q by=%q", quoted(aggregate.Store), aggregate.Kind, aggregate.Field, aggregate.By)
}

// shown is a value as hex, or its length and digest when it is long.
func shown(raw []byte) string {
	if len(raw) > oracleValueLimit {
		sum := sha256.Sum256(raw)
		return fmt.Sprintf("<%d bytes sha256 %x>", len(raw), sum[:8])
	}
	return hex.EncodeToString(raw)
}

// quoted is a name as Go quotes it, or its length and digest when it is long.
func quoted(text string) string {
	if len(text) > 80 {
		sum := sha256.Sum256([]byte(text))
		return fmt.Sprintf("<%d-byte name sha256 %x>", len(text), sum[:6])
	}
	return fmt.Sprintf("%q", text)
}
