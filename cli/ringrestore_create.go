package cli

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/ringclient"
)

// restoreDDLTries is how many times a restore sends one create in all when the ring answers
// UNAVAILABLE or DECL_UNAVAILABLE: the first send and the resends.
const restoreDDLTries = 5

// restoreDDLRetryWait is the wait between two sends of a create. It is a variable only so a test
// can shorten it.
var restoreDDLRetryWait = time.Second

// retryCreate runs one create and sends it again while the ring answers UNAVAILABLE. A create
// database and a create bucket are safe to repeat: the UNAVAILABLE texts of the create path
// ("has an unknown outcome", "was not ordered here") say so, a repeat of an equal declaration
// answers the existing bucket, and a name now held by another declaration is BUCKET_EXISTS or
// CONFLICT, which is not UNAVAILABLE and is returned at once.
//
// One UNAVAILABLE says the opposite to a person: the give-up text of a proposal that may have
// been committed ("Do not run it again yet"). That advice and this resend differ on purpose.
// A person who repeats a create blind could be surprised by the answer; the restore knows the
// declaration it asked for, so a repeat after a commit creates nothing twice: a database that
// exists is CONFLICT, which createDatabase turns into success when its replication factor and
// storage are the record's, and a bucket with an equal declaration answers the existing bucket.
//
// DECL_UNAVAILABLE is resent the same way: the bucket's declaration could not be read because
// the node that stores it is down or slow, nothing was written, and before the server coded
// that read it reached the restore as UNAVAILABLE.
//
// NO_QUORUM and LEASE_LAPSED are waited out inside ringclient. After the last try the refusal
// is the caller's.
func (r *ringRestoreRun) retryCreate(create func() error) error {
	for attempt := 1; ; attempt++ {
		err := create()
		var refusal *ringclient.Error
		if err == nil || !errors.As(err, &refusal) || !resendsCreate(refusal.Code) || attempt >= restoreDDLTries {
			return err
		}
		timer := time.NewTimer(restoreDDLRetryWait)
		select {
		case <-timer.C:
		case <-r.ctx.Done():
			timer.Stop()
			return fmt.Errorf("waiting to send a create again: %w", context.Cause(r.ctx))
		}
	}
}

// resendsCreate reports whether a create refused with code is sent again.
func resendsCreate(code cluster.Code) bool {
	return code == cluster.CodeUnavailable || code == cluster.CodeDeclUnavailable
}

// restoreFieldDecls turns a bucket record back into the declaration a create carries. The
// dump keeps the fields in declared order and the aggregates as a flat list, so the
// aggregates are put back on the store field each was declared on; their values are not in
// a dump and the server rebuilds them from the documents the restore writes.
func restoreFieldDecls(bucket *dumpBucket) []ringclient.FieldDecl {
	decls := make([]ringclient.FieldDecl, len(bucket.Fields))
	for index, field := range bucket.Fields {
		decls[index] = ringclient.FieldDecl{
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
			decls[index].Aggregates = append(decls[index].Aggregates, ringclient.AggregateDecl{
				Kind:  aggregate.Kind,
				Field: aggregate.Field,
				By:    aggregate.By,
			})
		}
	}
	return decls
}

// createDatabase makes the target database with the record's replication factor and
// storage. name is the target name and may differ from record.Name, because --as restores
// one database under another name. It is safe to repeat, so a restore resumed after an
// interruption asks for the same database again; the ring refuses every existing name with
// CONFLICT, so the existing row is read to tell a repeat from a name now holding other
// options, and only a repeat is left alone.
func (r *ringRestoreRun) createDatabase(record *dumpDB, name string) error {
	err := r.retryCreate(func() error {
		_, createErr := r.client.CreateDatabaseWithStorage(r.ctx, name, record.RF, record.Storage)
		return createErr
	})
	if err != nil {
		if r.databaseHoldsRecordOptions(record, name, err) {
			return nil
		}
		return fmt.Errorf("creating database %q: %w", name, err)
	}
	return nil
}

// databaseHoldsRecordOptions reports whether createErr is the CONFLICT of a database that
// already exists with the record's replication factor and storage. Any other error, and a
// row that differs, stays the caller's to report. An unreadable row keeps the create's own
// error, which is the one that says what the create asked for.
func (r *ringRestoreRun) databaseHoldsRecordOptions(record *dumpDB, name string, createErr error) bool {
	var refusal *ringclient.Error
	if !errors.As(createErr, &refusal) || refusal.Code != cluster.CodeConflict {
		return false
	}
	existing, err := r.client.DescribeDatabase(r.ctx, name, ringclient.PageRequest{Limit: 1})
	if err != nil {
		return false
	}
	// An empty storage word asks the server for its default, which is disk.
	wantStorage := record.Storage
	if wantStorage == "" {
		wantStorage = cluster.StorageWordDisk
	}
	return existing.RF == record.RF && existing.Storage == wantStorage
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
	err := r.retryCreate(func() error {
		_, createErr := r.client.CreateBucketExpiring(r.ctx, database, record.Name, record.ExpireField, decls)
		return createErr
	})
	if err != nil {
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
