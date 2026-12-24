package cli

import (
	"context"
	"crypto/rand"
	"fmt"
	"sync"

	"github.com/hoarddb/hoarddb-go/ring"
	ringwire "github.com/hoarddb/hoarddb-wire"
)

// settleAckCap is the most acks one field gets. With consumers stopped and the longest lease
// waited out no field holds that many abandoned leases, so a field that reaches it has a
// writer or a consumer running.
const settleAckCap = 1000

// settleRefusalFormat is the refusal of a settle the session may not make: an ack is a
// write. The run's closing sentence says no file was written.
const settleRefusalFormat = "--settle-queues needs the writer role on database %q (user %q may not write there). Run the dump as a user who may write to every database, or leave out --settle-queues"

// settleQueues settles every queue field in scope before the dump opens its snapshot: a message
// given back after it would not be in the file. It is a pass of its own over the ids of the
// documents of every bucket with a queue field. A bucket or a document that leaves meanwhile has
// nothing to settle, and the reading pass says what became of the bucket.
func (r *ringDumpRun) settleQueues() error {
	return r.eachDatabase(func(database string) error {
		if r.flags.bucket != "" {
			return r.settleBucket(database, r.flags.bucket)
		}
		var cursor []byte
		for {
			page, err := r.source.ShowBuckets(r.ctx, database, ring.PageRequest{Cursor: cursor})
			if err != nil {
				return fmt.Errorf("listing the buckets of database %q to settle their queues: %w", database, err)
			}
			for _, bucket := range page.Buckets {
				if bucket.State == dumpBucketDroppingState {
					continue
				}
				if err := r.settleBucket(database, bucket.Name); err != nil {
					return err
				}
			}
			if !page.More {
				return nil
			}
			cursor = page.Cursor
		}
	})
}

// settleBucket settles the queue fields of every document of one bucket.
func (r *ringDumpRun) settleBucket(database, bucket string) error {
	declaration, err := r.source.DescribeBucket(r.ctx, database, bucket)
	if bucketLeftDuringTheDump(err, true) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("describing bucket %s.%s to settle its queues: %w", database, bucket, err)
	}
	var queues []ring.FieldInfo
	for _, field := range declaration.Fields {
		if field.Type == dumpFifoStoreWord || field.Type == dumpLifoStoreWord {
			queues = append(queues, field)
		}
	}
	if len(queues) == 0 {
		return nil
	}
	var cursor []byte
	for {
		var page ring.EntryPage
		err := r.retryMovedPage(fmt.Sprintf("the document ids of %s.%s", database, bucket), func() error {
			answered, err := r.source.ListDocuments(r.ctx, database, bucket, ring.PageRequest{
				Limit: ringDumpListPageSize, Cursor: cursor, Fields: []string{dumpBucketIDField},
			})
			page = answered
			return err
		})
		if bucketLeftDuringTheDump(err, true) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("listing the documents of %s.%s to settle their queues: %w", database, bucket, err)
		}
		if err := r.settlePage(database, bucket, queues, page.Entries); err != nil {
			if bucketLeftDuringTheDump(err, false) {
				return nil
			}
			return err
		}
		if !page.More {
			return nil
		}
		cursor = page.Cursor
	}
}

// settlePage settles the documents of one page, --parallel at a time: each costs at least three round
// trips. The first failure stops the page.
func (r *ringDumpRun) settlePage(database, bucket string, queues []ring.FieldInfo, entries []ring.Entry) error {
	ctx, cancel := context.WithCancelCause(r.ctx)
	defer cancel(nil)
	ids := make(chan string)
	var workers sync.WaitGroup
	for range min(r.parallel, len(entries)) {
		workers.Go(func() {
			for id := range ids {
				for _, field := range queues {
					if err := r.settleField(dumpEntityRecord{ctx: ctx, database: database, bucket: bucket, id: id}, field); err != nil {
						cancel(err)
						return
					}
				}
			}
		})
	}
dispatch:
	for _, entry := range entries {
		select {
		case ids <- entry.ID:
		case <-ctx.Done():
			break dispatch
		}
	}
	close(ids)
	workers.Wait()
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	return nil
}

// settleField gives back the messages of the leases that ran out on one queue field. One ack
// of a lease id nobody holds answers "unknown" but first runs the return step, which returns
// due leases only while a 2.4 MiB budget lasts, so the loop acks until the count stops
// rising. The count is the field's own (StoreCount), read after each ack: a document body's
// marker or a list page would read another snapshot.
func (r *ringDumpRun) settleField(entity dumpEntityRecord, field ring.FieldInfo) error {
	place := fmt.Sprintf("%s.%s[%q].%s", entity.database, entity.bucket, entity.id, field.Name)
	before, err := r.source.StoreCount(entity.ctx, entity.database, entity.bucket, entity.id, field.Name)
	if documentIsGone(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("counting field %q of %s.%s id %q before settling it: %w", field.Name, entity.database, entity.bucket, terminalSafeText(entity.id), err)
	}
	for acks := 1; ; acks++ {
		var lease [16]byte
		if _, err := rand.Read(lease[:]); err != nil {
			return fmt.Errorf("making a lease id to settle %s: %w", place, err)
		}
		err := r.source.AckLease(entity.ctx, entity.database, entity.bucket, entity.id, field.Name, lease)
		if documentIsGone(err) {
			return nil
		}
		if code, isRefusal := ringRefusalCodeOf(err); isRefusal && code == ringwire.CodePermissionDenied {
			return &RingError{Exit: ExitRefused, Err: err, Message: fmt.Sprintf(settleRefusalFormat, terminalSafeText(entity.database), terminalSafeText(r.user))}
		}
		if err != nil {
			return fmt.Errorf("settling field %q of %s.%s id %q: %w", field.Name, entity.database, entity.bucket, terminalSafeText(entity.id), err)
		}
		after, err := r.source.StoreCount(entity.ctx, entity.database, entity.bucket, entity.id, field.Name)
		if documentIsGone(err) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("counting field %q of %s.%s id %q while settling it: %w", field.Name, entity.database, entity.bucket, terminalSafeText(entity.id), err)
		}
		switch {
		case after == before:
			return nil
		case after < before || acks >= settleAckCap:
			r.leftOut.add(leftOutQueueChanged, leftOutQueueChangedWhy, leftOutQueueChangedFix, place)
			return nil
		}
		before = after
	}
}
