package cli

import (
	"crypto/rand"
	"errors"
	"fmt"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/ringclient"
)

// settleAckCap is the most acks one field gets. With consumers stopped and the longest lease
// waited out no field holds that many abandoned leases, so a field that reaches it has a
// writer or a consumer running (spec 4.1 step 6).
const settleAckCap = 1000

// settleRefusalFormat is the refusal of a settle the session may not make: an ack is a
// write. The run's closing sentence says no file was written.
const settleRefusalFormat = "--settle-queues needs the writer role on database %q (user %q may not write there). Run the dump as a user who may write to every database, or leave out --settle-queues"

// settleField gives back the messages of the leases that ran out on one queue field, before
// the field is listed (spec 4.1). One ack of a lease id nobody holds answers "unknown" but
// first runs the return step, which returns due leases only while a 2.4 MiB budget lasts, so
// the loop acks until the count stops rising. The count is the field's own (StoreCount), read
// after each ack: a document body's marker or a list page would read another snapshot.
func (r *ringDumpRun) settleField(entity dumpEntityRecord, field ringclient.FieldInfo) error {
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
		var refusal *ringclient.Error
		if errors.As(err, &refusal) && refusal.Code == cluster.CodePermissionDenied {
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
