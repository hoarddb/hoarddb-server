package wire

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
)

// vouchWait bounds how long the leader of a declaration fetch asks again while the owner has
// published a schema version below the one the asker needs. The owner applies a committed bump about
// one CommitTimeout after the leader does, so a cold lookup from a member ahead of its owner waits that
// long; past this the lookup is refused DECL_UNAVAILABLE, which the Go driver retries. It is
// a variable so a test can shorten it.
var vouchWait = 500 * time.Millisecond

// vouchPollStart and vouchPollCap are the gaps between those asks, doubling from the first to the cap.
// An ask below the owner's published version takes no lock and no snapshot at the owner, so a poll costs
// it one word read.
const (
	vouchPollStart = 2 * time.Millisecond
	vouchPollCap   = 16 * time.Millisecond
)

// declOwnerBehindError is a vouched declaration read whose owner had published a schema version below
// the asker's for as long as the asker could wait. It matches ErrDeclUnavailable, and, like
// declHolderError, writes its own refusal.
type declOwnerBehindError struct {
	owner, bucket, database string
	vouched, asked          int64
}

// Error is the refusal's own text, so a caller that prints the chain prints the fix.
func (e *declOwnerBehindError) Error() string { return e.refusal().Message }

// Unwrap keeps the sentinel matchable.
func (e *declOwnerBehindError) Unwrap() error { return ErrDeclUnavailable }

// refusal is the DECL_UNAVAILABLE a client reads: the code a driver retries, naming the owner.
func (e *declOwnerBehindError) refusal() *cluster.Error {
	return &cluster.Error{Code: cluster.CodeDeclUnavailable, Message: cluster.CodeDeclUnavailable.Text(cluster.CondDeclOwnerBehind, map[string]string{
		"owner": e.owner, "bucket": e.bucket, "db": e.database,
		"v": strconv.FormatInt(e.vouched, 10), "a": strconv.FormatInt(e.asked, 10),
	})}
}

// startVouching reports whether this fetch asks the vouched question. The level is read here, after the
// flight is registered: no hook tells a Fetcher that the cluster crossed it, so the first vouched read
// forgets every entry and every running flight but its own, which a read of the old form may have filled
// or still be filling.
func (f *Fetcher) startVouching(leading *flight) bool {
	if f.cfg.Vouching == nil || !f.cfg.Vouching() {
		return false
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if !f.vouching {
		f.vouching = true
		f.forgetAllLocked(leading)
	}
	return true
}

// forgetAllLocked drops every cached entry and keeps every running flight except keep from storing
// what it reads. It is one pass over the bounded cache, never over buckets.
func (f *Fetcher) forgetAllLocked(keep *flight) {
	databases := map[uint64]struct{}{}
	for _, entry := range f.cache.Entries {
		databases[entry.DBID] = struct{}{}
	}
	for dbID := range databases {
		f.cache.Apply(machine.Dropped{DBID: dbID}, f.cfg.Cache)
	}
	for _, running := range f.flights {
		if running != keep {
			running.forgotten = true
		}
	}
}

// fetchVouched is the keyed read of one declaration at the version asked, which the leader of a flight
// repeats until the owner has published asked, its context ends or vouchWait passes. The reply is tested
// for the vouch before it is tested for the document: below asked the owner answers a miss at once, and
// read as a miss it would be NOT_FOUND for a bucket that exists.
func (f *Fetcher) fetchVouched(ctx context.Context, dbID uint64, name string, asked int64) (machine.Entry, int64, error) {
	deadline := time.NewTimer(vouchWait)
	defer deadline.Stop()
	delay := vouchPollStart
	for {
		answer, owner, read, err := f.readVouched(ctx, dbID, name, asked)
		var unvouched error
		switch {
		case err != nil && !ownerNotCurrent(err):
			return machine.Entry{}, 0, err
		case err != nil:
			// The owner's pair is held (a replay, a restart or handoff catching up): it ends by itself,
			// usually within the wait, so it is asked again like an owner behind (BUG-1177).
			unvouched = err
		case answer.Vouched == machine.NoVouch || answer.Vouched >= asked:
			entry, err := f.decodeEntry(dbID, name, answer.Stored, answer.Found)
			return entry, answer.Vouched, err
		default:
			unvouched = behindError(owner, read, name, answer.Vouched, asked)
		}
		f.countUnvouched()
		poll := time.NewTimer(delay)
		select {
		case <-poll.C:
			delay = min(2*delay, vouchPollCap)
		case <-ctx.Done():
			poll.Stop()
			return machine.Entry{}, 0, unvouched
		case <-deadline.C:
			poll.Stop()
			return machine.Entry{}, 0, unvouched
		}
	}
}

// ownerNotCurrent reports the owner's refusal to vouch for a pair it has not proven current
// (Node.vouchRefusal), which reaches the asker as an UNAVAILABLE carrying ownerNotCurrentPhrase.
func ownerNotCurrent(err error) bool {
	var refusal *cluster.Error
	return errors.As(err, &refusal) && refusal.Code == cluster.CodeUnavailable && strings.Contains(refusal.Message, ownerNotCurrentPhrase)
}

func behindError(owner cluster.Member, read DeclarationRead, bucket string, vouched, asked int64) error {
	return &declOwnerBehindError{owner: owner.ID, bucket: bucket, database: read.DBName, vouched: vouched, asked: asked}
}

// readVouched routes one vouched read to the owner of the declaration's slot. A reader that cannot
// vouch (a test's) answers as sub-kind 1 with machine.NoVouch.
func (f *Fetcher) readVouched(ctx context.Context, dbID uint64, name string, asked int64) (VouchedRead, cluster.Member, DeclarationRead, error) {
	owner, read, err := f.routeDeclaration(dbID, name)
	if err != nil {
		return VouchedRead{}, cluster.Member{}, DeclarationRead{}, err
	}
	f.countFetch()
	what := fmt.Sprintf("the declaration of bucket %q", name)
	if reader, ok := f.cfg.Reader.(VouchedDeclarationReader); ok {
		answer, err := reader.ReadVouched(ctx, owner, read, asked)
		if err != nil {
			warnOwnerUnsure(err, owner, read)
			return VouchedRead{}, owner, read, f.unanswered(owner, read, what, err)
		}
		return answer, owner, read, nil
	}
	stored, found, err := f.cfg.Reader.ReadDeclaration(ctx, owner, read)
	if err != nil {
		warnOwnerUnsure(err, owner, read)
		return VouchedRead{}, owner, read, f.unanswered(owner, read, what, err)
	}
	return VouchedRead{Stored: stored, Found: found, Vouched: machine.NoVouch}, owner, read, nil
}

// countUnvouched counts one answer from an owner that did not vouch: behind the asker's version, or
// with a pair not proven current.
func (f *Fetcher) countUnvouched() {
	f.mu.Lock()
	f.stats.Unvouched++
	f.mu.Unlock()
}
