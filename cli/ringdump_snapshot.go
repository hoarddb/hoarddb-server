package cli

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	ringwire "github.com/hoarddb/hoarddb-wire"
)

// A dump reads through a snapshot of every node: each node
// answers from the moment its snapshot was taken, so an entity is never half-updated. The snapshot is
// a session the dump opens after it settled the queues, keeps alive while it reads and closes at the
// end. A session that ends early ends the dump: it never goes on with reads of another moment.
// A cluster not yet finalized to the version that has snapshots is read without one, because the dump
// taken before the finalize is a way back from it.

// dumpSnapshot is an open session as the dump needs it.
type dumpSnapshot struct {
	ID [16]byte
	// Idle is how long a node holds the snapshot without a call.
	Idle time.Duration
}

// dumpSnapshotCloseTimeout bounds the close, which also runs after Ctrl-C.
const dumpSnapshotCloseTimeout = 5 * time.Second

// ringDumpWithoutSnapshotFormat says why a dump of a cluster below version 8
// (cluster.FeatureDumpSnapshot) is not one moment per node; dumpStartStatement follows it.
const ringDumpWithoutSnapshotFormat = "This cluster runs cluster version %d, and a dump snapshot needs version 8, so this dump reads without a snapshot. To dump through one, upgrade every member ('status upgrade' shows what each can run), then run 'finalize to 8', which cannot be undone.\n"

// ringDumpBucketNotInSnapshotFormat is the warning of a bucket whose documents the snapshot does not
// hold. The three causes read alike to the dump: the name no longer means the bucket of the snapshot.
const ringDumpBucketNotInSnapshotFormat = "Bucket %s is not in the dump's snapshot: it was created, dropped, or dropped and created again after the snapshot was taken. This file holds at most its declaration and the documents read before that, the last one possibly only in part.\n"

// errBucketNotInSnapshot ends one bucket's reading; dumpBucket turns it into the warning above.
var errBucketNotInSnapshot = errors.New("the bucket is not in the dump's snapshot")

// dumpSession is the open snapshot of one run and the goroutine that keeps it alive.
type dumpSession struct {
	source   ringDumpSource
	snapshot dumpSnapshot
	stopKeep context.CancelFunc
	kept     chan struct{}

	mu sync.Mutex
	// ended is the refusal that ended the session, nil while it stands.
	ended error
	// lastKeep is why the last keepalive got no answer, nil when it got one: it explains a session
	// that then ended idle.
	lastKeep error
}

// openSnapshot opens the session over the databases the dump names and makes every later document and
// store read go through it. A refusal ends the run: a cluster that has
// snapshots is never read without one.
func (r *ringDumpRun) openSnapshot() error {
	var databases []string
	for _, name := range r.flags.databases {
		if !slices.Contains(databases, name) {
			databases = append(databases, name)
		}
	}
	snapshot, err := r.source.OpenSnapshot(r.ctx, databases)
	if err != nil {
		return fmt.Errorf("opening the dump's snapshot: %w", err)
	}
	keepCtx, stop := context.WithCancel(r.ctx)
	r.session = &dumpSession{source: r.source, snapshot: snapshot, stopKeep: stop, kept: make(chan struct{})}
	r.source = r.source.Through(snapshot.ID)
	go r.session.keepAlive(keepCtx)
	return nil
}

// closeSnapshot stops the keepalive and ends the session. It uses a context of its own, because an
// interrupted run must close it too: a session left open holds one of the node's few places until its
// idle time.
func (r *ringDumpRun) closeSnapshot() {
	if r.session == nil {
		return
	}
	r.session.stopKeep()
	<-r.session.kept
	ctx, cancel := context.WithTimeout(context.WithoutCancel(r.ctx), dumpSnapshotCloseTimeout)
	defer cancel()
	err := r.session.source.CloseSnapshot(ctx, r.session.snapshot.ID)
	if code, isRefusal := ringRefusalCodeOf(err); err == nil || (isRefusal && code == ringwire.CodeSnapshotEnded) {
		return
	}
	_, _ = fmt.Fprintf(r.stderr, "The dump's snapshot could not be closed (%s). Nothing to do: each node drops it after %s without a call.\n",
		terminalSafeText(strings.TrimSuffix(ringFailure(err).Message, ".")), r.session.snapshot.Idle)
}

// keepAlive sends a keepalive every third of the idle time, so two can be lost, until ctx ends or a
// node says the session is over. Every member needs it: the dump reads one node at a time.
func (s *dumpSession) keepAlive(ctx context.Context) {
	defer close(s.kept)
	interval := s.snapshot.Idle / 3
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		callCtx, cancel := context.WithTimeout(ctx, interval)
		err := s.source.KeepSnapshot(callCtx, s.snapshot.ID)
		cancel()
		if ctx.Err() != nil {
			return
		}
		code, isRefusal := ringRefusalCodeOf(err)
		s.mu.Lock()
		s.lastKeep = err
		if isRefusal && code == ringwire.CodeSnapshotEnded {
			s.ended = err
		}
		over := s.ended != nil
		s.mu.Unlock()
		if over {
			return
		}
	}
}

// endedError is the refusal that ended the session, or nil. A run without a session has none.
func (s *dumpSession) endedError() error {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.ended
}

// wordSnapshotEnded turns a SNAPSHOT_ENDED refusal into the dump's own: the server's reason and fix,
// without its "Nothing was read", which is true of the one request and not of the run.
func (r *ringDumpRun) wordSnapshotEnded(err error) error {
	refusal, isRefusal := ringRefusalOf(err)
	if !isRefusal || refusal.Code != ringwire.CodeSnapshotEnded {
		return err
	}
	reason := strings.Replace(refusal.Message, "Nothing was read. ", "", 1)
	if r.session != nil {
		r.session.mu.Lock()
		lastKeep := r.session.lastKeep
		r.session.mu.Unlock()
		if code, refused := ringRefusalCodeOf(lastKeep); lastKeep != nil && (!refused || code != ringwire.CodeSnapshotEnded) {
			reason = strings.TrimSuffix(reason, ".") + ". The dump's last keepalive got no answer: " + ringFailure(lastKeep).Message
		}
	}
	return &RingError{Code: "SNAPSHOT_ENDED", Exit: ExitRefused, Err: err,
		Message: "The dump stopped because its snapshot ended, and it never goes on without one: " + reason}
}

// bucketOutsideSnapshot reports whether a pinned read was refused because the snapshot does not hold
// the bucket. A snapshot does not change, so a document it listed cannot be gone from it: NOT_FOUND on
// any pinned read means the bucket's name now leads to another bucket or to none. A database created
// after the open is refused as one the session was not opened for, a code other refusals share, so
// that one is known by its words (cluster/wire/dumppins.go).
func (r *ringDumpRun) bucketOutsideSnapshot(err error) bool {
	if r.session == nil {
		return false
	}
	refusal, isRefusal := ringRefusalOf(err)
	if !isRefusal {
		return false
	}
	return refusal.Code == ringwire.CodeNotFound ||
		(refusal.Code == ringwire.CodeInvalidArgument && strings.Contains(refusal.Message, "was opened for databases"))
}

// warnBucketNotInSnapshot says that the documents of a bucket are not, or not all, in the file.
func (r *ringDumpRun) warnBucketNotInSnapshot(database, name string) {
	_, _ = fmt.Fprintf(r.stderr, ringDumpBucketNotInSnapshotFormat, terminalSafeText(database+"."+name))
	r.leftOut.add(leftOutNotInSnapshot, leftOutNotInSnapshotWhy, leftOutNotInSnapshotFix, database+"."+name)
}

// consistency is the header's word for what this run promises, and its start and end statements.
func (r *ringDumpRun) consistency() (word, start, endFormat string) {
	if r.session == nil {
		return dumpConsistencyWord, dumpStartStatement, dumpEndStatementFormat
	}
	return dumpSnapshotConsistencyWord, dumpSnapshotStartStatement, dumpSnapshotEndStatementFormat
}
