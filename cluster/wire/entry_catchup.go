package wire

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// An entry node judges a request's fields by its own published field table. After an acknowledged
// alter it can be behind in two ways: it has not applied the bump, or it has applied it and not yet
// published it (the pair-lock pass of schemaPublisher.Publish). catchUpSchema closes both before the
// node gives a "not declared" answer, so that answer is true (BUG-1186).
//
// Rule 11: no per-bucket cost. One counter and one timestamp per node (readIndexAsks, pacedAsk), nothing
// is kept per bucket, and the success path starts no round.

// entryStateWait bounds one catch-up: the read index, the wait for this node to apply it, and the
// wait for the schema version it commits to be published. It is the bound a declaration rewrite waits
// for the same state.
const entryStateWait = rewriteStateWait

// stampObserver, when set, is told which declaration version each by-name write stamps on its request
// and the version of the table it was built from. A test seam in the manner of raftApplyGate: nil in
// production, set only through SetStampObserverForTest (export_test.go).
var stampObserver func(db string, tableVersion, stamped int64)

// observeStamp reports one build to stampObserver.
func observeStamp(ref bucketRef, stamped int64) {
	if observer := stampObserver; observer != nil {
		observer(ref.db, ref.version, stamped)
	}
}

// undeclaredName tags a refusal of a field name the node's table does not have, so the by-name
// wrapper can tell it from any other refusal without reading the message. Unwrap keeps errors.As on
// the *cluster.Error underneath working; withCurrentTable always returns the bare refusal. It names the
// bucket whose table lacked the name, because a request can judge names against more than one bucket (an
// expansion reads a far bucket) and the catch-up waits for the database of the one that was behind.
type undeclaredName struct {
	refusal    error
	dbID       uint64
	db, bucket string
}

// undeclaredIn tags refusal as a name that b's table does not have.
func (b bucketRef) undeclaredIn(refusal error) *undeclaredName {
	return &undeclaredName{refusal: refusal, dbID: b.dbID, db: b.db, bucket: b.name}
}

// Error implements error with the refusal's own text.
func (e *undeclaredName) Error() string { return e.refusal.Error() }

// Unwrap returns the refusal.
func (e *undeclaredName) Unwrap() error { return e.refusal }

// bareRefusal strips the undeclaredName tag from err, for a caller that has no catch-up to run.
func bareRefusal(err error) error {
	var tag *undeclaredName
	if errors.As(err, &tag) {
		return tag.refusal
	}
	return err
}

// withCurrentTable resolves bucket name in db and runs build with it. When build refuses a name as
// undeclared, the node catches up with the cluster's committed schema, resolves the bucket again and
// runs build once more: everything derived from the old table (the op template, the slot, field ids)
// is built inside build, so nothing stale survives. A second refusal is true and is returned as it
// was written. One catch-up per request.
func (n *Node) withCurrentTable(ctx context.Context, db, name string, forWrite bool, build func(ref bucketRef) error) error {
	ref, err := n.bucket(ctx, db, name)
	if err != nil {
		return err
	}
	err = build(ref)
	var tag *undeclaredName
	if !errors.As(err, &tag) {
		return err
	}
	if err := n.catchUpSchema(ctx, ref.dbID, db, name, forWrite); err != nil {
		return err
	}
	if ref, err = n.bucket(ctx, db, name); err != nil {
		return err
	}
	return bareRefusal(build(ref))
}

// entryCatchUpSpacing is the least time between two read-index rounds that refusals start on one node.
// A client that loops on a field no declaration has, or on a header version no declaration has, gets a
// true answer each time and each answer needs a round that began after the request, so no answer can be
// kept for the next request; what is bounded is the rate. One node starts at most one such round per
// spacing, 100 a second, whatever the request rate, and refusals that wait together share it. The first
// refusal after a quiet spell waits for nothing.
//
// The wait is the refusals' own (D2 review F1). It is taken in pacedRounds, a flight only refusals
// enter, before the round asks the flight every caller shares; a describe, a login or a bucket-miss
// proof that shares that inner round joins it after the wait and never pays it.
const entryCatchUpSpacing = 10 * time.Millisecond

// pacedRound is the round of a refusal's catch-up: shared with the refusals that wait at the same time,
// begun no sooner than entryCatchUpSpacing after the last one, and answered by a read index asked after
// the wait, so it is newer than every caller the paced round serves. Paced rounds run one at a time
// (readIndexFlight), so the two reads of pacedAsk never interleave with another round's.
func (n *Node) pacedRound(ctx context.Context) (int64, error) {
	return n.cl.pacedRounds.share(ctx, func(round context.Context) (int64, error) {
		if wait := time.Until(time.Unix(0, n.cl.pacedAsk.Load()).Add(entryCatchUpSpacing)); wait > 0 {
			pause := time.NewTimer(wait)
			defer pause.Stop()
			select {
			case <-pause.C:
			case <-round.Done():
				return 0, round.Err()
			case <-n.cl.ctx.Done():
				return 0, errReadIndexClosed
			}
		}
		n.cl.pacedAsk.Store(time.Now().UnixNano())
		return n.sharedRound(round)
	})
}

// catchUpTarget is what one catch-up's refusal names: the database and bucket, and the kind of request.
type catchUpTarget struct {
	db, bucket string
	forWrite   bool
}

// entryLag is a catch-up that ran out of its bound with the node still behind: text is the step that did
// not finish. It names no bucket, so a frame can word one failed catch-up for each of its operations
// (wordCatchUp).
type entryLag struct{ text string }

func (l *entryLag) Error() string { return l.text }

// catchUpSchema is the catch-up of a request the node would otherwise refuse or cannot judge: a name its
// table lacks (withCurrentTable) or a header version above its own (ringServer.admitAhead). Its rounds
// are paced (entryCatchUpSpacing).
func (n *Node) catchUpSchema(parent context.Context, dbID uint64, db, bucket string, forWrite bool) error {
	return n.wordCatchUp(n.catchUp(parent, n.pacedRound, dbID, db), catchUpTarget{db: db, bucket: bucket, forWrite: forWrite})
}

// scanCatchUp is the catch-up of a slot owner that meets a filter name its declaration lacks
// (SlotScannerConfig.CatchUp): the same paced round a refused request on an entry node takes, worded as a
// read of the bucket that was asked about.
func (n *Node) scanCatchUp(ctx context.Context, dbID uint64, db, bucket string) error {
	return n.catchUpSchema(ctx, dbID, db, bucket, false)
}

// wordCatchUp words the failure of a catch-up for one request: a node still behind is UNAVAILABLE naming
// target's bucket, tagged not_applied for a write; every other failure is returned as it is.
func (n *Node) wordCatchUp(failure error, target catchUpTarget) error {
	var lag *entryLag
	if errors.As(failure, &lag) {
		return n.entryBehind(target, lag.text)
	}
	return failure
}

// catchUp returns once this node has applied a state at least as new as every change the cluster had
// committed when the call began, and has published the schema version of database dbID that state
// commits. The target is one read index, taken once and never asked again, so a cluster that keeps
// committing cannot move it; round is how this caller takes it. The caller holds no pair lock and no
// other lock: the wait is for the state machine's goroutine, which would wait for a caller that held
// one. A node with no cluster parts has nothing to catch up with.
//
// A read index refused because the node sees no voter majority is returned as it is (NO_QUORUM). A read
// index that did not answer inside the bound on a node that does see a majority, and a wait that ran
// out, are an *entryLag naming the step that did not finish.
func (n *Node) catchUp(parent context.Context, round func(context.Context) (int64, error), dbID uint64, db string) error {
	if n.cl == nil {
		return nil
	}
	deadline := time.Now().Add(entryStateWait)
	// Steps 2 and 3 are the declaration rewrite's own wait (fixed target: one read index, never asked again).
	err := awaitApplied(parent, entryStateWait, stateWait{
		readIndex: func(ctx context.Context) (int64, error) { return n.entryReadIndex(ctx, parent, round, db) },
		applied:   n.raft.StateSeq,
		stopped:   n.cl.ctx.Done(),
		stopping:  n.writer.stoppingRefusal,
		behind: func(applied, index int64) error {
			return &entryLag{text: fmt.Sprintf("it is at state_seq %d and the cluster is at %d", applied, index)}
		},
	})
	if err != nil {
		if parent.Err() != nil {
			return fmt.Errorf("waiting for %s to catch up with the cluster's schema: %w", n.cfg.NodeID, parent.Err())
		}
		return err
	}
	ctx, cancel := context.WithDeadline(parent, deadline)
	defer cancel()
	committed := n.committedSchema(dbID)
	if !n.pollUntil(ctx, func() bool { return n.topology.Published(dbID) >= committed }) {
		if err := n.catchUpEnded(parent); err != nil {
			return err
		}
		return &entryLag{text: fmt.Sprintf("it has applied schema version %d of database %s and is still publishing it", committed, db)}
	}
	return nil
}

// readIndexFailure says how the catch-up answers a read index that failed.
type readIndexFailure int

const (
	// readIndexAsIs: the caller gave up, or the read index refused before any round because the node
	// saw no voter majority (NO_QUORUM, which is true and which a driver sends again).
	readIndexAsIs readIndexFailure = iota
	// readIndexStopping: the node is stopping.
	readIndexStopping
	// readIndexSlow: rounds were asked and none answered inside the bound.
	readIndexSlow
)

// classifyReadIndexFailure judges failure by what the read index itself returned and never by a second
// look at the node's quorum (D2 review F4): a node that lost its majority, was refused before any round
// and saw the majority come back a moment later would otherwise be told "no answer in 2s" after no wait
// at all.
func classifyReadIndexFailure(failure error, callerEnded, stopping bool) readIndexFailure {
	switch {
	case callerEnded, errors.Is(failure, errNoVoterMajority):
		return readIndexAsIs
	case stopping:
		return readIndexStopping
	}
	return readIndexSlow
}

// entryReadIndex is the catch-up's one read index. The read index words every failure as NO_QUORUM,
// which a driver sends again by itself and whose text says this node cannot see a voter majority. That
// is true when the node had lost its majority and false when rounds were asked and none answered inside
// the bound: that case is the node being behind, an *entryLag, which the caller sees as UNAVAILABLE (D1
// review F7). A node that is stopping answers as a stopping node does.
func (n *Node) entryReadIndex(ctx, parent context.Context, round func(context.Context) (int64, error), db string) (int64, error) {
	index, err := n.readIndexBy(ctx, round)
	if err == nil {
		return index, nil
	}
	switch classifyReadIndexFailure(err, parent.Err() != nil, isClosed(n.cl.ctx.Done())) {
	case readIndexAsIs:
		return 0, err
	case readIndexStopping:
		return 0, n.writer.stoppingRefusal()
	}
	slog.Warn("this node asked for a read index and got no answer inside the catch-up bound, so a request that needs the cluster's committed schema is refused as unavailable",
		"node", n.cfg.NodeID, "database", db, "bound", entryStateWait, "error", err)
	return 0, &entryLag{text: fmt.Sprintf("it sees a voter majority, but its request for the cluster's position got no answer in %v", entryStateWait)}
}

// describeCatchUp is the catch-up before a describe of db's bucket, as a best effort: a describe never
// fails, and never waits on a node that cannot see a voter majority, because of it. Such a node, one
// that does not know the database, and one that cannot catch up inside the bound answer from their own
// table as they did before (a NO_QUORUM describe would be sent again by a driver for its whole request
// timeout, where it answers at once today). The round is not paced: one round per describe is the
// stated cost, and describes that wait together share it.
func (n *Node) describeCatchUp(ctx context.Context, db, bucket string) {
	if n.cl == nil || n.QuorumLost() {
		return
	}
	dbID, err := n.database(ctx, db)
	if err != nil {
		// The describe that follows resolves the database again and reports this in its own words.
		return
	}
	if err := n.wordCatchUp(n.catchUp(ctx, n.sharedRound, dbID, db), catchUpTarget{db: db, bucket: bucket}); err != nil {
		slog.Warn("describe bucket answers from this node's own table: the node could not catch up with the cluster's committed schema first",
			"node", n.cfg.NodeID, "database", db, "bucket", bucket, "error", err)
	}
}

// awaitCommittedPublished is the wait before the answer of a create or alter of db's bucket that has
// committed: until this node has published the schema version its own state commits for the database.
// It takes no read index, because the node that ran the statement has applied its own command
// (Node.awaitApplied, and the leader's apply); what can still be missing is the publish, when the
// statement's effect was found in the committed state before the publisher finished. A wait that runs
// out says the statement was committed and must not be run again: a rerun of a committed alter answers
// "already declared", so the read's "run the command again" would be false here.
func (n *Node) awaitCommittedPublished(parent context.Context, statement, db, bucket string) error {
	if n.cl == nil {
		return nil
	}
	dbID, err := n.database(parent, db)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(parent, entryStateWait)
	defer cancel()
	committed := n.committedSchema(dbID)
	if n.pollUntil(ctx, func() bool { return n.topology.Published(dbID) >= committed }) {
		return nil
	}
	if err := n.catchUpEnded(parent); err != nil {
		return err
	}
	return &cluster.Error{Code: cluster.CodeUnavailable, Message: cluster.CodeUnavailable.Text(cluster.CondCommittedNotShown, map[string]string{
		"statement": statement, "db": db, "bucket": bucket, "node": n.cfg.NodeID, "v": strconv.FormatInt(committed, 10),
	})}
}

// pollUntil reports whether done became true before ctx ended or the node stopped.
func (n *Node) pollUntil(ctx context.Context, done func() bool) bool {
	if done() {
		return true
	}
	poll := time.NewTicker(stateWaitPoll)
	defer poll.Stop()
	for {
		select {
		case <-ctx.Done():
			return done()
		case <-n.cl.ctx.Done():
			return done()
		case <-poll.C:
			if done() {
				return true
			}
		}
	}
}

// catchUpEnded is the error of a catch-up cut short by the caller giving up or the node stopping, nil
// when the bound itself ran out.
func (n *Node) catchUpEnded(parent context.Context) error {
	switch {
	case parent.Err() != nil:
		return fmt.Errorf("waiting for %s to catch up with the cluster's schema: %w", n.cfg.NodeID, parent.Err())
	case isClosed(n.cl.ctx.Done()):
		return n.writer.stoppingRefusal()
	}
	return nil
}

// entryBehind is the UNAVAILABLE refusal of a node still behind the committed schema when the bound ran
// out. A write's is tagged not_applied: nothing was written.
func (n *Node) entryBehind(target catchUpTarget, lag string) error {
	cond := cluster.CondEntryBehindRead
	if target.forWrite {
		cond = cluster.CondEntryBehindWrite
	}
	refusal := &cluster.Error{Code: cluster.CodeUnavailable, Message: cluster.CodeUnavailable.Text(cond, map[string]string{
		"node": n.cfg.NodeID, "lag": lag, "db": target.db, "bucket": target.bucket,
	})}
	if target.forWrite {
		return notApplied(refusal)
	}
	return refusal
}
