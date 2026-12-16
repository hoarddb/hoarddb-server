package wire

import (
	"context"
	entropy "crypto/rand"
	"errors"
	"fmt"
	jitter "math/rand/v2"
	"strconv"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
	"github.com/hoarddb/hoarddb-server/storage"
	"github.com/hoarddb/hoarddb-server/store"
)

// BucketSweeper deletes the keys of a dropped bucket from the pairs a node holds.
type BucketSweeper interface {
	// HeldSlots lists, ascending, the slots of database dbID the coordinator waits for.
	HeldSlots(dbID uint64) []uint16
	// SweepBucket deletes every key of bucketID in one pair, step by step, and returns when none is left.
	SweepBucket(ctx context.Context, slot uint16, dbID, bucketID uint64) error
	// RecordSweeps writes, synced and in batches, the sweep record of every slot in slots that has
	// none, without waking the background loop.
	RecordSweeps(dbID, bucketID uint64, slots []uint16) error
	// Enqueue leaves the sweep of every held pair to the node's background loop.
	Enqueue(dbID, bucketID uint64) error
}

// DropBucketConfig is the collaborators of a DropBucket.
type DropBucketConfig struct {
	// AwaitState returns once the node has applied the cluster's committed state; only the marker step,
	// which reads the schema version, calls it. change names the bucket and the statement a refusal asks to run again. Nil
	// means no wait.
	AwaitState func(ctx context.Context, change stateChange) error
	// Sender orders the declaration and reverse-index writes.
	Sender Sender
	// Declarations reads a declaration by name from its owner.
	Declarations DeclarationSource
	// Topology gives the replication factor the degraded refusal reports.
	Topology Topology
	// DatabaseName is the name a database id placed under.
	DatabaseName func(dbID uint64) (string, bool)
	// BucketName reads the name a bucket id belongs to from the reverse index.
	BucketName func(ctx context.Context, dbID, bucketID uint64) (string, bool, error)
	// Committed is the database's committed schema_version.
	Committed func(dbID uint64) int64
	// Published is the database's published schema_version on this node.
	Published func(dbID uint64) int64
	// Bumper commits the one bump.
	Bumper SchemaBumper
	// Sweeper deletes the bucket's keys from the held pairs.
	Sweeper BucketSweeper
	// ReverseState reads the state ("active" or "dropping") of the reverse-index document of
	// a bucket id from its owner.
	ReverseState func(ctx context.Context, dbID, bucketID uint64) (state string, found bool, err error)
}

// DropBucket runs conv 21's drop, in this order and no other:
//
//  1. read the declaration; none is NOT_FOUND;
//  2. write the dropping marker (declaration field 4, version s+1) and upsert the reverse-index
//     document as dropping, both at majority-or-better;
//  3. commit ONE BUMP_SCHEMA that carries the drop's note, once per run. The bump of another
//     bucket can publish the marker, but only this one tells the other nodes to sweep the
//     bucket (BUG-1051), so a run commits its own even when the marker is already published,
//     and a retry of a drop that is still dropping commits one more;
//  4. sweep every held slot (a 'b' record each), recording the slot in the swept bitmap;
//  5. delete the declaration, then the reverse-index document.
//
// Every step is a state check followed by a write, so a run that dies anywhere is finished by
// running it again, and the deletes are the last thing it does.
//
// Cost, per drop and never per other bucket: two small ring writes, one Raft commit (one per
// run, so one more for each retry of an interrupted drop), one pair-lock pass per node per
// commit, O(documents and store elements of the bucket) of background
// deletes on each node that holds them, one 'b' record per held pair while they run, one
// bitmap write per 64 swept slots. No goroutine, file descriptor or memory is added per
// bucket, and no other bucket is read, locked or slowed: a sweep step holds one pair's lock for
// one bounded batch.
type DropBucket struct {
	cfg DropBucketConfig
	// crashAfter, when set by a test, runs after each named step and may end the run there.
	crashAfter func(step string) error
	// beforeMark, when set by a test, runs after the run has read an active declaration and
	// before it writes the marker.
	beforeMark func()
	// beforeReverse, when set by a test, runs after the run has read a dropping declaration and
	// before it writes the reverse document.
	beforeReverse func()
}

// NewDropBucket returns a DropBucket over cfg.
func NewDropBucket(cfg DropBucketConfig) *DropBucket { return &DropBucket{cfg: cfg} }

// The steps a drop reports to its crash seam.
const (
	dropStepMarker      = "marker"
	dropStepReverse     = "reverse"
	dropStepBump        = "bump"
	dropStepSweep       = "sweep"
	dropStepSwept       = "swept"
	dropStepDeclaration = "declaration"
	dropStepDone        = "done"
)

const (
	// maxDropAttempts bounds the times one run starts over when another change moves under it.
	maxDropAttempts = 8
	// dropStepTries bounds the times one drop step is sent while its owner answers unknown.
	dropStepTries = 8
	// dropSweepMargin is the time a synchronous drop keeps in hand before its caller's deadline: with
	// less left it stops sweeping and leaves the rest to the background loop (BUG-1157).
	dropSweepMargin = 2 * time.Second
	// sweptBatchSlots is how many swept slots one bitmap write records.
	sweptBatchSlots = 64
)

// The _buckets field ids a drop writes (conv 19).
const declFieldSwept uint16 = 6

var (
	// errDropMoved is what a closure at the declaration owner returns when the world is not the
	// one the run read: the run reads again. It is never shown to a client.
	errDropMoved = errors.New("the declaration moved during the drop")
	// errDropGone is what a closure returns when the document it was to change or delete is
	// already gone: another run finished the drop.
	errDropGone = errors.New("the declaration is already gone")
)

// Run drops bucket name of database dbID. It is idempotent: a bucket already gone is NOT_FOUND,
// which is also what a drop that finished answers, and in both the wanted end state holds.
func (d *DropBucket) Run(ctx context.Context, dbID uint64, name string) error {
	dbName, ok := d.cfg.DatabaseName(dbID)
	if !ok {
		return refuse(cluster.CodeNotFound, "dropping bucket %q: database id %d is not in the committed state. Run 'show databases' to list what exists", name, dbID)
	}
	if err := checkBucketName(dbName, name); err != nil {
		return err
	}
	run := &dropRun{DropBucket: d, ctx: ctx, dbID: dbID, dbName: dbName, name: name}
	done, tries, err := run.drive()
	if err != nil {
		return err
	}
	if done {
		return nil
	}
	return &cluster.Error{Code: cluster.CodeSchemaNotCurrent, Message: fmt.Sprintf(
		"dropping bucket %q in database %q kept meeting another change to the database's schema and gave up after %d tries. Nothing is lost: the bucket is either still whole or already leaving. Run 'drop bucket %s in %s' again to finish it",
		name, dbName, tries, name, dbName)}
}

// Start begins the drop of bucket name of database dbID and returns once the bucket is dropping
// and the bump is committed: the marker, the reverse document and the one bump are done inline,
// the sweep of every held pair is left to the node's background loop, and that loop frees the
// name (declaration, then reverse document) when the last pair is swept. It returns the bucket's
// id. Running it again on a dropping bucket queues the sweep again and returns the same id;
// a bucket that is not there is NOT_FOUND.
func (d *DropBucket) Start(ctx context.Context, dbID uint64, name string) (uint64, error) {
	return d.StartExpecting(ctx, dbID, name, 0)
}

// StartExpecting is Start for a caller that knows the id of the bucket it means: a bucket that
// carries another id is refused and nothing is dropped. Zero means any.
func (d *DropBucket) StartExpecting(ctx context.Context, dbID uint64, name string, expect uint64) (uint64, error) {
	dbName, ok := d.cfg.DatabaseName(dbID)
	if !ok {
		return 0, refuse(cluster.CodeNotFound, "dropping bucket %q: database id %d is not in the committed state. Run 'show databases' to list what exists", name, dbID)
	}
	if err := checkBucketName(dbName, name); err != nil {
		return 0, err
	}
	run := &dropRun{DropBucket: d, ctx: ctx, dbID: dbID, dbName: dbName, name: name, async: true, expect: expect}
	done, tries, err := run.drive()
	if err != nil {
		return 0, err
	}
	if done {
		return run.pinned, nil
	}
	return 0, &cluster.Error{Code: cluster.CodeSchemaNotCurrent, Message: fmt.Sprintf(
		"dropping bucket %q in database %q kept meeting another change to the database's schema and gave up after %d tries. Nothing is lost: run 'drop bucket %s in %s' again to finish it",
		name, dbName, tries, name, dbName)}
}

// finishSwept frees the name and the id of a bucket whose pairs are all swept: the declaration
// first and the reverse-index document last, each deleted only if it is still this bucket's.
// The node's loop calls it, and keeps the last 'b' record until it returns, so a crash between
// the two deletes is repeated and reclaims the reverse document a bare retry could not.
func (d *DropBucket) finishSwept(ctx context.Context, dbID, bucketID uint64) error {
	dbName, ok := d.cfg.DatabaseName(dbID)
	if !ok {
		return nil
	}
	name, found, err := d.cfg.BucketName(ctx, dbID, bucketID)
	if err != nil {
		return fmt.Errorf("reading the name of bucket %016x: %w", bucketID, err)
	}
	if !found {
		return nil
	}
	// The loop's context ends only when the node stops, so a delete this member must send to
	// another is bounded: a silent owner costs the pass one timeout, not the pass.
	run := &dropRun{DropBucket: d, ctx: ctx, dbID: dbID, dbName: dbName, name: name, pinned: bucketID, reclaim: true, forwardBound: linkCallTimeout}
	_, err = run.finish(bucketID)
	return err
}

// SweepSlot deletes the bucket's keys from one held pair and returns when none is left.
func (d *DropBucket) SweepSlot(ctx context.Context, slot uint16, dbID, bucketID uint64) error {
	if err := d.cfg.Sweeper.SweepBucket(ctx, slot, dbID, bucketID); err != nil {
		return fmt.Errorf("sweeping slot %d of bucket %016x: %w", slot, bucketID, err)
	}
	return nil
}

// rewriteFor returns the read-modify-write a drop makes for spec, to run at the key's owner under
// the pair's lock. It is the only place a drop's closures are built: the run uses it for the write
// it sends, and the owner of a forwarded step uses it on the spec the frame carried, so the guard
// that runs is the same code wherever the statement was dialled. sent is the fields the step put
// in Op.Fields; only the swept bitmap (RewriteDropSwept) is taken from them.
func (d *DropBucket) rewriteFor(ctx context.Context, dbID uint64, spec RewriteSpec, sent []cluster.FieldOp) (func() ([]cluster.FieldOp, error), error) {
	dbName, ok := d.cfg.DatabaseName(dbID)
	if !ok {
		return nil, refuse(cluster.CodeNotFound, "dropping bucket %q: database id %d is not in the committed state. Run 'show databases' to list what exists", spec.Name, dbID)
	}
	run := &dropRun{DropBucket: d, ctx: ctx, dbID: dbID, dbName: dbName, name: spec.Name, pinned: spec.BucketID}
	switch spec.Kind {
	case RewriteDropMarker:
		// The other steps compare the stored id and state and read no schema version.
		if d.cfg.AwaitState != nil {
			if err := d.cfg.AwaitState(ctx, stateChange{Bucket: spec.Name, Database: dbName, Statement: fmt.Sprintf("drop bucket %s in %s", spec.Name, dbName)}); err != nil {
				return nil, err
			}
		}
		return run.rewriteMarker, nil
	case RewriteDropReverseUpsert:
		// Built from the name, never from the frame: the document says what its owner checked.
		fields := []cluster.FieldOp{
			{FieldID: createFieldState, Value: stringValue(machine.StateDropping)},
			{FieldID: createFieldName, Value: stringValue(spec.Name)},
		}
		// Checked at the owner under the reverse pair's lock: the loop deletes the declaration and then
		// this document under the same lock, so a write that sees the declaration still dropping lands
		// before that delete, and one that does not sees it gone and writes nothing.
		return func() ([]cluster.FieldOp, error) { return fields, run.checkDeclaration(spec.BucketID) }, nil
	case RewriteDropSwept:
		// Checked at the owner under the pair's lock: field 6 on a declaration that is not this
		// bucket's dropping one would corrupt it.
		return func() ([]cluster.FieldOp, error) { return sent, run.checkDeclaration(spec.BucketID) }, nil
	case RewriteDropDeclarationDelete:
		return func() ([]cluster.FieldOp, error) { return nil, run.checkDeclaration(spec.BucketID) }, nil
	case RewriteDropReverseDelete:
		return func() ([]cluster.FieldOp, error) { return nil, run.checkReverse(spec.BucketID) }, nil
	}
	return nil, fmt.Errorf("rewrite kind %d is not a step of drop bucket", spec.Kind)
}

// step reports a finished step to the crash seam.
func (d *DropBucket) step(name string) error {
	if d.crashAfter == nil {
		return nil
	}
	return d.crashAfter(name)
}

// dropRun is one run of a drop.
type dropRun struct {
	*DropBucket
	ctx    context.Context
	dbID   uint64
	dbName string
	name   string
	// pinned is the id of the bucket this run set out to drop, learned from the first
	// declaration it reads. Every later read and every owner-side rewrite is checked against it:
	// a name that now carries another id is a bucket this run never meant, and the run ends.
	pinned uint64
	// expect, when not zero, is the id the caller means; a first read that finds another is refused.
	expect uint64
	// finished is set when the run reached its end rather than stopping because its bucket was gone.
	finished bool
	// movedAway is set when the final deletes found the declaration was no longer this bucket's.
	movedAway bool
	// bumped is set once a bump of this run, carrying the drop's note, has committed.
	bumped bool
	// lostBump is set when the attempt under way ended because its bump lost to another change.
	lostBump bool
	// async ends the run at the bump and leaves the sweep to the node's loop.
	async bool
	// reclaim lets the deletes go on past a declaration that is already gone, to free the
	// reverse document of a bucket the caller knows was being dropped.
	reclaim bool
	// steps counts the writes and the bump of this run that committed, across every attempt, so a failure
	// after the first never says not_applied.
	steps stepGuard
	// forwardBound, when not zero, bounds the peer call of a write this run has to send to another
	// member (WriteRequest.ForwardBound). The sweep loop's run sets it; a client's keeps its deadline.
	forwardBound time.Duration
}

// drive runs attempts until the drop is done, fails, or gives up, and reports how many it made.
// An attempt that found the world moved uses up one of maxDropAttempts and waits the alter's
// growing jittered delay. An attempt that only lost its bump to another change uses up none of
// them: the database made progress, and with every drop committing a bump of its own a dozen
// drops of one database would otherwise run out of attempts in step with each other
// (BUG-1051). It waits the shortest jittered delay and is bounded by maxSchemaBumpsLost.
func (r *dropRun) drive() (done bool, tries int, err error) {
	seed := jitter.Uint64()
	rng := jitter.New(jitter.NewPCG(seed, seed))
	restarts, lost := 0, 0
	for restarts < maxDropAttempts && lost < maxSchemaBumpsLost {
		r.lostBump = false
		done, err := r.attempt()
		if err != nil || done {
			return done, restarts + lost + 1, r.steps.boundSaying(err, r.earlierStepSentence())
		}
		wait := alterBackoff(0, rng)
		if r.lostBump {
			lost++
		} else {
			restarts++
			wait = alterBackoff(restarts-1, rng)
		}
		if err := sleepTimer(r.ctx, wait); err != nil {
			return false, restarts + lost, r.steps.boundSaying(err, r.earlierStepSentence())
		}
	}
	return false, restarts + lost, nil
}

// earlierStepSentence is what a refusal of this drop adds once one of its steps committed: the step
// that failed says what it did not do, and the drop may be under way all the same.
func (r *dropRun) earlierStepSentence() string {
	return fmt.Sprintf("An earlier step of this statement already took effect, so the bucket may already be dropping: it then refuses reads and writes while its documents are deleted. It is safe to repeat; run 'show buckets in %s' to see whether it is still listed.", r.dbName)
}

// attempt is the drop once. done false means something moved and the caller reads again.
func (r *dropRun) attempt() (done bool, err error) {
	done, err = r.attempt1()
	if err != nil || !done || r.finished {
		return done, err
	}
	// The run stopped because the bucket it set out to drop is gone. If the name is live as
	// another bucket, saying "dropping" would be a lie: the caller is told.
	return true, r.lostName()
}

// lostName is the refusal for a run whose bucket was dropped by someone else while the name was
// created again: nothing of the new bucket was touched, and the command that would drop it is named.
func (r *dropRun) lostName() error {
	decl, _, found, err := r.cfg.Declarations.Read(r.ctx, r.dbID, r.name)
	if err != nil {
		return codedLookup(fmt.Errorf("reading the declaration of bucket %q in database %q: %w", r.name, r.dbName, err))
	}
	if !found || decl.BucketID == r.pinned {
		return nil
	}
	return refuse(cluster.CodeBucketExists, "bucket %q in database %q was dropped by another request and created again as %s while this drop ran, so the new bucket was not touched. If you mean to drop the new one, run 'drop bucket %s in %s' again",
		r.name, r.dbName, id16(decl.BucketID), r.name, r.dbName)
}

func (r *dropRun) attempt1() (done bool, err error) {
	decl, _, found, err := r.cfg.Declarations.Read(r.ctx, r.dbID, r.name)
	if err != nil {
		return false, codedLookup(fmt.Errorf("reading the declaration of bucket %q in database %q: %w", r.name, r.dbName, err))
	}
	if !found {
		if r.pinned != 0 {
			return true, nil
		}
		return false, r.notFound()
	}
	if r.pinned == 0 {
		if r.expect != 0 && decl.BucketID != r.expect {
			return true, refuse(cluster.CodeNotFound, "bucket %q in database %q has id %s, not the %s this request named, so it was dropped and created again since. Nothing was dropped. Run 'describe bucket %s in %s' to see the bucket there now",
				r.name, r.dbName, id16(decl.BucketID), id16(r.expect), r.name, r.dbName)
		}
		r.pinned = decl.BucketID
	} else if decl.BucketID != r.pinned {
		// The bucket this run was dropping is gone and the name belongs to another.
		return true, nil
	}
	if decl.State == machine.StateActive {
		if r.beforeMark != nil {
			r.beforeMark()
		}
		if err := r.mark(); errors.Is(err, errDropMoved) {
			return false, nil
		} else if errors.Is(err, errDropGone) {
			return true, nil
		} else if err != nil {
			return false, err
		}
		if err := r.step(dropStepMarker); err != nil {
			return false, err
		}
	}
	// A dropping declaration reaches here on a retry, or right after the marker: either way the
	// reverse document is upserted again, because a crash between the two writes is repaired by
	// running the drop (conv 21 step 2).
	if r.beforeReverse != nil {
		r.beforeReverse()
	}
	if err := r.reverseDropping(decl.BucketID); errors.Is(err, errDropGone) {
		return true, nil
	} else if errors.Is(err, errDropMoved) {
		return false, nil
	} else if err != nil {
		return false, err
	}
	if err := r.step(dropStepReverse); err != nil {
		return false, err
	}
	var swept []byte
	decl, swept, found, err = r.cfg.Declarations.Read(r.ctx, r.dbID, r.name)
	if err != nil {
		return false, codedLookup(fmt.Errorf("reading the declaration of bucket %q in database %q: %w", r.name, r.dbName, err))
	}
	if !found || decl.BucketID != r.pinned {
		return true, nil
	}
	if decl.State != machine.StateDropping {
		return false, nil
	}
	moved, err := r.bump(decl)
	if err != nil || moved {
		return false, err
	}
	if err := r.step(dropStepBump); err != nil {
		return false, err
	}
	if r.async {
		r.finished = true
		return true, r.cfg.Sweeper.Enqueue(r.dbID, decl.BucketID)
	}
	if err := r.sweep(decl, swept); err != nil {
		return false, r.pastDeadline(decl.BucketID, err)
	}
	done, err = r.finish(decl.BucketID)
	if err != nil {
		return false, r.pastDeadline(decl.BucketID, err)
	}
	r.finished = done && !r.movedAway
	return done, nil
}

// pastDeadline is err as a run past its bump answers it: a failure because the caller's context
// ended (the swept-bitmap write or a final delete that ran out of time after the last per-slot
// check) is the hand-off, whose message names the commands, not the bare context error
// (BUG-1164). An error already answered by handOff is left as it is.
func (r *dropRun) pastDeadline(bucketID uint64, err error) error {
	var handed *finalApplied
	if r.ctx.Err() == nil || errors.As(err, &handed) {
		return err
	}
	return r.handOff(bucketID)
}

func (r *dropRun) notFound() error {
	return &cluster.Error{Code: cluster.CodeNotFound, Message: cluster.CodeNotFound.Text(cluster.CondBucketNotFound,
		map[string]string{"bucket": r.name, "db": r.dbName})}
}

// mark writes the dropping marker at the declaration's owner as one read-modify-write: field 4
// becomes dropping, field 3 the version the bump will publish, field 5 the table in force (a
// published pending table is folded and an unpublished one, inert, is dropped with field 8).
func (r *dropRun) mark() error {
	return r.write("the dropping marker", RewriteDropMarker, r.pinned, nil)
}

// rewriteMarker is the owner's read-modify-write of the marker, run under the declaration
// pair's lock. It refuses to build while a bump is mid-publication, as an alter does, because
// the version it writes must be one above the version every node is publishing.
//
// It drops an unpublished pending table with field 8, where an alter never replaces one
// (BUG-1181), and that is on purpose: a dropping bucket never serves again and its sweep deletes
// by bucket id, not by field table, so nothing an alter acknowledged outlives the marker, and an
// alter that died before its bump must not block the drop.
// TestADropIsNotBlockedByAnOrphanedPendingTable pins it.
func (r *dropRun) rewriteMarker() ([]cluster.FieldOp, error) {
	decl, _, found, err := r.cfg.Declarations.Read(r.ctx, r.dbID, r.name)
	if err != nil {
		return nil, fmt.Errorf("reading the declaration of bucket %q at its owner: %w", r.name, err)
	}
	if !found {
		return nil, errDropGone
	}
	if decl.BucketID != r.pinned {
		return nil, errDropGone
	}
	if decl.State != machine.StateActive {
		return nil, errDropMoved
	}
	published := r.cfg.Published(r.dbID)
	if r.cfg.Committed(r.dbID) != published {
		return nil, errDropMoved
	}
	marked := machine.Effective(decl, published)
	marked.State, marked.Version = machine.StateDropping, published+1
	stored, err := store.EncodeDeclaration(marked)
	if err != nil {
		return nil, fmt.Errorf("encoding the dropping declaration of bucket %q: %w", r.name, err)
	}
	fields := []cluster.FieldOp{
		{FieldID: declFieldVersion, OpCode: cluster.UpdateSet, Value: stored[declFieldVersion]},
		{FieldID: createFieldState, OpCode: cluster.UpdateSet, Value: stored[createFieldState]},
		{FieldID: declFieldFields, OpCode: cluster.UpdateSet, Value: stored[declFieldFields]},
	}
	if decl.Pending != nil {
		fields = append(fields, cluster.FieldOp{FieldID: declFieldPending, OpCode: cluster.UpdateUnset})
	}
	if len(marked.Aggregates.Sets) != len(decl.Aggregates.Sets) {
		// The table in force no longer declares a store whose set field 12 still holds.
		if value, ok := stored[declFieldAggregates]; ok {
			fields = append(fields, cluster.FieldOp{FieldID: declFieldAggregates, OpCode: cluster.UpdateSet, Value: value})
		} else {
			fields = append(fields, cluster.FieldOp{FieldID: declFieldAggregates, OpCode: cluster.UpdateUnset})
		}
	}
	return fields, nil
}

// reverseDropping upserts the reverse-index document with state dropping and the bucket's name:
// an upsert, not a rewrite: create writes the reverse document FIRST, so a declaration normally has one, but a reverse document that is missing (damage, or a drop that raced a loser's reclaim) must not make the drop fail on a missing key.
func (r *dropRun) reverseDropping(bucketID uint64) error {
	// The two fields (state dropping, the name) are built by the owner's rewrite, with its guard.
	return r.write("the reverse-index marker", RewriteDropReverseUpsert, bucketID, nil)
}

// bump commits the run's one BUMP_SCHEMA, and reports moved when another change took the
// version first (the caller reads again and bumps again).
//
// It does not ask whether the marker is already published. A published marker says some bump
// passed its version: this drop's in an earlier run, or another bucket's, and the declaration
// cannot tell which. Only this drop's bump carries the note that makes every other node write
// its 'b' records, so a run that has not committed one commits it (BUG-1051). A note that
// repeats one already applied rewrites records that exist, or writes records over a range
// already empty, which the sweep works off and deletes; it never names a live bucket, because
// this run read the declaration dropping and a dropping bucket does not become active again.
// Cost: one Raft commit per run of a drop, nothing per bucket.
func (r *dropRun) bump(decl machine.Declaration) (moved bool, err error) {
	if r.bumped {
		return false, nil
	}
	published := r.cfg.Published(r.dbID)
	note := cluster.BumpNote{BucketID: decl.BucketID, Drop: true}
	err = r.cfg.Bumper.BumpSchema(r.ctx, r.dbID, published, published+1, note)
	if bumpTaken(err) {
		r.lostBump = true
		return true, nil
	}
	if err != nil {
		return false, fmt.Errorf("committing the schema bump of the drop of bucket %q: %w", r.name, err)
	}
	// No committedStep here: reverseDropping counted its write before every bump, so a count of the
	// bump could not change what the guard says.
	r.bumped = true
	return false, nil
}

// sweep deletes the bucket's keys from every held slot not yet in the bitmap, and writes the
// bitmap after every sweptBatchSlots slots and at the end.
func (r *dropRun) sweep(decl machine.Declaration, swept []byte) error {
	if swept == nil {
		swept = make([]byte, store.SweptBytes)
	}
	var unswept []uint16
	for _, slot := range r.cfg.Sweeper.HeldSlots(r.dbID) {
		if swept[slot/8]&(1<<(slot%8)) == 0 {
			unswept = append(unswept, slot)
		}
	}
	// One synced pre-pass writes every missing 'b' record before the first sweep, and so before any
	// bitmap write that names a slot (§3.7): the records are at or below the cut by then, and the
	// per-slot sweeps below find them and sync nothing. A kill in the middle of the pre-pass leaves
	// some records and no bitmap bit; the drop is run again and writes the rest.
	if err := r.cfg.Sweeper.RecordSweeps(r.dbID, decl.BucketID, unswept); err != nil {
		if r.ctx.Err() != nil {
			return r.handOff(decl.BucketID)
		}
		return fmt.Errorf("writing the sweep records of bucket %q: %w", r.name, err)
	}
	pending := 0
	for _, slot := range unswept {
		if r.deadlineNear() {
			return r.handOff(decl.BucketID)
		}
		if err := r.SweepSlot(r.ctx, slot, r.dbID, decl.BucketID); err != nil {
			if r.ctx.Err() != nil {
				return r.handOff(decl.BucketID)
			}
			return err
		}
		swept[slot/8] |= 1 << (slot % 8)
		pending++
		if err := r.step(dropStepSweep); err != nil {
			return err
		}
		if pending == sweptBatchSlots {
			if err := r.recordSwept(decl, swept); err != nil {
				return err
			}
			pending = 0
		}
	}
	if pending > 0 {
		return r.recordSwept(decl, swept)
	}
	return nil
}

// deadlineNear reports that the caller's deadline leaves less than dropSweepMargin, so the run
// stops sweeping while it still has time to answer.
func (r *dropRun) deadlineNear() bool {
	deadline, ok := r.ctx.Deadline()
	return ok && time.Until(deadline) < dropSweepMargin
}

// handOff leaves the rest of the sweep to the node's background loop, which finishes the drop and
// frees the name, and answers the caller that the bucket is dropping (BUG-1157). It runs only after
// the bump has committed, so the drop is in force and is reported applied: the caller's deadline
// cut short this node's share of the work, not the drop. The slots swept but not yet in the bitmap
// are swept again by the loop, which finds them empty.
func (r *dropRun) handOff(bucketID uint64) error {
	if err := r.cfg.Sweeper.Enqueue(r.dbID, bucketID); err != nil {
		return fmt.Errorf("leaving the sweep of bucket %q in database %q to the background loop: %w", r.name, r.dbName, err)
	}
	return r.steps.lastStep(appliedWrite(refuse(cluster.CodeBucketDropping, "bucket %q in database %q is being dropped: the drop has committed, and because this request's deadline was close, this node's background loop is deleting the rest of its documents. Nothing is lost. Run 'drop bucket %s in %s' again to wait for it to finish (it is safe to repeat), or 'show buckets in %s' to watch it leave the list; the name is free once it has",
		r.name, r.dbName, r.name, r.dbName, r.dbName)))
}

// recordSwept writes field 6 of the dropping declaration. A declaration already gone means
// another run finished, which is not this run's failure.
func (r *dropRun) recordSwept(decl machine.Declaration, swept []byte) error {
	stored, err := store.EncodeDeclarationWithSwept(decl, swept)
	if err != nil {
		return fmt.Errorf("encoding the swept bitmap of bucket %q: %w", r.name, err)
	}
	// The bitmap is the one value that travels with a step: only this run knows which slots it swept.
	err = r.write("the swept bitmap", RewriteDropSwept, decl.BucketID, stored[declFieldSwept])
	var refusal *cluster.Error
	if errors.Is(err, errDropGone) || errors.Is(err, errDropMoved) || (errors.As(err, &refusal) && refusal.Code == cluster.CodeNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	return r.step(dropStepSwept)
}

// finish deletes the declaration, which frees the name, and then the reverse-index document,
// which frees the id. The order protects the id: freeing it first would let a create mint it
// while a declaration still carries it. Each delete is checked at its owner under the pair's
// lock, so a slow run cannot delete a bucket a faster run's name was re-created as.
func (r *dropRun) finish(bucketID uint64) (bool, error) {
	err := r.write("the declaration delete", RewriteDropDeclarationDelete, bucketID, nil)
	switch {
	case (errors.Is(err, errDropGone) || errors.Is(err, errDropMoved)) && !r.reclaim:
		// Gone: another run finished. Moved: the declaration is not this bucket's dropping one any
		// more, and the drop is not ours to finish.
		r.movedAway = errors.Is(err, errDropMoved)
		return true, nil
	case err != nil && !errors.Is(err, errDropGone) && !errors.Is(err, errDropMoved):
		return false, err
	}
	if err := r.step(dropStepDeclaration); err != nil {
		return false, err
	}
	err = r.write("the reverse-index delete", RewriteDropReverseDelete, bucketID, nil)
	if err != nil && !errors.Is(err, errDropGone) && !errors.Is(err, errDropMoved) {
		return false, err
	}
	return true, r.step(dropStepDone)
}

// checkDeclaration is the guard of the declaration delete: it is still this drop's, dropping.
func (r *dropRun) checkDeclaration(bucketID uint64) error {
	decl, _, found, err := r.cfg.Declarations.Read(r.ctx, r.dbID, r.name)
	if err != nil {
		return fmt.Errorf("reading the declaration of bucket %q at its owner: %w", r.name, err)
	}
	switch {
	case !found:
		return errDropGone
	case decl.BucketID != bucketID || decl.State != machine.StateDropping:
		return errDropMoved
	}
	return nil
}

// checkReverse is the guard of the reverse-index delete: the document still names this bucket.
func (r *dropRun) checkReverse(bucketID uint64) error {
	name, found, err := r.cfg.BucketName(r.ctx, r.dbID, bucketID)
	if err != nil {
		return fmt.Errorf("reading the reverse-index document of bucket %016x at its owner: %w", bucketID, err)
	}
	// The id is freed only when the document is a dropping one: a create writes it active.
	state, present, err := r.cfg.ReverseState(r.ctx, r.dbID, bucketID)
	if err != nil {
		return fmt.Errorf("reading the state of the reverse-index document of bucket %016x at its owner: %w", bucketID, err)
	}
	if !present {
		return errDropGone
	}
	if state != machine.StateDropping {
		return errDropMoved
	}
	// The id is freed only when no declaration still carries it.
	if decl, _, present, err := r.cfg.Declarations.Read(r.ctx, r.dbID, r.name); err != nil {
		return fmt.Errorf("reading the declaration of bucket %q at its owner: %w", r.name, err)
	} else if present && decl.BucketID == bucketID {
		return errDropMoved
	}
	switch {
	case !found:
		return errDropGone
	case name != r.name:
		return errDropMoved
	}
	return nil
}

// write orders one ring document at majority and refuses anything less (an applied_degraded
// declaration write is not a success: a schema change must be durable on every copy that will
// serve it, conv 20). The step's read-modify-write is built from its kind by rewriteFor and travels
// as a RewriteSpec beside the closure, so a member that does not own the slot sends the step to
// the owner, which builds the same closure. swept is the bitmap of the one step that carries a
// value (RewriteDropSwept); every other step sends its kind's placeholder alone.
func (r *dropRun) write(what string, kind RewriteKind, bucketID uint64, swept []byte) error {
	spec := RewriteSpec{Kind: kind, BucketID: bucketID, Name: r.name}
	op, err := rewriteOp(spec, r.cfg.Published(r.dbID))
	if err != nil {
		return fmt.Errorf("%s of the drop of bucket %q in database %q: %w", what, r.name, r.dbName, err)
	}
	if kind == RewriteDropSwept {
		op.Fields[0].Value = swept
	}
	slot := storage.SlotOf(storage.PlacementKey(r.dbName, systemBucketName, op.EncID))
	rewrite, err := r.rewriteFor(r.ctx, r.dbID, spec, op.Fields)
	if err != nil {
		return fmt.Errorf("%s of the drop of bucket %q in database %q: %w", what, r.name, r.dbName, err)
	}
	answer, repeated, err := r.send(what, WriteRequest{
		Slot: slot, DBID: r.dbID, Op: op, Concern: machine.ConcernMajority,
		Rewrite: rewrite, RewriteSpec: &spec, ForwardBound: r.forwardBound,
	})
	if repeated && errors.Is(err, errDropGone) && (kind == RewriteDropDeclarationDelete || kind == RewriteDropReverseDelete) {
		// A delete answered unknown and then gone is most likely this run's own delete: it applied
		// before the unknown answer. Counting it as done is safe either way, because the next delete
		// is checked at its owner (checkReverse) exactly as a reclaim run's is, and without this
		// the run would take its own delete for another run's and leave the reverse document.
		r.steps.committedStep()
		return nil
	}
	if repeated && errors.Is(err, errDropMoved) && kind == RewriteDropMarker {
		// The marker answered unknown and then moved is most likely this run's own marker: the
		// repeat finds the declaration dropping. Counting it makes a later refusal say unknown,
		// the cautious word, where not_applied would claim nothing changed (BUG-1164).
		r.steps.committedStep()
	}
	if err != nil {
		if errors.Is(err, errDropMoved) || errors.Is(err, errDropGone) {
			return err
		}
		return fmt.Errorf("%s of the drop of bucket %q in database %q: %w", what, r.name, r.dbName, err)
	}
	switch {
	case answer.Held || answer.Forward:
		return notApplied(refuse(cluster.CodeUnavailable, "%s of the drop of bucket %q in database %q was not ordered here because %s. Nothing was deleted. Run 'drop bucket %s in %s' again once that has ended: it is safe to repeat, and 'nodes' shows whether a copy the pair waits for is down",
			what, r.name, r.dbName, answer.notOrderedBecause(), r.name, r.dbName))
	case answer.ApplyFailure != nil:
		return unknownOutcome(errors.Join(refuse(cluster.CodeUnavailable, "%s of the drop of bucket %q in database %q is durable at %s but applying it failed on this node, so it was not confirmed. Run 'drop bucket %s in %s' again once the pair has recovered: it is safe to repeat",
			what, r.name, r.dbName, answer.Pos, r.name, r.dbName), answer.ApplyFailure))
	case answer.Outcome == machine.OutcomeApplied:
		r.steps.committedStep()
		return nil
	case answer.Outcome == machine.OutcomeAppliedDegraded:
		rf := 0
		if row, ok := r.cfg.Topology.Database(r.dbID); ok {
			rf = row.RF
		}
		return unknownOutcome(&cluster.Error{Code: cluster.CodeUnavailable, Message: cluster.CodeUnavailable.Text(cluster.CondDeclarationWriteFailed, map[string]string{
			"op": "drop bucket", "db": r.dbName, "bucket": r.name, "c": strconv.Itoa(int(answer.CopiesConfirmed)),
			"rf": strconv.Itoa(rf), "slot": strconv.Itoa(int(slot)),
		})})
	}
	return unknownOutcome(refuse(cluster.CodeUnavailable, "%s of the drop of bucket %q in database %q has an unknown outcome. Run 'drop bucket %s in %s' again: it is safe to repeat",
		what, r.name, r.dbName, r.name, r.dbName))
}

// send orders req and asks again, up to dropStepTries times, while the owner answers unknown (it is
// stopping, it no longer owns the slot, or its lease lapsed as it answered: machine.Answer rows B',
// E and E'). Every drop step is a read-modify-write rebuilt and checked at the owner under the
// pair's lock, so a step that did apply before the unknown answer comes back as applied, gone or
// moved, and one that did not is simply made; the caller's switch handles each. Each try draws a
// new request id and goes through the Sender again, which resolves the slot's owner anew. repeated
// reports that the answer returned is not the first try's.
func (r *dropRun) send(what string, req WriteRequest) (answer WriteAnswer, repeated bool, err error) {
	var rng *jitter.Rand
	for try := 0; ; try++ {
		if _, err := entropy.Read(req.RequestID[:]); err != nil {
			return WriteAnswer{}, try > 0, fmt.Errorf("drawing the request id of %s: %w", what, err)
		}
		answer, err = r.cfg.Sender.Write(r.ctx, req)
		if err != nil || !answerUnknown(answer) || try+1 == dropStepTries {
			return answer, try > 0, err
		}
		if rng == nil {
			seed := jitter.Uint64()
			rng = jitter.New(jitter.NewPCG(seed, seed))
		}
		if sleepTimer(r.ctx, alterBackoff(try, rng)) != nil {
			// The caller's time ran out between tries: the last answer, unknown, stands.
			return answer, try > 0, nil
		}
	}
}

// answerUnknown reports an answer the owner could not vouch for and that carries nothing else.
func answerUnknown(answer WriteAnswer) bool {
	return answer.Outcome == machine.OutcomeUnknown && !answer.Held && !answer.Forward && answer.ApplyFailure == nil
}
