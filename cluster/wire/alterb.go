package wire

import (
	"context"
	entropy "crypto/rand"
	"errors"
	"fmt"
	jitter "math/rand/v2"
	"reflect"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
	"github.com/hoarddb/hoarddb-server/storage"
	"github.com/hoarddb/hoarddb-server/store"
)

// AlterChange is what an alter bucket statement asks for: fields to add, each with its
// canonical type word, and names of fields to drop. A name appears once in the whole change.
type AlterChange struct {
	Add  []FieldEntry
	Drop []string
	// SetExpire names the datetime field the bucket expires its documents at (`set expire at`);
	// DropExpire removes the bucket's expiry (`drop expire at`). At most one of them. Either rides the
	// pending table, so it is in force on every node at the bump and on none before it.
	SetExpire  string
	DropExpire bool
}

// SchemaBumper commits BUMP_SCHEMA. *Node implements it with its Raft group.
type SchemaBumper interface {
	// BumpSchema commits database dbID's move from schema_version from to to, carrying the
	// note that tells every node which bucket and which retired fields to sweep, and returns
	// once this node has published it (conv 20 step 6).
	BumpSchema(ctx context.Context, dbID uint64, from, to int64, note cluster.BumpNote) error
}

// AlterBucketConfig is the collaborators of an AlterBucket.
type AlterBucketConfig struct {
	// AwaitState returns once the node has applied the cluster's committed state, so the rewrite is built
	// on every schema change already acknowledged. change names the bucket and the statement a refusal asks to run again. Nil
	// means no wait.
	AwaitState func(ctx context.Context, change stateChange) error
	// Sender orders the declaration write at the owner of the declaration's slot.
	Sender Sender
	// Declarations reads a declaration by name from its owner.
	Declarations DeclarationSource
	// Topology gives the replication factor the degraded refusal reports and the committed epoch.
	Topology Topology
	// DatabaseName is the name a database id placed under.
	DatabaseName func(dbID uint64) (string, bool)
	// Committed is the database's committed schema_version, the number a bump is built on.
	Committed func(dbID uint64) int64
	// Published is the database's published schema_version on this node.
	Published func(dbID uint64) int64
	// Bumper commits the bump once the new table is durable.
	Bumper SchemaBumper
	// Queue, when set, makes alters of one database from this node take turns. Alters from other
	// nodes still meet each other, which the retry loop and its backoff absorb. Share one Queue
	// among every AlterBucket of a node; nil queues nothing.
	Queue *AlterQueue
	// BackoffSeed seeds the jitter between attempts; 0 draws a seed from the system.
	BackoffSeed uint64
	// Sleep waits for d or until ctx ends; nil is a timer. A test replaces it.
	Sleep func(ctx context.Context, d time.Duration) error
}

// AlterQueue lets one alter per database run at a time on a node. Its cost is one empty channel
// per database that has ever been altered here, nothing per bucket.
type AlterQueue struct{ turns sync.Map }

// wait takes the database's turn, or returns when ctx ends. The returned function gives it back.
func (q *AlterQueue) wait(ctx context.Context, dbID uint64) (func(), error) {
	turn, _ := q.turns.LoadOrStore(dbID, make(chan struct{}, 1))
	slot := turn.(chan struct{})
	select {
	case slot <- struct{}{}:
		return func() { <-slot }, nil
	case <-ctx.Done():
		return nil, fmt.Errorf("waiting for another alter of database %d to finish: %w", dbID, ctx.Err())
	}
}

// Backoff between attempts: exponential from alterBackoffBase, capped, with the whole delay
// jittered so contending coordinators do not retry in step.
const (
	alterBackoffBase = 5 * time.Millisecond
	alterBackoffCap  = 200 * time.Millisecond
)

// alterBackoff is the wait before retry number attempt (0-based): a uniform draw from half the
// exponential delay up to the whole of it.
func alterBackoff(attempt int, rng *jitter.Rand) time.Duration {
	delay := alterBackoffCap
	if attempt < 6 {
		delay = min(alterBackoffBase<<attempt, alterBackoffCap)
	}
	half := delay / 2
	return half + time.Duration(rng.Int64N(int64(delay-half)+1))
}

func sleepTimer(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("waiting to retry the schema change: %w", ctx.Err())
	}
}

// AlterBucket runs conv 20's alter: the new field table is written as field 8 `pending` at
// the declaration's owner as one read-modify-write, then BUMP_SCHEMA is committed, and that
// commit is what makes the table effective. A crash or a refusal between the two leaves the
// old table in force and the bucket writable; running the same alter again finishes it.
//
// An alter answers success only after a bump it proposed itself has committed, proposed
// after its table was written (BUG-1051). The bump of another bucket can put the table in
// force, but it carries no note for this bucket and it may have been committed before the
// table was written; so an alter that finds its change in force without having bumped commits
// one more bump (alterRun.announce).
//
// A pending table is never replaced (BUG-1181; the invariant is that no acknowledged field is
// ever lost, whatever overlaps). The owner writes nothing over a table it has not seen published
// (alterRun.rewrite), and an alter that meets such a table publishes it with a bump that carries
// no note and then builds on it (alterRun.publish). So a statement that failed after its table
// write takes effect with the next alter of the bucket, as it always did with the next schema
// change of any other bucket of the database, and alters of one bucket that overlap wait for
// each other. Cost: one wait for the cluster's state and one Raft commit per such table an
// alter meets; nothing per bucket.
//
// Cost, per alter and never per bucket or document: one declaration write of 1 key
// (3 when it first folds a published pending table), one Raft commit and one pair-lock pass
// on each node; one more commit and pass when another bucket's bump took the alter's version,
// and one for an alter that finds nothing to change. One bump commits per version, so k schema
// changes of one database that meet lose up to k-1 bumps each; maxSchemaBumpsLost is the k up
// to which all of them finish. Adding a field to a bucket of 10^6
// documents rewrites no document; dropping one only records a retired id. Nothing is held
// between alters.
type AlterBucket struct {
	cfg AlterBucketConfig
	// seams is nil on a server (alter_testseam.go).
	seams atomic.Pointer[AlterSeams]
}

// NewAlterBucket returns an AlterBucket over cfg.
func NewAlterBucket(cfg AlterBucketConfig) *AlterBucket { return &AlterBucket{cfg: cfg} }

// maxAlterAttempts bounds the rebuilds one alter makes when another alter, a bump or a
// publication moves under it. Each attempt is one declaration write and one commit.
const maxAlterAttempts = 8

// maxSchemaBumpsLost bounds, apart from the attempts, the bumps one alter or one drop loses to
// other changes of the same database. A lost bump means another change committed: the database
// made progress and this coordinator did nothing wrong, so it does not use up an attempt
// (BUG-1051: every coordinator commits a bump of its own, one bump commits per version, and
// k coordinators that meet can each lose k-1 times). The bound only ends a coordinator that
// would wait behind an endless stream of changes, and it is the number of schema changes of
// one database that can run at once and all finish.
const maxSchemaBumpsLost = 64

// publicationWait is how long a repeat waits for this node to publish a committed bump.
const publicationWait = 10 * time.Millisecond

// errAlterMoved is what the owner's read-modify-write returns when the database moved
// between the caller's read and the owner's: the caller reads again and rebuilds. It is never
// shown to a client.
var errAlterMoved = errors.New("the database's schema_version moved during the alter")

// The _buckets field ids an alter writes (conv 19).
const (
	declFieldVersion uint16 = 3
	declFieldFields  uint16 = 5
	declFieldPending uint16 = 8
	declFieldExpire  uint16 = 11
	// declFieldReferences is the declaration field of the fields declared 'of' another bucket.
	declFieldReferences uint16 = 13
	// declFieldAggregates is declaration field 12.
	declFieldAggregates = machine.SystemOptionalAggregates
)

// Run alters bucket name of database dbID and returns the field table in force afterwards.
// It is idempotent: a change the table in force already holds writes nothing to the ring and
// commits one bump, and the same alter run after an interrupted one writes the same pending
// table and commits the bump.
func (a *AlterBucket) Run(ctx context.Context, dbID uint64, name string, change AlterChange) (machine.FieldTable, error) {
	dbName, ok := a.cfg.DatabaseName(dbID)
	if !ok {
		return machine.FieldTable{}, refuse(cluster.CodeNotFound, "altering bucket %q: database id %d is not in the committed state. Run 'show databases' to list what exists", name, dbID)
	}
	if err := checkBucketName(dbName, name); err != nil {
		return machine.FieldTable{}, err
	}
	if err := checkAlterChange(dbName, name, change); err != nil {
		return machine.FieldTable{}, err
	}
	// The bucket is pinned before the alter waits for its turn: a bucket dropped and created again
	// while this alter queued is not the one it was asked for.
	var pinned uint64
	if decl, _, found, err := a.cfg.Declarations.Read(ctx, dbID, name); err != nil {
		return machine.FieldTable{}, codedLookup(fmt.Errorf("reading the declaration of bucket %q in database %q: %w", name, dbName, err))
	} else if found {
		pinned = decl.BucketID
		if change.DropExpire && machine.EffectiveExpire(decl, a.cfg.Committed(dbID)).BucketField == 0 {
			return machine.FieldTable{}, refuse(cluster.CodeInvalidArgument, "EXPIRE_NOT_DECLARED: bucket %q in database %q declares no expiry, so there is nothing to drop. Run 'describe bucket %s in %s' to see what it declares, or 'alter bucket %s in %s { set expire at <Field> }' to expire its documents",
				name, dbName, name, dbName, name, dbName)
		}
	}
	if a.cfg.Queue != nil {
		release, err := a.cfg.Queue.wait(ctx, dbID)
		if err != nil {
			return machine.FieldTable{}, err
		}
		defer release()
	}
	seed := a.cfg.BackoffSeed
	if seed == 0 {
		seed = jitter.Uint64()
	}
	rng := jitter.New(jitter.NewPCG(seed, seed))
	sleep := a.cfg.Sleep
	if sleep == nil {
		sleep = sleepTimer
	}
	// refused is the note of this alter's bumps that other changes' bumps beat.
	var refused cluster.BumpNote
	steps := &stepGuard{}
	// rebuilds counts the attempts that found the world moved; lost counts those that only lost
	// their bump to another change, which wait the shortest jittered delay and try again.
	rebuilds, lost := 0, 0
	var wait time.Duration
	// A refusal after a step of this statement committed describes the attempt that failed, and
	// says "this attempt wrote nothing" or "nothing was changed" of it. The statement did change
	// something, and under BUG-1181's rule what it wrote is never thrown away, so the text says so.
	refusal := func(err error) error {
		return steps.boundSaying(err, fmt.Sprintf("An earlier step of this statement already took effect, so its change may be in force now or come in force with the next schema change of this database, a set expire or drop expire included. It is safe to repeat; run 'describe bucket %s in %s' to see what is in force.", name, dbName))
	}
	for rebuilds < maxAlterAttempts && lost < maxSchemaBumpsLost {
		if rebuilds+lost > 0 {
			if err := sleep(ctx, wait); err != nil {
				return machine.FieldTable{}, refusal(err)
			}
		}
		run := &alterRun{AlterBucket: a, ctx: ctx, dbID: dbID, dbName: dbName, name: name, change: change, pinned: &pinned, refused: &refused, steps: steps}
		table, done, err := run.attempt()
		if err != nil {
			return machine.FieldTable{}, refusal(err)
		}
		if done {
			return table, nil
		}
		if run.lostBump {
			lost++
			wait = alterBackoff(0, rng)
		} else {
			rebuilds++
			wait = alterBackoff(rebuilds-1, rng)
		}
	}
	return machine.FieldTable{}, &cluster.Error{Code: cluster.CodeSchemaNotCurrent, Message: fmt.Sprintf(
		"altering bucket %q in database %q kept meeting another change to the database's schema and gave up after %d tries, so the change may be only partly applied. Nothing is lost. Run 'describe bucket %s in %s' to see the fields in force, then run the same 'alter bucket %s in %s { … }' again to finish it",
		name, dbName, rebuilds+lost, name, dbName, name, dbName)}
}

// Bump commits the move of database dbID from schema_version from to to. The caller has made
// the new table durable first (conv 20 step 3), so this is only ever the second half.
func (a *AlterBucket) Bump(ctx context.Context, dbID uint64, from, to int64, note cluster.BumpNote) error {
	return a.cfg.Bumper.BumpSchema(ctx, dbID, from, to, note)
}

// alterRun is one attempt: a read, the owner's write, the bump and the check.
type alterRun struct {
	*AlterBucket
	ctx    context.Context
	dbID   uint64
	dbName string
	name   string
	change AlterChange
	// pinned is the id of the bucket the first read found, shared by every attempt of one alter:
	// a name that carries another id was dropped and created again, and this alter is not for it.
	pinned *uint64
	// refused is what the bumps of this alter that lost to another change still owe, shared by
	// every attempt: the ids in it are announced by no committed bump yet. Every later bump of
	// the alter carries them, and the one that commits clears it. Its BucketID is zero when
	// nothing is owed.
	refused *cluster.BumpNote
	// lostBump is set when this attempt ended because its bump lost to another change.
	lostBump bool
	// wroteAt is the schema_version the owner built the pending table on, set by the owner's
	// read-modify-write; the bump goes from it.
	wroteAt int64
	// steps counts the writes and bumps of this alter that committed, shared by every attempt, so a failure
	// after the first never says not_applied.
	steps *stepGuard
}

// attempt is conv 20's steps 1 to 4 once. done false means something moved and the caller
// should build again from a fresh read.
func (r *alterRun) attempt() (table machine.FieldTable, done bool, err error) {
	decl, err := r.read()
	if err != nil {
		return machine.FieldTable{}, false, err
	}
	committed := r.cfg.Committed(r.dbID)
	if unpublished(decl, committed) {
		// The owner will not build over this table (alterRun.rewrite). Either this node is behind
		// the bump that published it, and the wait shows that, or nobody published it: its author
		// died before its bump, or is about to propose it.
		if r.cfg.AwaitState != nil {
			if err := r.cfg.AwaitState(r.ctx, alterStateChange(r.name, r.dbName)); err != nil {
				return machine.FieldTable{}, false, err
			}
		}
		if decl, err = r.read(); err != nil {
			return machine.FieldTable{}, false, err
		}
		if committed = r.cfg.Committed(r.dbID); unpublished(decl, committed) {
			return machine.FieldTable{}, false, r.publish(committed)
		}
	}
	base, _ := machine.EffectiveTable(decl, committed)
	epoch := r.cfg.Topology.Committed()
	plan := planInput{db: r.dbName, bucket: r.name, base: base, change: r.change, epoch: epoch}
	planned, changed, err := planAlter(plan)
	if err != nil {
		return machine.FieldTable{}, false, err
	}
	if _, expireChanged, err := planExpire(plan, planned, machine.EffectiveExpire(decl, committed)); err != nil {
		return machine.FieldTable{}, false, err
	} else if expireChanged {
		changed = true
	}
	if !changed {
		// Everything asked is already in force: a repeat of an alter that finished, or this
		// alter's table put in force by another bucket's bump. The reply is described from the
		// published table, so go on only once this node publishes the version the committed
		// table came from; until then the caller reads again.
		if r.cfg.Published(r.dbID) != committed {
			time.Sleep(publicationWait)
			return machine.FieldTable{}, false, nil
		}
		return r.announce(decl, base, committed)
	}
	err = r.writePending()
	if errors.Is(err, errAlterMoved) {
		r.onMoved()
		return machine.FieldTable{}, false, nil
	}
	if err != nil {
		return machine.FieldTable{}, false, err
	}
	if err := r.beforeBump(r.ctx); err != nil {
		return machine.FieldTable{}, false, err
	}
	// The note names the bucket and the ids this alter retired, so every node sweeps them
	// (U43). It is a claim to be checked, not an order: a node deletes an id only if the
	// declaration in force retires it, so two alters at one version cannot make the loser's
	// ids a sweep target (SPEC-GAP U40-2).
	note := r.noteWithOwed(decl.BucketID, retiredBy(base, planned), epoch)
	err = r.Bump(r.ctx, r.dbID, r.wroteAt, r.wroteAt+1, note)
	r.onBump(false, err)
	if bumpTaken(err) {
		// Another change took the version first, or the cluster state moved. The pending table
		// we wrote stands (the owner never replaces it); read again and see whether it is in
		// force. If their bump published it, it did so without this note, which the next bump
		// of this alter carries: announce's.
		*r.refused, r.lostBump = note, true
		return machine.FieldTable{}, false, nil
	}
	if err != nil {
		return machine.FieldTable{}, false, fmt.Errorf("the new field table of bucket %q in database %q is written, but the bump that puts it in force was not committed, so the change is not in force yet; it may still come in force with the next schema change of this database. Run 'alter bucket %s in %s { … }' again with the same changes to finish it: it is safe to repeat: %w",
			r.name, r.dbName, r.name, r.dbName, err)
	}
	// No committedStep here: writePending counted the declaration write that this bump follows, so a
	// count of the bump could not change what the guard says.
	*r.refused = cluster.BumpNote{}
	return r.confirm()
}

// alterStateChange names an alter to the wait for the cluster's state. The owner's wait and the
// coordinator's wait before it publishes a table refuse in the same words, so both build it here.
func alterStateChange(bucket, database string) stateChange {
	return stateChange{Bucket: bucket, Database: database, Statement: fmt.Sprintf("alter bucket %s in %s { ... }", bucket, database)}
}

// unpublished reports whether decl holds a pending table that the schema version committed
// does not put in force.
func unpublished(decl machine.Declaration, committed int64) bool {
	return decl.Pending != nil && decl.Pending.Version > committed
}

// publish proposes the bump that puts in force a pending table this alter did not write in this
// attempt: without it a table whose author died before its bump would block every later alter of
// the bucket, because the owner never replaces it. The bump writes nothing to the declaration and
// is the same compare-and-set as every bump, so a coordinator that is behind is refused and reads
// again.
//
// The note is empty, by decision: a statement the user saw fail never deletes data through
// someone else's alter. The values of a field that table dropped stay until its statement
// is repeated or a pair becomes ready (RetireSweep.RerunOnReady). For the same reason r.refused is
// not touched: this bump announced nothing, so what the run owes rides its next bump of its own.
//
// Committed or beaten by another change, the database made progress, so the attempt ends as a lost
// bump and uses none of the rebuilds. A committed one counts as a step: it can put in force the
// very change this statement asks for.
func (r *alterRun) publish(committed int64) error {
	err := r.Bump(r.ctx, r.dbID, committed, committed+1, cluster.BumpNote{})
	r.onBump(true, err)
	if bumpTaken(err) {
		r.lostBump = true
		return nil
	}
	if err != nil {
		return fmt.Errorf("an earlier alter of bucket %q in database %q left a table that no schema change has put in force, and the bump that would do so was not committed, so this alter could not build on it. Run 'alter bucket %s in %s { … }' again: it is safe to repeat: %w",
			r.name, r.dbName, r.name, r.dbName, err)
	}
	r.steps.committedStep()
	r.lostBump = true
	return nil
}

// noteWithOwed is the note of a bump that retires ids at epoch, joined with the ids an earlier
// bump of this alter was refused with. An attempt that builds its table again plans from the
// table then in force, where those ids are retired already, so its own list leaves them out;
// without the join the bump that commits would never name them.
func (r *alterRun) noteWithOwed(bucketID uint64, retired []uint16, epoch uint64) cluster.BumpNote {
	owed := r.refused.Retired
	if len(retired) == 0 {
		// Nothing new: the owed ids keep the epoch they were stamped with.
		epoch = r.refused.Epoch
	}
	ids := slices.Concat(retired, owed)
	slices.Sort(ids)
	ids = slices.Compact(ids)
	if len(ids) > cluster.MaxBumpRetired {
		// One note holds one alter's worth of ids. The owed ones stay owed; a pair that
		// becomes ready sweeps them (RetireSweep.RerunOnReady).
		ids = retired
	}
	if len(ids) == 0 {
		return cluster.BumpNote{}
	}
	return cluster.BumpNote{BucketID: bucketID, Retired: ids, Epoch: epoch}
}

// bumpTaken reports whether a bump was refused because another change moved the database's
// schema_version or the cluster state first. Nothing was committed, and the caller reads again.
func bumpTaken(err error) bool {
	var refusal *cluster.Error
	return errors.As(err, &refusal) && (refusal.Code == cluster.CodeStateMoved || refusal.Code == cluster.CodeSchemaNotCurrent)
}

// announce commits the bump of an alter that found its change in force without a bump of its
// own in this attempt: another bucket's bump took the version it wrote its table at, or this
// is a repeat of an alter that died before its bump, or of one that finished. The three look
// the same in the declaration, so all three bump (BUG-1051). The bump does two things the
// other bucket's could not:
//
//   - it carries the note, so the ids this alter retired reach every node's sweep;
//   - it is proposed after the table was read in force, so it commits after the table was
//     written, and every member's published version moves past any version a declaration
//     read before that write was cached under (it bounds BUG-1050 to the time until here).
//
// A refusal because yet another change took the version proves neither, so the caller reads
// again and announces again. Cost: one Raft commit and one pair-lock pass on each node, per
// alter that takes this path; nothing per bucket.
func (r *alterRun) announce(decl machine.Declaration, inForce machine.FieldTable, committed int64) (machine.FieldTable, bool, error) {
	err := r.Bump(r.ctx, r.dbID, committed, committed+1, r.owedNote(decl, inForce, committed))
	r.onBump(false, err)
	if bumpTaken(err) {
		r.lostBump = true
		return machine.FieldTable{}, false, nil
	}
	if err != nil {
		return machine.FieldTable{}, false, fmt.Errorf("the change this alter of bucket %q in database %q asked for is in force, but the bump that tells every node about it was not committed, so a dropped field's values may not be deleted yet. Run 'alter bucket %s in %s { … }' again with the same changes to finish it: it is safe to repeat: %w",
			r.name, r.dbName, r.name, r.dbName, err)
	}
	*r.refused = cluster.BumpNote{}
	r.steps.committedStep()
	return r.confirm()
}

// owedNote is the note announce carries: the ids this alter retired that no committed bump is
// known to have announced. A node deletes an id only if the declaration in force retires it,
// and a retired id stays retired, so a note that repeats one already announced costs each node
// one more pass over the bucket and deletes nothing more.
//
// Within one run it is what the refused bumps still owe. A fresh run of an alter that
// drops fields has no such memory, and a retired id does not keep its name, so it announces
// what the table in force retired beyond field 5: the ids of the last alter of this bucket,
// which is this one unless a later alter of the bucket folded its table first. That case is
// left to RetireSweep.RerunOnReady.
func (r *alterRun) owedNote(decl machine.Declaration, inForce machine.FieldTable, committed int64) cluster.BumpNote {
	if r.refused.BucketID != 0 {
		return *r.refused
	}
	asksForDropped := slices.ContainsFunc(r.change.Drop, func(name string) bool {
		_, declared := entryNamed(inForce, name)
		return !declared
	})
	if !asksForDropped || decl.Pending == nil || decl.Pending.Version > committed {
		return cluster.BumpNote{}
	}
	// The stored tables are not built here, so the prefix is checked and not assumed.
	added := decl.Pending.Table.Retired
	if len(added) <= len(decl.Fields.Retired) {
		return cluster.BumpNote{}
	}
	added = added[len(decl.Fields.Retired):]
	note := cluster.BumpNote{BucketID: decl.BucketID, Epoch: added[0].Epoch}
	for _, retired := range added {
		note.Retired = append(note.Retired, retired.ID)
	}
	slices.Sort(note.Retired)
	return note
}

// retiredBy lists, ascending, the field ids planned retires beyond those base already had.
func retiredBy(base, planned machine.FieldTable) []uint16 {
	var ids []uint16
	for _, retired := range planned.Retired[len(base.Retired):] {
		ids = append(ids, retired.ID)
	}
	slices.Sort(ids)
	return ids
}

// confirm reads the table in force after the bump and checks that it holds this alter's
// change. Two alters that wrote the same declaration at the same version leave one table
// published, and the other one's change is missing from it: that one runs again.
func (r *alterRun) confirm() (machine.FieldTable, bool, error) {
	decl, err := r.read()
	if err != nil {
		return machine.FieldTable{}, false, err
	}
	table, _ := machine.EffectiveTable(decl, r.cfg.Committed(r.dbID))
	plan := planInput{db: r.dbName, bucket: r.name, base: table, change: r.change, epoch: r.cfg.Topology.Committed()}
	planned, changed, err := planAlter(plan)
	if err != nil {
		return machine.FieldTable{}, false, err
	}
	if _, expireChanged, err := planExpire(plan, planned, machine.EffectiveExpire(decl, r.cfg.Committed(r.dbID))); err != nil {
		return machine.FieldTable{}, false, err
	} else if expireChanged {
		changed = true
	}
	return table, !changed, nil
}

// read resolves conv 20 step 1: the declaration, refused when the bucket is absent or dropping.
func (r *alterRun) read() (machine.Declaration, error) {
	decl, _, found, err := r.cfg.Declarations.Read(r.ctx, r.dbID, r.name)
	if err != nil {
		return machine.Declaration{}, codedLookup(fmt.Errorf("reading the declaration of bucket %q in database %q: %w", r.name, r.dbName, err))
	}
	if err := r.usable(decl, found); err != nil {
		return decl, err
	}
	if *r.pinned == 0 {
		*r.pinned = decl.BucketID
	}
	return decl, r.checkPinned(decl)
}

// checkPinned refuses a declaration whose bucket id is not the one this alter began on.
func (r *alterRun) checkPinned(decl machine.Declaration) error {
	if decl.BucketID != *r.pinned {
		return refuse(cluster.CodeNotFound, "bucket %q in database %q was dropped and created again while this alter ran, so the change was not applied to the new bucket. Run 'describe bucket %s in %s' to see the new bucket, then run the alter again if you still want it",
			r.name, r.dbName, r.name, r.dbName)
	}
	return nil
}

// usable refuses a declaration that is absent or dropping.
func (r *alterRun) usable(decl machine.Declaration, found bool) error {
	switch {
	case !found:
		return &cluster.Error{Code: cluster.CodeNotFound, Message: cluster.CodeNotFound.Text(cluster.CondBucketNotFound,
			map[string]string{"bucket": r.name, "db": r.dbName})}
	case decl.State != machine.StateActive:
		return &cluster.Error{Code: cluster.CodeBucketDropping, Message: cluster.CodeBucketDropping.Text(cluster.CondBucketDropping,
			map[string]string{"bucket": r.name, "db": r.dbName})}
	}
	return nil
}

// writePending is conv 20 step 2: one write at the declaration's owner, at the concern the
// declaration writes use, whose fields the owner builds itself from the declaration it holds.
func (r *alterRun) writePending() error {
	var requestID [16]byte
	if _, err := entropy.Read(requestID[:]); err != nil {
		return fmt.Errorf("drawing the request id of the alter of bucket %q: %w", r.name, err)
	}
	// The version the table was built on comes back through OnBuilt whether the owner is this member
	// (the closure calls it) or another (the forward's answer carries it).
	spec := RewriteSpec{Kind: RewriteAlterPending, BucketID: *r.pinned, Name: r.name, Change: r.change,
		OnBuilt: func(version uint64) { r.wroteAt = int64(version) }}
	op, err := rewriteOp(spec, r.cfg.Published(r.dbID))
	if err != nil {
		return fmt.Errorf("the declaration write of the alter of bucket %q in database %q: %w", r.name, r.dbName, err)
	}
	slot := storage.SlotOf(storage.PlacementKey(r.dbName, systemBucketName, op.EncID))
	rewrite, err := r.rewriteFor(r.ctx, r.dbID, spec)
	if err != nil {
		return fmt.Errorf("the declaration write of the alter of bucket %q in database %q: %w", r.name, r.dbName, err)
	}
	answer, err := r.cfg.Sender.Write(r.ctx, WriteRequest{
		Slot: slot, DBID: r.dbID, Concern: machine.ConcernMajority, RequestID: requestID, Op: op,
		Rewrite: rewrite, RewriteSpec: &spec,
	})
	if err != nil {
		if errors.Is(err, errAlterMoved) {
			return err
		}
		return fmt.Errorf("the declaration write of the alter of bucket %q in database %q: %w", r.name, r.dbName, err)
	}
	switch {
	case answer.Held || answer.Forward:
		return notApplied(refuse(cluster.CodeUnavailable, "the declaration write of the alter of bucket %q in database %q was not ordered here because %s. Nothing was changed. Run 'alter bucket %s in %s { … }' again once that has ended: it is safe to repeat, and 'nodes' shows whether a copy the pair waits for is down",
			r.name, r.dbName, answer.notOrderedBecause(), r.name, r.dbName))
	case answer.ApplyFailure != nil:
		return unknownOutcome(errors.Join(refuse(cluster.CodeUnavailable, "the declaration write of the alter of bucket %q in database %q is durable at %s but applying it failed on this node, so it was not confirmed; it may still come in force with the next schema change of this database. Run 'alter bucket %s in %s { … }' again once the pair has recovered: it is safe to repeat",
			r.name, r.dbName, answer.Pos, r.name, r.dbName), answer.ApplyFailure))
	case answer.Outcome == machine.OutcomeApplied:
		r.steps.committedStep()
		return nil
	case answer.Outcome == machine.OutcomeAppliedDegraded:
		rf := 0
		if row, ok := r.cfg.Topology.Database(r.dbID); ok {
			rf = row.RF
		}
		return unknownOutcome(&cluster.Error{Code: cluster.CodeUnavailable, Message: cluster.CodeUnavailable.Text(cluster.CondDeclarationWriteFailed, map[string]string{
			"op": "alter bucket", "db": r.dbName, "bucket": r.name, "c": strconv.Itoa(int(answer.CopiesConfirmed)),
			"rf": strconv.Itoa(rf), "slot": strconv.Itoa(int(slot)),
		})})
	}
	return unknownOutcome(refuse(cluster.CodeUnavailable, "the declaration write of the alter of bucket %q in database %q has an unknown outcome: if it was written, it may still come in force with the next schema change of this database. Run 'alter bucket %s in %s { … }' again: it is safe to repeat",
		r.name, r.dbName, r.name, r.dbName))
}

// rewriteFor returns the read-modify-write an alter makes for spec, to run at the declaration's
// owner under the pair's lock. It is the only place an alter's closure is built: the run uses it
// for the write it sends, and the owner of a forwarded step uses it on the spec the frame carried,
// so the table is planned by the same code wherever the statement was dialled.
func (a *AlterBucket) rewriteFor(ctx context.Context, dbID uint64, spec RewriteSpec) (func() ([]cluster.FieldOp, error), error) {
	if spec.Kind != RewriteAlterPending {
		return nil, fmt.Errorf("rewrite kind %d is not a step of alter bucket", spec.Kind)
	}
	dbName, ok := a.cfg.DatabaseName(dbID)
	if !ok {
		return nil, refuse(cluster.CodeNotFound, "altering bucket %q: database id %d is not in the committed state. Run 'show databases' to list what exists", spec.Name, dbID)
	}
	// Outside the pair's lock, and here and not in writePending: that builds the op with the version it
	// has seen before it builds the closure, and the owner of a forwarded step builds only the closure.
	if a.cfg.AwaitState != nil {
		if err := a.cfg.AwaitState(ctx, alterStateChange(spec.Name, dbName)); err != nil {
			return nil, err
		}
		a.afterStateWait()
	}
	pinned := spec.BucketID
	run := &alterRun{AlterBucket: a, ctx: ctx, dbID: dbID, dbName: dbName, name: spec.Name, change: spec.Change, pinned: &pinned}
	return func() ([]cluster.FieldOp, error) {
		fields, err := run.rewrite()
		if err == nil && spec.OnBuilt != nil {
			spec.OnBuilt(uint64(run.wroteAt))
		}
		return fields, err
	}, nil
}

// rewrite is the read-modify-write, run by the owner under the declaration pair's lock. It
// reads the declaration the owner holds, builds the new table from the one in force, and
// returns the fields to set: field 8 alone, or fields 3, 5 and 8 when a published pending
// table is folded first. Field 5 is not touched otherwise, which is what keeps the bucket on
// its old table until the bump publishes the new one.
//
// It never replaces a pending table (BUG-1181: no acknowledged field is ever lost, whatever
// overlaps). A pending table at or below this node's published version is in force everywhere,
// because a node never publishes a version the cluster has not committed, and it is folded into
// field 5 before anything is built. One above it may be in force already with this node behind,
// or may not be: the owner cannot tell, so it writes nothing and the coordinator reads again
// (alterRun.attempt publishes the table if nobody else does).
func (r *alterRun) rewrite() ([]cluster.FieldOp, error) {
	decl, _, found, err := r.cfg.Declarations.Read(r.ctx, r.dbID, r.name)
	if err != nil {
		return nil, fmt.Errorf("reading the declaration of bucket %q at its owner: %w", r.name, err)
	}
	if err := r.usable(decl, found); err != nil {
		return nil, err
	}
	if err := r.checkPinned(decl); err != nil {
		return nil, err
	}
	// The committed and the published version must agree, or a bump is mid-publication: a
	// pending table written now could become effective before it is built on the table that
	// is. The caller reads again.
	published := r.cfg.Published(r.dbID)
	if decl.Pending != nil && decl.Pending.Version > published {
		return nil, errAlterMoved
	}
	if r.cfg.Committed(r.dbID) != published {
		return nil, errAlterMoved
	}
	base, _ := machine.EffectiveTable(decl, published)
	plan := planInput{db: r.dbName, bucket: r.name, base: base, change: r.change, epoch: r.cfg.Topology.Committed()}
	next, changed, err := planAlter(plan)
	if err != nil {
		return nil, err
	}
	plannedExpire, expireChanged, err := planExpire(plan, next, machine.EffectiveExpire(decl, published))
	if err != nil {
		return nil, err
	}
	if !changed && !expireChanged {
		return nil, errAlterMoved
	}
	// A pending table is published here (the guard above) and is folded into field 5 first
	// (field 3 := its version, field 5 := its table), so a quiet declaration is 5 keys again.
	declared, ids := decl, []uint16{declFieldPending}
	if decl.Pending != nil {
		declared, ids = machine.Fold(decl), []uint16{declFieldVersion, declFieldFields, declFieldPending}
		if decl.Pending.Expire != nil {
			// The fold moved the pending expiry into field 11, which is then written, or removed when it is empty.
			ids = append(ids, declFieldExpire)
		}
		if len(declared.Aggregates.Sets) != len(decl.Aggregates.Sets) {
			ids = append(ids, declFieldAggregates)
		}
	}
	var pendingExpire *machine.ExpireTable
	if expireChanged {
		pendingExpire = &plannedExpire
	}
	declared.Pending = &machine.Pending{Version: published + 1, Table: next, Expire: pendingExpire}
	prunedReferences := len(declared.References) != len(decl.References)
	if prunedReferences {
		ids = append(ids, declFieldReferences)
	}
	stored, err := store.EncodeDeclaration(declared)
	if err != nil {
		return nil, fmt.Errorf("encoding the pending table of bucket %q: %w", r.name, err)
	}
	if r.cfg.Published(r.dbID) != published {
		return nil, errAlterMoved
	}
	fields := make([]cluster.FieldOp, 0, len(ids))
	for _, id := range ids {
		if scalar, written := stored[id]; !written {
			fields = append(fields, cluster.FieldOp{FieldID: id, OpCode: cluster.UpdateUnset})
		} else {
			fields = append(fields, cluster.FieldOp{FieldID: id, OpCode: cluster.UpdateSet, Value: scalar})
		}
	}
	r.wroteAt = published
	return fields, nil
}

// checkAlterChange refuses a change that can never apply, before any read.
func checkAlterChange(dbName, bucket string, change AlterChange) error {
	if change.SetExpire != "" && change.DropExpire {
		return refuse(cluster.CodeInvalidArgument, "EXPIRE_TWICE: alter bucket %s in %s both sets and drops the expiry, and one alter changes it once. Run 'alter bucket %s in %s { set expire at <Field> }' or 'alter bucket %s in %s { drop expire at }', not both",
			bucket, dbName, bucket, dbName, bucket, dbName)
	}
	if len(change.Add) == 0 && len(change.Drop) == 0 && change.SetExpire == "" && !change.DropExpire {
		return refuse(cluster.CodeInvalidArgument, "alter bucket %s in %s names nothing to change. Run 'alter bucket %s in %s { add <Field> <type> }' to add a field, '{ drop <Field> }' to remove one, or '{ set expire at <Field> }' to expire its documents",
			bucket, dbName, bucket, dbName)
	}
	seen := map[string]bool{}
	named := make([]string, 0, len(change.Add)+len(change.Drop))
	for _, field := range change.Add {
		if field.Name == "" || field.Type == "" {
			return refuse(cluster.CodeInvalidArgument, "alter bucket %s in %s adds a field with no name or no type. Run 'alter bucket %s in %s { add <Field> <type> }' with both",
				bucket, dbName, bucket, dbName)
		}
		named = append(named, field.Name)
	}
	named = append(named, change.Drop...)
	for _, name := range named {
		if name == "_id_" {
			return refuse(cluster.CodeInvalidArgument, "alter bucket %s in %s names _id_, which every bucket has as its document id and which never changes. Run 'alter bucket %s in %s { … }' without _id_",
				bucket, dbName, bucket, dbName)
		}
		if seen[name] {
			return refuse(cluster.CodeInvalidArgument, "alter bucket %s in %s names field %q twice, and one alter changes a field once (a type never changes: dropping a field and adding it again would lose its values). Name each field once, in an add or in a drop",
				bucket, dbName, name)
		}
		seen[name] = true
	}
	return nil
}

// planInput is everything planAlter needs.
type planInput struct {
	db, bucket string
	base       machine.FieldTable
	change     AlterChange
	// epoch is the committed epoch, stamped on every id the alter retires.
	epoch uint64
}

// planAlter applies change to base and reports the new table and whether it differs. It is a
// pure function, so the owner's read-modify-write and the caller's check cannot disagree.
// Drops come first, so one alter at the cap can drop a field and add another.
//
// A field already declared with the type asked for is not an error and changes nothing, and a
// name that is not declared drops nothing: both make the same alter run twice give the same
// result, which is what the interrupted-alter fix text relies on. The same name with another
// type is refused, because a type never changes (placement 5).
func planAlter(in planInput) (machine.FieldTable, bool, error) {
	// A copy of the base, not a table rebuilt member by member: a member added to FieldTable
	// later must survive an alter. The slices are cloned so the alter edits its own.
	next := in.base
	next.Entries = slices.Clone(in.base.Entries)
	next.Retired = slices.Clone(in.base.Retired)
	changed := false
	for _, name := range in.change.Drop {
		at := slices.IndexFunc(next.Entries, func(entry machine.FieldEntry) bool { return entry.Name == name })
		if at < 0 {
			continue
		}
		next.Retired = append(next.Retired, machine.RetiredID{ID: next.Entries[at].ID, Epoch: in.epoch})
		next.Entries = slices.Delete(next.Entries, at, at+1)
		changed = true
	}
	for _, field := range in.change.Add {
		at := slices.IndexFunc(next.Entries, func(entry machine.FieldEntry) bool { return entry.Name == field.Name })
		if at >= 0 {
			if next.Entries[at].Type == field.Type {
				continue
			}
			return machine.FieldTable{}, false, typeChangeRefusal(in, next.Entries[at], field)
		}
		if len(next.Entries) >= store.MaxFieldTableEntries {
			return machine.FieldTable{}, false, refuse(cluster.CodeInvalidArgument, "bucket %q in database %q already declares %d fields, the maximum, because one insert writes one key per field and must stay inside one batch. Drop a field first: 'alter bucket %s in %s { drop <field> }'",
				in.bucket, in.db, store.MaxFieldTableEntries-1, in.bucket, in.db)
		}
		if next.NextFieldID == 0 || len(next.Retired) >= 0xFFFF {
			return machine.FieldTable{}, false, refuse(cluster.CodeInvalidArgument, "bucket %q in database %q has used all 65535 field ids, retired ones included, and an id is never reused. Create a new bucket and copy the values: 'create bucket %s2 in %s { <Field> <type> }', copy into it, then 'drop bucket %s in %s'",
				in.bucket, in.db, in.bucket, in.db, in.bucket, in.db)
		}
		next.Entries = append(next.Entries, machine.FieldEntry{ID: next.NextFieldID, Type: field.Type, Name: field.Name})
		// 65535 is the last id; the next one wraps to 0, which means none is left.
		next.NextFieldID++
		changed = true
	}
	return next, changed, nil
}

// planExpire applies the expiry part of change to current, the expiry in force with the base table,
// against next, the table the alter builds. It returns the expiry the new pending table carries and
// whether it differs. It is pure and idempotent, as planAlter is: an alter run again, and the check
// after a bump, both find "nothing to change".
func planExpire(in planInput, next machine.FieldTable, original machine.ExpireTable) (machine.ExpireTable, bool, error) {
	change := in.change
	current := original
	// A dropped field that is part of the expiry takes that part with it, in the same pending table:
	// the bucket's datetime field clears the bucket form, a queue field leaves the store form. There is
	// nothing to clear first and nothing to refuse.
	current = dropExpiryOfDroppedFields(in, current)
	switch {
	case change.DropExpire:
		out := current
		out.BucketField = 0
		return out, !reflect.DeepEqual(out, original), nil
	case change.SetExpire != "":
		built, err := buildExpireTable(in.db, in.bucket, next, ExpireSpec{BucketField: change.SetExpire})
		if err != nil {
			return original, false, err
		}
		out := current
		out.BucketField = built.BucketField
		return out, !reflect.DeepEqual(out, original), nil
	}
	return current, !reflect.DeepEqual(current, original), nil
}

// typeChangeRefusal is the text of conv Errors for a declared type that an alter would change.
func typeChangeRefusal(in planInput, declared machine.FieldEntry, asked FieldEntry) error {
	return refuse(cluster.CodeInvalidArgument, "field %q in %s.%s is declared %s and this statement declares it %s; a declared type never changes, because stored values were written as %s. Add a new field and copy the values: 'alter bucket %s in %s { add <NewField> <type> }', update into <NewField>, then 'alter bucket %s in %s { drop %s }'",
		declared.Name, in.db, in.bucket, declared.Type, asked.Type, declared.Type, in.bucket, in.db, in.bucket, in.db, declared.Name)
}

// dropExpiryOfDroppedFields removes from current the parts of the expiry that name a field this alter
// drops. It reads the dropped names against the base table; a name the base does not declare drops
// nothing, which keeps a repeated alter idempotent.
func dropExpiryOfDroppedFields(in planInput, current machine.ExpireTable) machine.ExpireTable {
	out := machine.ExpireTable{BucketField: current.BucketField, Stores: slices.Clone(current.Stores)}
	for _, name := range in.change.Drop {
		dropped, found := entryNamed(in.base, name)
		if !found {
			continue
		}
		if dropped.ID == out.BucketField {
			out.BucketField = 0
		}
		out.Stores = slices.DeleteFunc(out.Stores, func(expiring machine.ExpireStore) bool { return expiring.FieldID == dropped.ID })
	}
	if len(out.Stores) == 0 {
		out.Stores = nil
	}
	return out
}
