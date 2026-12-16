package wire

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
	"github.com/hoarddb/hoarddb-server/storage"
)

// BUG-1181, the tests that need no ring: the owner's guard, the coordinator's publishing step and its
// counting, the note the publishing bump carries, and the refusal texts.

// bug1181Orphaned leaves bucket User of r with a pending table that no bump published: change is
// written and its coordinator dies before the bump.
func bug1181Orphaned(t *testing.T, r *u40Rig, change AlterChange) machine.Declaration {
	t.Helper()
	config := r.node.alterer.cfg
	config.Sender, config.Bumper = r.sender, &crashingBumper{}
	if _, err := NewAlterBucket(config).Run(context.Background(), r.dbID, "User", change); !errors.Is(err, errU40Crash) {
		t.Fatalf("PRECONDITION NOT REACHED: the statement that was to die before its bump returned %v", err)
	}
	decl := r.declaration()
	if published := r.node.topology.Published(r.dbID); decl.Pending == nil || decl.Pending.Version <= published {
		t.Fatalf("PRECONDITION NOT REACHED: no unpublished pending table (pending %+v, published %d)", decl.Pending, published)
	}
	return decl
}

// bug1181Watch records the bumps of one AlterBucket through its OnBump seam.
type bug1181Watch struct {
	mu                         sync.Mutex
	published, refused, failed int
	own                        int
	publishingErrs             []error
}

func (w *bug1181Watch) on(alter *AlterBucket) *AlterBucket {
	alter.seams.Store(&AlterSeams{OnBump: func(publishing bool, err error) {
		w.mu.Lock()
		defer w.mu.Unlock()
		switch {
		case !publishing:
			w.own++
		case err == nil:
			w.published++
		case bumpTaken(err):
			w.refused++
		default:
			w.failed++
		}
		if publishing && err != nil {
			w.publishingErrs = append(w.publishingErrs, err)
		}
	}})
	return alter
}

func (w *bug1181Watch) String() string {
	return fmt.Sprintf("publishing bumps: %d committed, %d refused, %d failed; other bumps %d", w.published, w.refused, w.failed, w.own)
}

// T10: the owner's read-modify-write never replaces a pending table above its own published version;
// one at or below it is folded and built on.
func TestTheOwnerNeverReplacesAnUnpublishedPending(t *testing.T) {
	r := newU40Rig(t)
	ctx := context.Background()
	orphan := bug1181Orphaned(t, r, u40Add("Email", "string"))
	published := r.node.topology.Published(r.dbID)
	pinned := orphan.BucketID
	run := &alterRun{AlterBucket: r.node.alterer, ctx: ctx, dbID: r.dbID, dbName: u30iDB, name: "User", change: u40Add("Nick", "string"), pinned: &pinned}
	fields, err := run.rewrite()
	if !errors.Is(err, errAlterMoved) || len(fields) != 0 {
		t.Fatalf("the owner at published version %d built %d field ops over a pending table at version %d and returned %v; want errAlterMoved and nothing staged",
			published, len(fields), orphan.Pending.Version, err)
	}

	// The same table once it is published is in force: folded, and the new table is built on it.
	if err := r.node.BumpSchema(ctx, r.dbID, published, published+1, cluster.BumpNote{}); err != nil {
		t.Fatal(err)
	}
	fields, err = run.rewrite()
	if err != nil {
		t.Fatalf("the owner refused to build over a pending table at its own published version: %v", err)
	}
	var ids []uint16
	for _, field := range fields {
		ids = append(ids, field.FieldID)
	}
	if fmt.Sprint(ids) != "[3 5 8]" {
		t.Fatalf("over a published pending table the owner wrote fields %v, want [3 5 8]: the fold", ids)
	}
}

// T7: a coordinator that is only behind does not bump for a table already in force. Its first read
// shows the table above its own committed version; after its wait it reads again and goes on.
func TestAStaleCoordinatorDoesNotBumpForATableAlreadyInForce(t *testing.T) {
	r := newU40Rig(t)
	ctx := context.Background()
	r.run(u40Add("Email", "string"))
	inForce := r.node.topology.Published(r.dbID)
	if decl := r.declaration(); decl.Pending == nil || decl.Pending.Version != inForce {
		t.Fatalf("PRECONDITION NOT REACHED: the author's table is not the pending table in force (pending %+v, published %d)", decl.Pending, inForce)
	}
	// The coordinator's apply is held below the author's bump until its own wait lets it catch up.
	var caughtUp atomic.Bool
	config := r.node.alterer.cfg
	config.Sender, config.Queue = r.sender, nil
	real := config
	behind := func(now func(uint64) int64) func(uint64) int64 {
		return func(dbID uint64) int64 {
			if !caughtUp.Load() {
				return inForce - 1
			}
			return now(dbID)
		}
	}
	config.Committed, config.Published = behind(real.Committed), behind(real.Published)
	var waits atomic.Int64
	config.AwaitState = func(context.Context, stateChange) error {
		waits.Add(1)
		caughtUp.Store(true)
		return nil
	}
	watch := &bug1181Watch{}
	table, err := watch.on(NewAlterBucket(config)).Run(ctx, r.dbID, "User", u40Add("Nick", "string"))
	if err != nil {
		t.Fatalf("the alter of the coordinator that was behind: %v", err)
	}
	if waits.Load() == 0 {
		t.Fatal("PRECONDITION NOT REACHED: the coordinator never waited for the cluster's state, so it never saw the table above its committed version")
	}
	if !u40Has(table, "Email") || !u40Has(table, "Nick") {
		t.Fatalf("the table in force lacks a field: %+v", table.Entries)
	}
	if watch.published+watch.refused+watch.failed != 0 {
		t.Fatalf("a coordinator that was only behind proposed a publishing bump for a table already in force: %s", watch)
	}
}

// T6: two coordinators meet one orphaned table and both propose the bump that publishes it. One bump
// commits per version, so one of the two is refused. That is progress, not an error.
func TestTwoCoordinatorsPublishTheSameTable(t *testing.T) {
	r := newU40Rig(t)
	ctx := context.Background()
	bug1181Orphaned(t, r, u40Add("Email", "string"))

	// Both stand at their first bump before either proposes it; after it they run one after the
	// other, so the only publishing bumps are the two for the orphan.
	var atBump sync.WaitGroup
	atBump.Add(2)
	var turn sync.Mutex
	watch := &bug1181Watch{}
	run := func(field string) error {
		config := r.node.alterer.cfg
		config.Sender, config.Queue = r.sender, nil
		var first, queued sync.Once
		config.Bumper = bumperFunc(func(ctx context.Context, dbID uint64, from, to int64, note cluster.BumpNote) error {
			first.Do(func() {
				atBump.Done()
				atBump.Wait()
			})
			return r.node.BumpSchema(ctx, dbID, from, to, note)
		})
		held := false
		config.Sleep = func(context.Context, time.Duration) error {
			queued.Do(func() {
				turn.Lock()
				held = true
			})
			return nil
		}
		_, err := watch.on(NewAlterBucket(config)).Run(ctx, r.dbID, "User", u40Add(field, "string"))
		if held {
			turn.Unlock()
		}
		return err
	}
	errs := make(chan error, 2)
	for _, field := range []string{"Nick", "Zip"} {
		go func() { errs <- run(field) }()
	}
	for range 2 {
		if err := <-errs; err != nil {
			t.Fatalf("a coordinator that met the orphaned table was refused: %v (%s)", err, watch)
		}
	}
	decl := r.declaration()
	table, _ := machine.EffectiveTable(decl, r.node.topology.Published(r.dbID))
	for _, field := range []string{"Email", "Nick", "Zip"} {
		if !u40Has(table, field) {
			t.Fatalf("%s is not in the table in force: %+v", field, table.Entries)
		}
	}
	if watch.published != 1 || watch.refused != 1 || watch.failed != 0 {
		t.Fatalf("want one committed publishing bump and one refused, none failed: %s (%v)", watch, watch.publishingErrs)
	}
}

// bumperFunc is a SchemaBumper from a function.
type bumperFunc func(ctx context.Context, dbID uint64, from, to int64, note cluster.BumpNote) error

func (f bumperFunc) BumpSchema(ctx context.Context, dbID uint64, from, to int64, note cluster.BumpNote) error {
	return f(ctx, dbID, from, to, note)
}

// bug1181World is a hand-built ring for one bucket: the declaration its owner stores, the committed
// schema version, and every bump proposed.
type bug1181World struct {
	decl      machine.Declaration
	committed int64
	bumps     []bug1181Bump
	sleeps    []time.Duration
	// bump answers the n-th bump (1-based); nil commits it.
	bump func(w *bug1181World, n int, proposed bug1181Bump) error
}

type bug1181Bump struct {
	from, to int64
	note     cluster.BumpNote
}

func (w *bug1181World) Read(context.Context, uint64, string) (machine.Declaration, []byte, bool, error) {
	return w.decl, nil, true, nil
}

func (w *bug1181World) BumpSchema(_ context.Context, _ uint64, from, to int64, note cluster.BumpNote) error {
	proposed := bug1181Bump{from: from, to: to, note: note}
	w.bumps = append(w.bumps, proposed)
	if w.bump != nil {
		if err := w.bump(w, len(w.bumps), proposed); err != nil {
			return err
		}
	}
	if from != w.committed {
		return &cluster.Error{Code: cluster.CodeSchemaNotCurrent, Message: "the schema_version moved"}
	}
	w.committed = to
	return nil
}

func (w *bug1181World) config() AlterBucketConfig {
	return AlterBucketConfig{
		Declarations: w, Topology: u39Topology{}, Bumper: w,
		DatabaseName: func(uint64) (string, bool) { return "app", true },
		Committed:    func(uint64) int64 { return w.committed },
		Published:    func(uint64) int64 { return w.committed },
		Sleep: func(_ context.Context, d time.Duration) error {
			w.sleeps = append(w.sleeps, d)
			return nil
		},
	}
}

func bug1181Table(next uint16, names ...string) machine.FieldTable {
	table := machine.FieldTable{NextFieldID: next}
	for i, name := range names {
		table.Entries = append(table.Entries, machine.FieldEntry{ID: uint16(i + 1), Type: "string", Name: name})
	}
	return table
}

// T12: a publishing bump that another change beat, and one that committed, use up none of the 8
// rebuilds: each time the database made progress. The alter outlives 9 refused publishing bumps,
// waits the shortest delay after each, and completes.
func TestPublishingBumpsUseNoRebuild(t *testing.T) {
	const refusals = 9
	world := &bug1181World{committed: 1, decl: machine.Declaration{
		BucketID: 7, Version: 1, State: machine.StateActive, Fields: bug1181Table(2, "Name"),
		Pending: &machine.Pending{Version: 2, Table: bug1181Table(3, "Name", "Email")},
	}}
	world.bump = func(_ *bug1181World, n int, _ bug1181Bump) error {
		if n <= refusals {
			return &cluster.Error{Code: cluster.CodeSchemaNotCurrent, Message: "another change took the version"}
		}
		return nil
	}
	watch := &bug1181Watch{}
	config := world.config()
	config.Sender = bug1181AppliedSender{world: world, table: world.decl.Pending.Table}
	// The statement is the repeat of the dead one, so once the table is in force nothing is left to write.
	table, err := watch.on(NewAlterBucket(config)).Run(context.Background(), 1, "User", u40Add("Email", "string"))
	if err != nil {
		t.Fatalf("the alter ended after %d bumps (%s): %v", len(world.bumps), watch, err)
	}
	if !u40Has(table, "Email") {
		t.Fatalf("the alter answered a table without Email: %+v", table.Entries)
	}
	if watch.refused != refusals || watch.published != 1 {
		t.Fatalf("want %d refused publishing bumps and then one committed: %s", refusals, watch)
	}
	for i, proposed := range world.bumps[:refusals+1] {
		if proposed.from != 1 || proposed.to != 2 {
			t.Fatalf("publishing bump %d went from %d to %d, want 1 to 2", i+1, proposed.from, proposed.to)
		}
	}
	if len(world.sleeps) < refusals+1 {
		t.Fatalf("the alter waited %d times after %d publishing bumps", len(world.sleeps), refusals+1)
	}
	for i, wait := range world.sleeps {
		if wait > alterBackoffBase {
			t.Fatalf("wait %d was %s: a publishing bump was counted as a rebuild, whose delay grows (want at most %s)", i+1, wait, alterBackoffBase)
		}
	}
}

// T12, the committed half: a publishing bump that committed uses up no rebuild either. Nine times
// in a row the bump commits and the alter then meets the next table whose author died; a count of
// rebuilds would end the statement at the eighth.
func TestCommittedPublishingBumpsUseNoRebuild(t *testing.T) {
	const orphans = 10
	table := bug1181Table(3, "Name", "Email")
	world := &bug1181World{committed: 1, decl: machine.Declaration{
		BucketID: 7, Version: 1, State: machine.StateActive, Fields: bug1181Table(2, "Name"),
		Pending: &machine.Pending{Version: 2, Table: table},
	}}
	world.bump = func(w *bug1181World, n int, proposed bug1181Bump) error {
		if n < orphans {
			// Another statement wrote its table over the one this bump puts in force, and died.
			w.decl.Pending = &machine.Pending{Version: proposed.to + 1, Table: table}
		}
		return nil
	}
	watch := &bug1181Watch{}
	config := world.config()
	config.Sender = bug1181AppliedSender{world: world, table: table}
	answered, err := watch.on(NewAlterBucket(config)).Run(context.Background(), 1, "User", u40Add("Email", "string"))
	if err != nil {
		t.Fatalf("the alter ended after %d committed publishing bumps (%s): %v", watch.published, watch, err)
	}
	if !u40Has(answered, "Email") {
		t.Fatalf("the alter answered a table without Email: %+v", answered.Entries)
	}
	if watch.published != orphans || watch.refused != 0 {
		t.Fatalf("want %d committed publishing bumps and none refused: %s", orphans, watch)
	}
	for i, wait := range world.sleeps {
		if wait > alterBackoffBase {
			t.Fatalf("wait %d was %s: a committed publishing bump was counted as a rebuild (want at most %s)", i+1, wait, alterBackoffBase)
		}
	}
}

// bug1181AppliedSender answers every declaration write as applied and stores the pending table the
// statement asked for, the way the owner would.
type bug1181AppliedSender struct {
	world *bug1181World
	table machine.FieldTable
}

func (s bug1181AppliedSender) Write(_ context.Context, req WriteRequest) (WriteAnswer, error) {
	s.world.decl.Pending = &machine.Pending{Version: s.world.committed + 1, Table: s.table}
	req.RewriteSpec.OnBuilt(uint64(s.world.committed))
	return WriteAnswer{Outcome: machine.OutcomeApplied}, nil
}

// T13: the publishing bump carries no note, and it leaves alone what the
// run still owes. Here the run's own bump, which named the id it retired, was refused; the run then
// meets its table still unpublished and publishes it. The ids ride the run's next bump of its own.
func TestAPublishingBumpLeavesTheRunsOwedNoteAlone(t *testing.T) {
	const bucketID, cityID = 7, 2
	dropped := machine.FieldTable{NextFieldID: 3, Entries: bug1181Table(3, "Name").Entries, Retired: []machine.RetiredID{{ID: cityID, Epoch: 1}}}
	world := &bug1181World{committed: 1, decl: machine.Declaration{
		BucketID: bucketID, Version: 1, State: machine.StateActive, Fields: bug1181Table(3, "Name", "City"),
	}}
	world.bump = func(w *bug1181World, n int, _ bug1181Bump) error {
		switch n {
		case 1:
			// The run's own bump: the cluster state moved under it and nothing was published.
			return &cluster.Error{Code: cluster.CodeStateMoved, Message: "the cluster state moved"}
		case 2:
			// The publishing bump commits, and a later alter of the bucket folds the table, so the
			// declaration no longer shows which ids the table retired.
			w.decl = machine.Declaration{BucketID: bucketID, Version: 2, State: machine.StateActive, Fields: dropped}
		}
		return nil
	}
	config := world.config()
	config.Sender = bug1181AppliedSender{world: world, table: dropped}
	watch := &bug1181Watch{}
	if _, err := watch.on(NewAlterBucket(config)).Run(context.Background(), 1, "User", AlterChange{Drop: []string{"City"}}); err != nil {
		t.Fatalf("the alter ended after %d bumps (%s): %v", len(world.bumps), watch, err)
	}
	if len(world.bumps) != 3 || watch.published != 1 {
		t.Fatalf("PRECONDITION NOT REACHED: want the run's refused bump, one publishing bump and the run's next bump, got %d bumps (%s): %+v", len(world.bumps), watch, world.bumps)
	}
	if owed := world.bumps[0].note; owed.BucketID != bucketID || !slices.Equal(owed.Retired, []uint16{cityID}) {
		t.Fatalf("PRECONDITION NOT REACHED: the run's refused bump carried %+v, want the retired id %d", owed, cityID)
	}
	if note := world.bumps[1].note; note.BucketID != 0 || len(note.Retired) != 0 {
		t.Fatalf("the publishing bump carries the note %+v; it must carry none (a statement never deletes data through a bump that only publishes)", note)
	}
	if note := world.bumps[2].note; note.BucketID != bucketID || !slices.Equal(note.Retired, []uint16{cityID}) {
		t.Fatalf("the run's next bump carries %+v, want the retired id %d the refused bump still owed", note, cityID)
	}
}

// bug1181RetireRecords counts the retired-field records this node holds for fieldID.
func bug1181RetireRecords(t *testing.T, node *Node, fieldID uint16) int {
	t.Helper()
	prefix := storage.NodeKey(storage.NSReclaim, []byte{reclaimRetireKind})
	snapshot := node.kv.NewSnapshot()
	defer snapshot.Discard()
	iter := snapshot.NewIterator(storage.IterOptions{Lower: prefix, Upper: storage.PrefixEnd(prefix)})
	defer iter.Close()
	records := 0
	for iter.Seek(prefix); iter.Valid(); iter.Next() {
		if record, err := DecodeRetireKey(iter.Key()); err == nil && record.FieldID == fieldID {
			records++
		}
	}
	if err := iter.Err(); err != nil {
		t.Fatalf("reading the retired-field records: %v", err)
	}
	return records
}

// T5, the record half (the ring half is TestAnOrphanTablePublishedByAnotherAlterDeletesNoValues): the
// alter that publishes a dead statement's drop writes no retired-field record for it, so no sweep is
// queued. The sweep loop is held, so a record that was written would still be there.
func TestAnOrphanTablePublishedByAnotherAlterWritesNoRetireRecord(t *testing.T) {
	r := newU40Rig(t)
	bug1051HoldSweep(t, r.node)
	city := u40ID(t, r.declaration().Fields, "City")
	bug1181Orphaned(t, r, AlterChange{Drop: []string{"City"}})
	table := r.run(u40Add("Nick", "string"))
	if u40Has(table, "City") || !u40Has(table, "Nick") {
		t.Fatalf("want the dead statement's drop of City in force beside Nick: %+v", table.Entries)
	}
	if records := bug1181RetireRecords(t, r.node, city); records != 0 {
		t.Fatalf("the alter that published the dead statement's table left %d retired-field records for City (field id %d): its values would be deleted by a statement that did not ask for it", records, city)
	}
}

const (
	bug1181AlterSaysSo = "An earlier step of this statement already took effect, so its change may be in force now or come in force with the next schema change of this database, a set expire or drop expire included. It is safe to repeat; run 'describe bucket User in " + u30iDB + "' to see what is in force."
	bug1181DropSaysSo  = "An earlier step of this statement already took effect"
)

// bug1181Honest fails when text claims that nothing was written and that an earlier step took effect
// without saying that the statement is safe to repeat.
func bug1181Honest(t *testing.T, text string) {
	t.Helper()
	wroteNothing := strings.Contains(text, "wrote nothing") || strings.Contains(text, "Nothing was changed") || strings.Contains(text, "Nothing was deleted")
	if wroteNothing && strings.Contains(text, "already took effect") && !strings.Contains(text, "safe to repeat") {
		t.Fatalf("the refusal says both that nothing was written and that an earlier step took effect, and not that it is safe to repeat: %s", text)
	}
}

// T8: a refusal after a step of the statement committed says so in the text the client reads, and is
// tagged unknown; one with no committed step carries neither.
func TestARefusalAfterACommittedStepSaysSo(t *testing.T) {
	ctx := context.Background()
	text := func(err error) string { return ringWriteRefusalOf(atWriteBoundary(err)).Message }
	outcome := func(err error) string { return ringWriteRefusalOf(atWriteBoundary(err)).WriteOutcome }

	t.Run("after a committed table write", func(t *testing.T) {
		r := newU40Rig(t)
		config := r.node.alterer.cfg
		config.Sender = r.sender
		config.Bumper = &outcomeBumper{inner: config.Bumper, failFrom: 1, err: notApplied(unavailableRefusal())}
		_, err := NewAlterBucket(config).Run(ctx, r.dbID, "User", u40Add("Email", "string"))
		if err == nil || r.declaration().Pending == nil {
			t.Fatalf("PRECONDITION NOT REACHED: the alter returned %v with pending table %+v", err, r.declaration().Pending)
		}
		if !strings.Contains(text(err), bug1181AlterSaysSo) || outcome(err) != WriteUnknown {
			t.Fatalf("a refusal after the table write committed reads (write_outcome %q): %s", outcome(err), text(err))
		}
		// The bump's own text is the cause a log shows; a client reads the coded refusal and the sentence.
		if !strings.Contains(err.Error(), "it may still come in force with the next schema change of this database") {
			t.Fatalf("the bump's failure does not say that the written table may still come in force: %v", err)
		}
		bug1181Honest(t, text(err))
	})
	t.Run("after a committed publishing bump", func(t *testing.T) {
		r := newU40Rig(t)
		bug1181Orphaned(t, r, u40Add("Email", "string"))
		config := r.node.alterer.cfg
		config.Sender = &outcomeSender{inner: nodeSender{node: r.node}, script: heldAt(0)}
		watch := &bug1181Watch{}
		_, err := watch.on(NewAlterBucket(config)).Run(ctx, r.dbID, "User", u40Add("Nick", "string"))
		if err == nil || watch.published != 1 {
			t.Fatalf("PRECONDITION NOT REACHED: the alter returned %v after %s", err, watch)
		}
		if !strings.Contains(text(err), "Nothing was changed") {
			t.Fatalf("PRECONDITION NOT REACHED: the refusal is not the held declaration write's: %s", text(err))
		}
		if !strings.Contains(text(err), bug1181AlterSaysSo) || outcome(err) != WriteUnknown {
			t.Fatalf("a refusal after a publishing bump committed reads (write_outcome %q): %s", outcome(err), text(err))
		}
		bug1181Honest(t, text(err))
	})
	t.Run("with no committed step", func(t *testing.T) {
		r := newU40Rig(t)
		config := r.node.alterer.cfg
		config.Sender = &outcomeSender{inner: nodeSender{node: r.node}, script: heldAt(0)}
		_, err := NewAlterBucket(config).Run(ctx, r.dbID, "User", u40Add("Nick", "string"))
		if err == nil {
			t.Fatal("PRECONDITION NOT REACHED: the held declaration write was not refused")
		}
		if strings.Contains(text(err), "already took effect") || outcome(err) != WriteNotApplied {
			t.Fatalf("a refusal of a statement that wrote nothing reads (write_outcome %q): %s", outcome(err), text(err))
		}
	})
	t.Run("a drop after its marker committed", func(t *testing.T) {
		r := newU40Rig(t)
		config := r.node.dropper.cfg
		config.Sender = &outcomeSender{inner: nodeSender{node: r.node}, script: heldAt(1)}
		err := NewDropBucket(config).Run(ctx, r.dbID, "User")
		if err == nil || !strings.Contains(text(err), "Nothing was deleted") {
			t.Fatalf("PRECONDITION NOT REACHED: the drop's second step was not refused as held: %v", err)
		}
		if !strings.Contains(text(err), bug1181DropSaysSo) || !strings.Contains(text(err), "safe to repeat") || outcome(err) != WriteUnknown {
			t.Fatalf("a drop's refusal after its marker committed reads (write_outcome %q): %s", outcome(err), text(err))
		}
		bug1181Honest(t, text(err))
	})
	t.Run("a drop with no committed step", func(t *testing.T) {
		r := newU40Rig(t)
		config := r.node.dropper.cfg
		config.Sender = &outcomeSender{inner: nodeSender{node: r.node}, script: heldAt(0)}
		err := NewDropBucket(config).Run(ctx, r.dbID, "User")
		if err == nil {
			t.Fatal("PRECONDITION NOT REACHED: the held marker write was not refused")
		}
		if strings.Contains(text(err), "already took effect") || outcome(err) != WriteNotApplied {
			t.Fatalf("a refusal of a drop that wrote nothing reads (write_outcome %q): %s", outcome(err), text(err))
		}
	})
}
