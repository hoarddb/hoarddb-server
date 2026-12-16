package wire_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
)

// BUG-1181. The invariant: no acknowledged field is ever lost, whatever overlaps. The owner of a
// declaration never replaces a pending table that is not published where it stands, and a coordinator
// that meets such a table publishes it with a bump of its own and builds on it. Each test asserts its
// precondition first (PRECONDITION NOT REACHED).

// bug1181Dying marks the context of a statement whose coordinator dies between its table write and
// its bump.
type bug1181Dying struct{}

var errBug1181Died = errors.New("the coordinator died before its bump")

// bug1181DieBeforeBump is the BeforeBump seam that ends the marked statements.
func bug1181DieBeforeBump(ctx context.Context) error {
	if ctx.Value(bug1181Dying{}) != nil {
		return errBug1181Died
	}
	return nil
}

// bug1181Bumps counts what a node's alters did: the owner's moved answers they met, and their bumps.
type bug1181Bumps struct {
	mu sync.Mutex
	// moved is the number of rebuilds: attempts the owner answered with "the declaration moved".
	moved int
	// published, refused and failed are the publishing bumps that committed, that another change
	// beat, and that ended in any other error; own is every other bump.
	published, refused, failed, own int
}

func (b *bug1181Bumps) seams() wire.AlterSeams {
	return wire.AlterSeams{
		BeforeBump: bug1181DieBeforeBump,
		OnMoved: func() {
			b.mu.Lock()
			b.moved++
			b.mu.Unlock()
		},
		OnBump: func(publishing bool, err error) {
			b.mu.Lock()
			defer b.mu.Unlock()
			var refusal *cluster.Error
			switch {
			case !publishing:
				b.own++
			case err == nil:
				b.published++
			case errors.As(err, &refusal) && (refusal.Code == cluster.CodeSchemaNotCurrent || refusal.Code == cluster.CodeStateMoved):
				b.refused++
			default:
				b.failed++
			}
		},
	}
}

func (b *bug1181Bumps) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return fmt.Sprintf("rebuilds %d; publishing bumps: %d committed, %d refused, %d failed; other bumps %d", b.moved, b.published, b.refused, b.failed, b.own)
}

func bug1181Add(field string) wire.AlterChange {
	return wire.AlterChange{Add: []wire.FieldEntry{{Name: field, Type: "string"}}}
}

// bug1181Stored is the declaration the owner stores and the schema version node has committed.
func bug1181Stored(t *testing.T, rig bug1180Rig, node *wire.Node) (machine.Declaration, int64) {
	t.Helper()
	decl, committed, err := node.DeclarationForTest(context.Background(), bug1180DB, rig.bucket)
	if err != nil {
		t.Fatalf("reading the declaration of %s: %v", rig.bucket, err)
	}
	return decl, committed
}

// bug1181InForce is the field table in force for the bucket, as the leader sees it.
func bug1181InForce(t *testing.T, rig bug1180Rig) machine.FieldTable {
	t.Helper()
	decl, committed := bug1181Stored(t, rig, rig.leader)
	table, _ := machine.EffectiveTable(decl, committed)
	return table
}

// bug1181ID is the id table gives field name, 0 when it does not declare it.
func bug1181ID(table machine.FieldTable, name string) uint16 {
	for _, entry := range table.Entries {
		if entry.Name == name {
			return entry.ID
		}
	}
	return 0
}

// bug1181Orphan runs change through author and ends it between its table write and its bump, so the
// bucket is left with a pending table that no bump has published.
func bug1181Orphan(t *testing.T, rig bug1180Rig, author *wire.Node, change wire.AlterChange) machine.Declaration {
	t.Helper()
	rig.c.AwaitConverged(20 * time.Second)
	author.SetAlterSeamsForTest(wire.AlterSeams{BeforeBump: bug1181DieBeforeBump})
	dying := context.WithValue(context.Background(), bug1181Dying{}, true)
	if _, err := author.AlterBucket(dying, bug1180DB, rig.bucket, change); !errors.Is(err, errBug1181Died) {
		t.Fatalf("PRECONDITION NOT REACHED: the statement that was to die before its bump returned %v", err)
	}
	author.SetAlterSeamsForTest(wire.AlterSeams{})
	decl, committed := bug1181Stored(t, rig, rig.leader)
	if decl.Pending == nil || decl.Pending.Version <= committed {
		t.Fatalf("PRECONDITION NOT REACHED: the dead statement left no unpublished pending table (pending %+v, committed schema_version %d)", decl.Pending, committed)
	}
	return decl
}

// bug1181ValueHolders lists the members whose stored pair of document id holds word.
func bug1181ValueHolders(t *testing.T, rig bug1180Rig, id, word string) []string {
	t.Helper()
	slot, err := wire.PlacementOf(bug1180DB, rig.bucket, id)
	if err != nil {
		t.Fatal(err)
	}
	var holders []string
	for _, member := range rig.c.IDs() {
		_, entries, err := rig.c.Node(member).PairDump(slot, rig.dbID)
		if err != nil {
			t.Fatalf("reading slot %d on %s: %v", slot, member, err)
		}
		if bug1180PairHolds(entries, word) {
			holders = append(holders, member)
		}
	}
	return holders
}

// bug1181StaleOwner is T1's rig: the owner's apply is held from the moment its wait for the cluster's
// state returned, a first alter (Email) is then acknowledged through the leader, and only then does
// the owner's section of the second alter (Phone) run.
type bug1181StaleOwner struct {
	bug1180Rig
	mu         sync.Mutex
	release    func()
	firstErr   error
	ownerAt    int64
	clusterAt  int64
	entered    atomic.Bool
	firstAcked atomic.Bool
}

// arm sets the owner's seam. releaseOnMoved makes the coordinator named second let the owner's apply
// go the first time the owner answers moved.
func (s *bug1181StaleOwner) arm(t *testing.T, second string, releaseOnMoved bool) {
	c := s.c
	owner := c.Node(s.owner)
	seams := wire.AlterSeams{AfterStateWait: func() {
		if !s.entered.CompareAndSwap(false, true) {
			return
		}
		release := c.HoldApply(s.owner)
		s.mu.Lock()
		s.release = release
		s.mu.Unlock()
		var last error
		for deadline := time.Now().Add(60 * time.Second); time.Now().Before(deadline); {
			if last = s.addField(context.Background(), s.leader, "Email"); last == nil {
				break
			}
			c.AwaitLeases(30 * time.Second)
		}
		s.mu.Lock()
		s.firstErr = last
		s.ownerAt, s.clusterAt = owner.State().Databases[0].SchemaVersion, s.leader.State().Databases[0].SchemaVersion
		s.mu.Unlock()
		s.firstAcked.Store(last == nil)
	}}
	onMoved := func() {
		if releaseOnMoved {
			s.let()
		}
	}
	if second == s.owner {
		seams.OnMoved = onMoved
	} else {
		c.Node(second).SetAlterSeamsForTest(wire.AlterSeams{OnMoved: onMoved})
	}
	owner.SetAlterSeamsForTest(seams)
	// Registered after the ring's own cleanup, so it runs first: a held node cannot close.
	t.Cleanup(s.let)
}

func (s *bug1181StaleOwner) let() {
	s.mu.Lock()
	release := s.release
	s.mu.Unlock()
	if release != nil {
		release()
	}
}

// reached fails unless the first alter was acknowledged while the owner had not applied its bump.
func (s *bug1181StaleOwner) reached(t *testing.T) {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.entered.Load() || !s.firstAcked.Load() {
		t.Fatalf("PRECONDITION NOT REACHED: the owner's seam ran %v and the first alter was acknowledged %v (%v)", s.entered.Load(), s.firstAcked.Load(), s.firstErr)
	}
	if s.ownerAt >= s.clusterAt {
		t.Fatalf("PRECONDITION NOT REACHED: the owner is at schema_version %d and the cluster at %d, so the owner was not behind", s.ownerAt, s.clusterAt)
	}
}

// T1 and T11 (window 1, deterministic): the first alter's bump commits after the owner's wait and
// before its section. The owner has not applied it, so on its own view the first alter's table is
// "not published", and before the fix it replaced that table with one built without Email.
func TestBug1181BumpCommittedAfterTheOwnersWait(t *testing.T) {
	t.Run("the owner stays behind: the second alter is refused and writes nothing", func(t *testing.T) {
		stale := &bug1181StaleOwner{bug1180Rig: newBug1180Rig(t)}
		stale.arm(t, stale.owner, false)
		attempt, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer cancel()
		err := stale.addField(attempt, stale.c.Node(stale.owner), "Phone")
		stale.reached(t)
		_, entries := stale.declaration(t)
		t.Logf("the second alter, asked of the owner while its apply is held: %v", err)
		if !bug1180PairHolds(entries, "Email") {
			t.Fatalf("Email was acknowledged and is missing from the declaration %s stores: the owner replaced a table it had not seen published", stale.owner)
		}
		if bug1180PairHolds(entries, "Phone") {
			t.Fatalf("Phone was stored by an owner that had not applied the bump before it")
		}
		if err == nil {
			t.Fatalf("the second alter was acknowledged by an owner whose apply is still held")
		}
	})
	for name, second := range map[string]func(bug1180Rig) string{
		"the owner catches up: both fields are stored":                           func(rig bug1180Rig) string { return rig.owner },
		"forwarded (T11): the second alter is dialled at a member not the owner": func(rig bug1180Rig) string { return rig.coordinator },
	} {
		t.Run(name, func(t *testing.T) {
			stale := &bug1181StaleOwner{bug1180Rig: newBug1180Rig(t)}
			dialled := second(stale.bug1180Rig)
			stale.arm(t, dialled, true)
			attempt, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer cancel()
			err := stale.addField(attempt, stale.c.Node(dialled), "Phone")
			stale.reached(t)
			stale.let()
			stale.c.AwaitConverged(30 * time.Second)
			table := bug1181InForce(t, stale.bug1180Rig)
			email, phone := bug1181ID(table, "Email"), bug1181ID(table, "Phone")
			t.Logf("the second alter, dialled at %s (owner %s): %v; in force Email id %d, Phone id %d", dialled, stale.owner, err, email, phone)
			if email == 0 {
				t.Fatalf("Email was acknowledged and is not in the table in force: %+v", table.Entries)
			}
			if err != nil {
				t.Fatalf("the second alter was refused although the owner caught up: %v", err)
			}
			if phone == 0 || phone == email {
				t.Fatalf("Phone has id %d and Email id %d: each acknowledged field keeps an id of its own (%+v)", phone, email, table.Entries)
			}
		})
	}
}

// T4: a statement dies between its table write and its bump. The next alter of the bucket, through
// another member, puts that table in force with one bump of its own and builds on it.
func TestAnAlterPublishesATableWhoseAuthorDied(t *testing.T) {
	rig := newBug1180Rig(t)
	bug1181Orphan(t, rig, rig.leader, bug1181Add("Email"))
	bumps := &bug1181Bumps{}
	second := rig.c.Node(rig.coordinator)
	second.SetAlterSeamsForTest(bumps.seams())
	attempt, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	err := rig.addField(attempt, second, "Phone")
	rig.c.AwaitConverged(30 * time.Second)
	table := bug1181InForce(t, rig)
	t.Logf("the alter after the dead one: %v; %s; in force %+v", err, bumps, table.Entries)
	if err != nil {
		t.Fatalf("the alter that met a dead statement's table was refused: %v", err)
	}
	if bug1181ID(table, "Email") == 0 || bug1181ID(table, "Phone") == 0 {
		t.Fatalf("the table in force lacks a change (Email id %d, Phone id %d): the dead statement's table was replaced, not published", bug1181ID(table, "Email"), bug1181ID(table, "Phone"))
	}
	if bumps.published != 1 || bumps.refused != 0 || bumps.failed != 0 {
		t.Fatalf("want exactly one publishing bump, committed: %s", bumps)
	}
	if bumps.moved != 0 {
		t.Fatalf("the alter rebuilt %d times; publishing the table first needs none", bumps.moved)
	}
}

// bug1181WithValues adds field Note to the bucket and stores one document whose Note holds word.
func bug1181WithValues(t *testing.T, rig bug1180Rig, id, word string) {
	t.Helper()
	ctx := context.Background()
	bug1180Retry(t, rig.c, "adding Note", func() error { return rig.addField(ctx, rig.leader, "Note") })
	rig.c.AwaitConverged(20 * time.Second)
	bug1180Retry(t, rig.c, "storing a Note", func() error {
		_, err := rig.leader.Insert(ctx, bug1180DB, rig.bucket, bson.D{{Key: "_id_", Value: id}, {Key: "name", Value: "n"}, {Key: "Note", Value: word}})
		return err
	})
	if holders := bug1181ValueHolders(t, rig, id, word); len(holders) == 0 {
		t.Fatalf("PRECONDITION NOT REACHED: no member stores the value %q", word)
	}
}

// bug1181SweepRan drops a second field that has a value and waits until every member deleted it, so
// a retired-ids note committed before this call has had its sweep.
func bug1181SweepRan(t *testing.T, rig bug1180Rig) {
	t.Helper()
	ctx := context.Background()
	const id, word = "sentinel-doc", "sentinelvalue1181"
	bug1180Retry(t, rig.c, "adding the sentinel field", func() error { return rig.addField(ctx, rig.leader, "Sentinel") })
	rig.c.AwaitConverged(20 * time.Second)
	bug1180Retry(t, rig.c, "storing the sentinel", func() error {
		_, err := rig.leader.Upsert(ctx, bug1180DB, rig.bucket, bson.D{{Key: "_id_", Value: id}, {Key: "name", Value: "n"}, {Key: "Sentinel", Value: word}})
		return err
	})
	bug1180Retry(t, rig.c, "dropping the sentinel field", func() error {
		_, err := rig.leader.AlterBucket(ctx, bug1180DB, rig.bucket, wire.AlterChange{Drop: []string{"Sentinel"}})
		return err
	})
	rig.c.Await("every member to sweep the sentinel field", 60*time.Second, func() bool {
		return len(bug1181ValueHolders(t, rig, id, word)) == 0
	})
}

// T5: a statement the user saw fail never deletes data through someone
// else's alter. The dead statement dropped Note. Another alter puts that table in force, so Note is
// gone from the table, and Note's stored values stay on every member that held them.
func TestAnOrphanTablePublishedByAnotherAlterDeletesNoValues(t *testing.T) {
	const id, word = "note-doc", "orphanvalue1181"
	drop := wire.AlterChange{Drop: []string{"Note"}}
	t.Run("published and built on by an alter that adds a field", func(t *testing.T) {
		rig := newBug1180Rig(t)
		ctx := context.Background()
		bug1181WithValues(t, rig, id, word)
		before := bug1181ValueHolders(t, rig, id, word)
		bug1181Orphan(t, rig, rig.leader, drop)
		if err := rig.addField(ctx, rig.c.Node(rig.coordinator), "Phone"); err != nil {
			t.Fatalf("the alter after the dead one: %v", err)
		}
		rig.c.AwaitConverged(30 * time.Second)
		table := bug1181InForce(t, rig)
		if bug1181ID(table, "Note") != 0 || bug1181ID(table, "Phone") == 0 {
			t.Fatalf("the dead statement's drop of Note is not in force beside Phone: %+v", table.Entries)
		}
		bug1181SweepRan(t, rig)
		if after := bug1181ValueHolders(t, rig, id, word); fmt.Sprint(after) != fmt.Sprint(before) {
			t.Fatalf("Note's values were stored on %v and are now on %v: another statement's alter deleted the values of a drop the user saw fail", before, after)
		}
		// The repeat is acknowledged. Its table was already folded by the alter above, so its values
		// wait for RetireSweep.RerunOnReady (spec 3.3, second case); the next sub-test is the repeat
		// that deletes them.
		if _, err := rig.leader.AlterBucket(ctx, bug1180DB, rig.bucket, drop); err != nil {
			t.Fatalf("the repeat of the dead statement: %v", err)
		}
	})
	t.Run("published by an alter that changes nothing; the repeat then deletes the values", func(t *testing.T) {
		rig := newBug1180Rig(t)
		ctx := context.Background()
		bug1181WithValues(t, rig, id, word)
		before := bug1181ValueHolders(t, rig, id, word)
		bug1181Orphan(t, rig, rig.leader, drop)
		// "name" is declared a string already: this alter changes nothing and only publishes.
		if err := rig.addField(ctx, rig.c.Node(rig.coordinator), "name"); err != nil {
			t.Fatalf("the alter after the dead one: %v", err)
		}
		rig.c.AwaitConverged(30 * time.Second)
		if table := bug1181InForce(t, rig); bug1181ID(table, "Note") != 0 {
			t.Fatalf("the dead statement's drop of Note is not in force: %+v", table.Entries)
		}
		if after := bug1181ValueHolders(t, rig, id, word); fmt.Sprint(after) != fmt.Sprint(before) {
			t.Fatalf("Note's values were stored on %v and are now on %v before the user repeated the drop", before, after)
		}
		if _, err := rig.leader.AlterBucket(ctx, bug1180DB, rig.bucket, drop); err != nil {
			t.Fatalf("the repeat of the dead statement: %v", err)
		}
		rig.c.Await("the repeat of the drop to delete Note's values on every member", 60*time.Second, func() bool {
			return len(bug1181ValueHolders(t, rig, id, word)) == 0
		})
	})
}

// T5b (spec 3.3, first case): the author is alive. Its table is put in force by another alter's
// publishing bump, its own bump is refused, and it still announces the ids it retired, so the dropped
// field's values are deleted on every member.
func TestALiveAuthorStillAnnouncesItsRetiredIds(t *testing.T) {
	const id, word = "note-doc", "livevalue1181"
	rig := newBug1180Rig(t)
	ctx := context.Background()
	bug1181WithValues(t, rig, id, word)
	rig.c.AwaitConverged(20 * time.Second)
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	rig.leader.SetAlterSeamsForTest(wire.AlterSeams{BeforeBump: func(ctx context.Context) error {
		if ctx.Value(bug1181Dying{}) == nil {
			return nil
		}
		once.Do(func() { close(entered) })
		<-release
		return nil
	}})
	let := sync.OnceFunc(func() { close(release) })
	t.Cleanup(let)
	authorDone := make(chan error, 1)
	go func() {
		_, err := rig.leader.AlterBucket(context.WithValue(ctx, bug1181Dying{}, true), bug1180DB, rig.bucket, wire.AlterChange{Drop: []string{"Note"}})
		authorDone <- err
	}()
	select {
	case <-entered:
	case err := <-authorDone:
		t.Fatalf("PRECONDITION NOT REACHED: the author ended before its bump: %v", err)
	case <-time.After(bug1180Bound):
		t.Fatal("PRECONDITION NOT REACHED: the author never reached its bump")
	}
	if err := rig.addField(ctx, rig.c.Node(rig.coordinator), "Phone"); err != nil {
		t.Fatalf("the alter that met the live author's table: %v", err)
	}
	let()
	select {
	case err := <-authorDone:
		if err != nil {
			t.Fatalf("the author was refused after another alter published its table: %v", err)
		}
	case <-time.After(bug1180Bound):
		t.Fatal("the author never returned")
	}
	rig.c.AwaitConverged(30 * time.Second)
	if table := bug1181InForce(t, rig); bug1181ID(table, "Note") != 0 || bug1181ID(table, "Phone") == 0 {
		t.Fatalf("want Note dropped and Phone declared: %+v", table.Entries)
	}
	rig.c.Await("every member to delete the values of the field the author dropped", 60*time.Second, func() bool {
		return len(bug1181ValueHolders(t, rig, id, word)) == 0
	})
}

// bug1181LaterEffect is the sentence a refusal carries once an earlier step of its statement took effect.
const bug1181LaterEffect = "An earlier step of this statement already took effect"

// T8, harness leg: an alter commits a publishing bump and its own declaration write is then refused
// by an owner that is behind. The refusal says "This attempt wrote nothing", which is true of the
// attempt and not of the statement, so it also says what the statement did.
func TestARefusalAfterACommittedPublishingBumpSaysSo(t *testing.T) {
	rig := newBug1180Rig(t)
	bug1181Orphan(t, rig, rig.leader, bug1181Add("Email"))
	bumps := &bug1181Bumps{}
	second := rig.c.Node(rig.coordinator)
	second.SetAlterSeamsForTest(bumps.seams())
	release := rig.c.HoldApply(rig.owner)
	t.Cleanup(release)
	attempt, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	err := rig.addField(attempt, second, "Phone")
	t.Logf("the alter whose owner cannot apply the publishing bump: %v; %s", err, bumps)
	if err == nil {
		t.Fatal("the alter was acknowledged although the owner's apply is held below the bump that publishes the dead statement's table")
	}
	if bumps.published != 1 {
		t.Fatalf("PRECONDITION NOT REACHED: the alter committed %d publishing bumps before it was refused (%s)", bumps.published, bumps)
	}
	if !strings.Contains(err.Error(), bug1181LaterEffect) || !strings.Contains(err.Error(), "safe to repeat") {
		t.Fatalf("a refusal after a committed publishing bump does not say that an earlier step took effect and that it is safe to repeat: %v", err)
	}
	if word := wire.OutcomeOfForTest(err); word != wire.WriteUnknown {
		t.Fatalf("the refusal is tagged %q after a committed step, want %q", word, wire.WriteUnknown)
	}
}

// T9 (pin, spec 3.5): the drop marker is deliberately outside the rule. A dropping bucket never
// serves again and its sweep deletes by bucket id, so a dead alter's table must not block the drop.
func TestADropIsNotBlockedByAnOrphanedPendingTable(t *testing.T) {
	const id, word = "kept-doc", "dropvalue1181"
	rig := newBug1180Rig(t)
	ctx := context.Background()
	bug1180Retry(t, rig.c, "storing a document", func() error {
		_, err := rig.leader.Insert(ctx, bug1180DB, rig.bucket, bson.D{{Key: "_id_", Value: id}, {Key: "name", Value: word}})
		return err
	})
	bug1181Orphan(t, rig, rig.leader, bug1181Add("Email"))
	// bug1180Bound, not a tighter figure: a drop and its sweep each took over 60 s once under -race with
	// the host loaded, and a drop that really is blocked never ends, so a longer bound still fails it.
	attempt, cancel := context.WithTimeout(ctx, bug1180Bound)
	defer cancel()
	if err := rig.c.Node(rig.coordinator).DropBucket(attempt, bug1180DB, rig.bucket); err != nil {
		t.Fatalf("drop bucket over an unpublished pending table: %v", err)
	}
	rig.c.Await("every member to delete the dropped bucket's documents", bug1180Bound, func() bool {
		return len(bug1181ValueHolders(t, rig, id, word)) == 0
	})
	if _, _, err := rig.leader.DeclarationForTest(ctx, bug1180DB, rig.bucket); err == nil {
		t.Fatal("the dropped bucket still has a declaration")
	}
}
