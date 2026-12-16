package wire_test

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/cluster/wire"
)

// bug1181DefaultSeeds are the seeds every run makes. 12, 16, 18, 26 and 33 lost an acknowledged field
// on the commit before the fix (29 of seeds 1 to 300 did; BUG-1181 records the rates). 7 and 8 were
// reported red with only the guard in alterRun.rewrite reverted; re-run on the merged head with that
// guard removed, seeds 1 to 60 all passed (the coordinator's publish step in alterRun.attempt covers
// what the guard backstops), so no seed is red on a guard-only revert. A seed fixes the choices, not
// the schedule: the range run HOARDDB_BUG1181_SEEDS=1-300 against the pre-fix commit is the proof.
var bug1181DefaultSeeds = []uint64{7, 8, 12, 16, 18, 26, 33}

// bug1181Seeds reads HOARDDB_BUG1181_SEEDS: "1-150" for a range, "7,38,112" for a list. Unset, it is
// bug1181DefaultSeeds.
func bug1181Seeds(t *testing.T) []uint64 {
	t.Helper()
	spec := os.Getenv("HOARDDB_BUG1181_SEEDS")
	if spec == "" {
		return bug1181DefaultSeeds
	}
	var seeds []uint64
	for _, part := range strings.Split(spec, ",") {
		low, high, ranged := strings.Cut(part, "-")
		first, err := strconv.ParseUint(low, 10, 64)
		if err != nil {
			t.Fatalf("HOARDDB_BUG1181_SEEDS=%q: %v", spec, err)
		}
		last := first
		if ranged {
			if last, err = strconv.ParseUint(high, 10, 64); err != nil {
				t.Fatalf("HOARDDB_BUG1181_SEEDS=%q: %v", spec, err)
			}
		}
		for seed := first; seed <= last; seed++ {
			seeds = append(seeds, seed)
		}
	}
	return seeds
}

// T2, the invariant test: no acknowledged field is ever lost, whatever overlaps. Four coordinators
// add and drop fields of one bucket through random members with 0 to 8 ms between statements, while
// the apply of random members, the declaration's owner included, is held for random windows and
// random statements die between their table write and their bump.
//
// One run proves little: before the fix 29 of the seeds 1 to 300 lost a field, and a seed fixes the
// choices, not the schedule. HOARDDB_BUG1181_SEEDS=1-300 runs the range those rates were measured over.
func TestBug1181RandomOverlappingAltersKeepEveryAcknowledgedField(t *testing.T) {
	for _, seed := range bug1181Seeds(t) {
		t.Run(fmt.Sprintf("seed-%d", seed), func(t *testing.T) { bug1181RandomOverlap(t, seed) })
	}
}

// bug1181Statement is one alter of the random run and how it ended.
type bug1181Statement struct {
	field string
	drop  bool
	dies  bool
	node  string
	err   error
}

func bug1181RandomOverlap(t *testing.T, seed uint64) {
	const coordinators, statements = 4, 8
	rig := newBug1180Rig(t)
	c, ctx := rig.c, context.Background()
	members := c.IDs()
	for _, id := range members {
		c.Node(id).SetAlterSeamsForTest(wire.AlterSeams{BeforeBump: bug1181DieBeforeBump})
	}

	// Random hold windows on random members, one at a time (a member is held once).
	stop, holderDone := make(chan struct{}), make(chan struct{})
	holds := 0
	go func() {
		defer close(holderDone)
		rng := rand.New(rand.NewPCG(seed, 0x1181))
		for {
			select {
			case <-stop:
				return
			case <-time.After(time.Duration(rng.IntN(12000)) * time.Microsecond):
			}
			release := c.HoldApply(members[rng.IntN(len(members))])
			holds++
			select {
			case <-stop:
			case <-time.After(time.Duration(rng.IntN(40000)) * time.Microsecond):
			}
			release()
		}
	}()

	var wg sync.WaitGroup
	ran := make([][]bug1181Statement, coordinators)
	for g := range coordinators {
		wg.Add(1)
		go func() {
			defer wg.Done()
			rng := rand.New(rand.NewPCG(seed, uint64(g+1)))
			var mine []string
			for i := range statements {
				time.Sleep(time.Duration(rng.IntN(8000)) * time.Microsecond) // the overlap under test is this jitter
				statement := bug1181Statement{field: fmt.Sprintf("F%dx%dq", g, i), node: members[rng.IntN(len(members))], dies: rng.IntN(100) < 12}
				change := bug1181Add(statement.field)
				if len(mine) > 0 && rng.IntN(100) < 25 {
					at := rng.IntN(len(mine))
					statement.field, statement.drop = mine[at], true
					mine = slices.Delete(mine, at, at+1)
					change = wire.AlterChange{Drop: []string{statement.field}}
				}
				attempt, cancel := context.WithTimeout(ctx, 30*time.Second)
				if statement.dies {
					attempt = context.WithValue(attempt, bug1181Dying{}, true)
				}
				_, statement.err = c.Node(statement.node).AlterBucket(attempt, bug1180DB, rig.bucket, change)
				cancel()
				if statement.err == nil && !statement.drop {
					mine = append(mine, statement.field)
				}
				ran[g] = append(ran[g], statement)
			}
		}()
	}
	wg.Wait()
	close(stop)
	<-holderDone
	c.AwaitConverged(60 * time.Second)
	c.AwaitLeases(60 * time.Second)

	// What must hold: an acknowledged add that no statement tried to drop is declared on every
	// member; an acknowledged drop is not. A drop that was refused, or that died, may still take effect later
	// (spec 3.3), so its field is not asked either way.
	acked, refused, died := 0, 0, 0
	want, gone, dropAsked := map[string]bool{}, map[string]bool{}, map[string]bool{}
	for _, statements := range ran {
		for _, statement := range statements {
			switch {
			case statement.err == nil:
				acked++
			case errors.Is(statement.err, errBug1181Died):
				died++
			default:
				refused++
			}
			if statement.drop {
				dropAsked[statement.field] = true
				gone[statement.field] = statement.err == nil
			} else if statement.err == nil {
				want[statement.field] = true
			}
		}
	}
	// A member publishes a bump a moment after it applied it, so each member is given time to serve
	// the table the cluster committed; what is still missing then is lost.
	var lost, undropped []string
	for deadline := time.Now().Add(20 * time.Second); ; time.Sleep(5 * time.Millisecond) {
		lost, undropped = nil, nil
		ids := map[string]uint16{}
		for _, id := range members {
			table, err := c.Node(id).TableForTest(ctx, bug1180DB, rig.bucket)
			if err != nil {
				t.Fatalf("seed %d: reading the table %s serves: %v", seed, id, err)
			}
			named := map[uint16]string{}
			for _, entry := range table.Entries {
				if other, taken := named[entry.ID]; taken {
					t.Fatalf("seed %d: on %s fields %q and %q share field id %d: %+v", seed, id, other, entry.Name, entry.ID, table.Entries)
				}
				named[entry.ID] = entry.Name
				if known, seen := ids[entry.Name]; seen && known != entry.ID {
					t.Fatalf("seed %d: field %q has id %d on %s and id %d on another member", seed, entry.Name, entry.ID, id, known)
				}
				ids[entry.Name] = entry.ID
			}
			for field := range want {
				if !dropAsked[field] && bug1181ID(table, field) == 0 && !slices.Contains(lost, field) {
					lost = append(lost, field)
				}
			}
			for field, dropped := range gone {
				if dropped && bug1181ID(table, field) != 0 && !slices.Contains(undropped, field) {
					undropped = append(undropped, field)
				}
			}
		}
		if len(lost)+len(undropped) == 0 || time.Now().After(deadline) {
			break
		}
	}
	slices.Sort(lost)
	slices.Sort(undropped)
	t.Logf("seed %d: %d acknowledged, %d refused, %d died before their bump, %d hold windows; lost %v, not dropped %v", seed, acked, refused, died, holds, lost, undropped)
	if acked < coordinators {
		t.Fatalf("seed %d: PRECONDITION NOT REACHED: only %d of %d statements were acknowledged", seed, acked, coordinators*statements)
	}
	if len(lost) > 0 || len(undropped) > 0 {
		for g, statements := range ran {
			for i, statement := range statements {
				t.Logf("coordinator %d statement %d: drop=%v dies=%v field %s through %s: %v", g, i, statement.drop, statement.dies, statement.field, statement.node, statement.err)
			}
		}
		decl, committed := bug1181Stored(t, rig, rig.leader)
		t.Logf("stored at the owner %s (leader's committed schema_version %d): version %d fields %+v pending %+v", rig.owner, committed, decl.Version, decl.Fields.Entries, decl.Pending)
		for _, id := range members {
			table, _ := c.Node(id).TableForTest(ctx, bug1180DB, rig.bucket)
			t.Logf("%s at schema_version %d serves %+v", id, c.Node(id).State().Databases[0].SchemaVersion, table.Entries)
		}
		t.Fatalf("seed %d: acknowledged adds missing from the table in force: %v; acknowledged drops still declared: %v", seed, lost, undropped)
	}

	// A value written under each acknowledged field is read back under its own name.
	doc := bson.D{{Key: "_id_", Value: "every-field"}, {Key: "name", Value: "n"}}
	for field := range want {
		if !dropAsked[field] {
			doc = append(doc, bson.E{Key: field, Value: "value of " + field})
		}
	}
	bug1180Retry(t, c, "storing a value under every acknowledged field", func() error {
		_, err := rig.leader.Upsert(ctx, bug1180DB, rig.bucket, doc)
		return err
	})
	// A read right after the run can meet a lapsed majority round on a loaded host; it is not a stored loss.
	var stored wire.Document
	bug1180Retry(t, c, "reading the document back", func() (err error) {
		stored, err = c.Node(rig.coordinator).Get(ctx, bug1180DB, rig.bucket, "every-field")
		return err
	})
	for _, element := range doc[2:] {
		got, err := bson.Raw(stored.Body).LookupErr(element.Key)
		if err != nil || got.StringValue() != element.Value {
			t.Fatalf("seed %d: field %q was written %q and reads back %v (%v): %s", seed, element.Key, element.Value, got, err, bson.Raw(stored.Body))
		}
	}

	// No table is stuck: one more alter through each member succeeds.
	for i, id := range members {
		attempt, cancel := context.WithTimeout(ctx, 30*time.Second)
		err := rig.addField(attempt, c.Node(id), fmt.Sprintf("After%dq", i))
		cancel()
		if err != nil {
			t.Fatalf("seed %d: after the run an alter through %s was refused: %v", seed, id, err)
		}
	}
}

// T3, the natural race: two alters of one bucket through different members with nothing injected,
// 0 to 6 ms apart, the window BUG-1180's own test leaves out with its 7 ms floor. On the commit
// before the fix it lost an acknowledged field in 8 of 150 iterations on 16 cores and in 2 of 150
// on 2 CPUs (GOMAXPROCS=2); with the fix, in none.
func TestRv1180NaturalRace(t *testing.T) {
	rig := newBug1180Rig(t)
	c, ctx := rig.c, context.Background()
	owner := c.Node(rig.owner)
	iterations := 150
	if testing.Short() {
		iterations = 20
	}
	rng := rand.New(rand.NewPCG(1180, 1180))
	losses, bothAcked := 0, 0
	for i := range iterations {
		c.AwaitConverged(20 * time.Second)
		first, second := fmt.Sprintf("Em%04dq", i), fmt.Sprintf("Ph%04dq", i)
		delay := time.Duration(rng.IntN(6000)) * time.Microsecond
		var wg sync.WaitGroup
		var firstErr, secondErr error
		wg.Add(2)
		go func() {
			defer wg.Done()
			attempt, cancel := context.WithTimeout(ctx, 30*time.Second)
			defer cancel()
			firstErr = rig.addField(attempt, rig.leader, first)
		}()
		go func() {
			defer wg.Done()
			time.Sleep(delay) // the overlap under test is this delay
			attempt, cancel := context.WithTimeout(ctx, 30*time.Second)
			defer cancel()
			secondErr = rig.addField(attempt, owner, second)
		}()
		wg.Wait()
		c.AwaitConverged(20 * time.Second)
		_, entries := rig.declaration(t)
		hasFirst, hasSecond := bug1180PairHolds(entries, first), bug1180PairHolds(entries, second)
		if firstErr == nil && secondErr == nil {
			bothAcked++
		}
		if (firstErr == nil && !hasFirst) || (secondErr == nil && !hasSecond) {
			losses++
			t.Logf("LOSS iteration %d, delay %s: first err=%v stored=%v; second err=%v stored=%v", i, delay, firstErr, hasFirst, secondErr, hasSecond)
		}
	}
	t.Logf("%d iterations, %d with both alters acknowledged, %d with an acknowledged field missing", iterations, bothAcked, losses)
	if losses > 0 {
		t.Fatalf("an acknowledged alter's field is missing in %d of %d iterations with no injected hold", losses, iterations)
	}
}
