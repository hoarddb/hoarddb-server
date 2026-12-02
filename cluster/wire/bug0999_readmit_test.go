package wire

import (
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// BUG-0999 (second case): the owner re-admitted a request once when only the database's
// schema_version had moved, so a second alter or drop of another bucket a moment later was
// the refusal, worded as if the request's own bucket had changed. The owner re-admits up
// to machine.MaxReAdmissions times while the bucket's own declaration is unchanged, and the
// request that spends them all is told what happened.

// TestAWriteIsReAdmittedThroughSeveralBumpsOfOtherBuckets: a bump of another bucket lands
// before the under-lock evaluation, and a second one after the re-admission that followed.
func TestAWriteIsReAdmittedThroughSeveralBumpsOfOtherBuckets(t *testing.T) {
	fx := newFixture(t)
	// View 1 is the admission, view 2 the evaluation under the pair lock, view 3 the read of
	// the refetched version, view 4 the evaluation under the lock again.
	fx.schema.beforeView = func(n int, s *fakeSchema) {
		if n == 2 || n == 4 {
			s.published++ // the database moved, this bucket's table did not
		}
	}
	answer, err := fx.write(testSlot, "p1")
	if err != nil {
		t.Fatalf("a write that met two bumps of other buckets was refused: %v", err)
	}
	if answer.Pos.Seq != 1 || fx.schema.refetchCount() != 2 || len(fx.logged()) != 1 {
		t.Fatalf("position %s, %d refetches, %d log entries, want 1:1 after two re-admissions and one entry", answer.Pos, fx.schema.refetchCount(), len(fx.logged()))
	}
}

// TestAWriteThatSpendsItsReAdmissionsIsToldTheDatabaseKeptMoving: every evaluation finds
// another bump. The write is refused after the bound, takes no position, and the text names
// the cause and the retry instead of blaming the bucket's own table.
func TestAWriteThatSpendsItsReAdmissionsIsToldTheDatabaseKeptMoving(t *testing.T) {
	fx := newFixture(t)
	fx.topo.dbRow.Name, fx.schema.name = "app", "users"
	fx.schema.beforeView = func(n int, s *fakeSchema) {
		if n >= 2 {
			s.published++
		}
	}
	_, err := fx.write(testSlot, "p1")
	if err == nil || codeOf(t, err) != cluster.CodeSchemaNotCurrent {
		t.Fatalf("err = %v, want SCHEMA_NOT_CURRENT once the re-admissions are spent", err)
	}
	if got := fx.schema.refetchCount(); got != 4 {
		t.Fatalf("%d refetches, want 4: the bound on re-admissions", got)
	}
	if len(fx.logged()) != 0 || fx.pairs.Snapshot(testSlot, testDB).AppendedSeq != 0 {
		t.Fatal("the refused write took a position or reached the log")
	}
	text := err.Error()
	for _, want := range []string{
		"app.users",
		"other buckets of database \"app\" were altered or dropped",
		"users itself did not change",
		"safe to send the same request again",
		"'describe bucket users in app'",
	} {
		if !strings.Contains(text, want) {
			t.Fatalf("the refusal lacks %q: %s", want, text)
		}
	}
	for _, banned := range []string{"retrying will not help", "own table moved", "was dropped", "<"} {
		if strings.Contains(text, banned) {
			t.Fatalf("the refusal contains %q: %s", banned, text)
		}
	}
}

// TestAReadIsReAdmittedThroughSeveralBumpsOfOtherBuckets: the read's first re-admission is
// followed by another bump of another bucket, and the read is still served.
func TestAReadIsReAdmittedThroughSeveralBumpsOfOtherBuckets(t *testing.T) {
	world := newU36World(t)
	world.fx.mustWrite(world.slot, "p1")
	world.fx.schema.published++
	bumpedAgain := false
	world.fx.schema.beforeView = func(_ int, s *fakeSchema) {
		if s.refetches == 1 && !bumpedAgain {
			bumpedAgain = true
			s.published++
		}
	}
	if _, err := world.get("p1"); err != nil {
		t.Fatalf("a read that met two bumps of other buckets was refused: %v", err)
	}
	if got := world.fx.schema.refetchCount(); got != 2 {
		t.Fatalf("%d refetches, want 2", got)
	}
}
