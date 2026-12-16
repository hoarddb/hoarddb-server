package wire

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/store"
)

// BUG-1063 residual: a DDL declaration read waited on the hold once. A restart hold that re-opened
// between the release and the re-check refused the create. The read now waits again, within one budget.

// bug1063Gate is a fake gate: its cause shows for the first `shown` calls to miss, clears, shows
// once more after the first release (the re-opened hold), and then clears for good.
type bug1063Gate struct {
	cause    string
	releases atomic.Int32
	reopened atomic.Bool
}

func (g *bug1063Gate) miss(uint16, uint64) *cluster.Error {
	if g.cause == "" {
		return nil
	}
	if g.releases.Load() == 0 || (g.releases.Load() == 1 && !g.reopened.Swap(true)) {
		return &cluster.Error{Code: cluster.CodeUnavailable, Message: "B cannot yet say whether a bucket document exists: " + g.cause}
	}
	return nil
}

func (g *bug1063Gate) wait(context.Context, uint16, uint64) error {
	g.releases.Add(1)
	return nil
}

func bug1063Decls(t *testing.T, gate *bug1063Gate) (networkDeclarations, DeclarationRead) {
	t.Helper()
	encoded, err := store.EncodeComponent("Ghost")
	if err != nil {
		t.Fatal(err)
	}
	return networkDeclarations{self: "B", local: NewLocalDeclarationReader(newFixture(t).kv, "B", ""), miss: gate.miss, wait: gate.wait},
		DeclarationRead{DBID: testDB, DBName: "db", Slot: 1, EncodedID: encoded, WaitOnHold: true}
}

// TestADdlReadWaitsAgainWhenTheRestartHoldReopensAfterARelease: the cause reappears once after the
// first release; the read must answer a clean miss once it clears. Before the fix it was refused.
func TestADdlReadWaitsAgainWhenTheRestartHoldReopensAfterARelease(t *testing.T) {
	gate := &bug1063Gate{cause: restartHoldCause}
	decls, read := bug1063Decls(t, gate)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, found, err := decls.ReadDeclaration(ctx, cluster.Member{ID: "B"}, read); err != nil || found {
		t.Fatalf("a hold that reopened once refused the read: found %v, err %v; want a clean miss", found, err)
	}
	if got := gate.releases.Load(); got != 2 {
		t.Fatalf("waited %d times, want 2", got)
	}
}

// TestADdlReadRefusesPromptlyForCausesAHoldDoesNotEnd: a boot-replay cause that survives a release is
// refused at once, not after the budget; so is a read that did not ask to wait.
func TestADdlReadRefusesPromptlyForCausesAHoldDoesNotEnd(t *testing.T) {
	for _, cause := range []string{bootReplayHoldCause, restartUndecidedPrefix + "it has not applied its own log yet"} {
		always := func(uint16, uint64) *cluster.Error {
			return &cluster.Error{Code: cluster.CodeUnavailable, Message: "B cannot yet say: " + cause}
		}
		gate := &bug1063Gate{}
		decls, read := bug1063Decls(t, gate)
		decls.miss = always
		began := time.Now()
		_, _, err := decls.ReadDeclaration(context.Background(), cluster.Member{ID: "B"}, read)
		var refusal *cluster.Error
		if !errors.As(err, &refusal) || !strings.Contains(refusal.Message, cause) {
			t.Fatalf("cause %q: err %v, want the refusal", cause, err)
		}
		if took := time.Since(began); took > time.Second {
			t.Fatalf("cause %q refused after %s, want promptly", cause, took)
		}
	}
}

// TestADdlReadWithAHoldThatNeverEndsRefusesAfterTheBudget: the read does not loop past its context.
func TestADdlReadWithAHoldThatNeverEndsRefusesAfterTheBudget(t *testing.T) {
	gate := &bug1063Gate{}
	decls, read := bug1063Decls(t, gate)
	decls.miss = func(uint16, uint64) *cluster.Error {
		return &cluster.Error{Code: cluster.CodeUnavailable, Message: "B cannot yet say: " + restartHoldCause}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	_, _, err := decls.ReadDeclaration(ctx, cluster.Member{ID: "B"}, read)
	var refusal *cluster.Error
	if !errors.As(err, &refusal) {
		t.Fatalf("err %v, want the refusal after the budget", err)
	}
	if n := gate.releases.Load(); n > 40 {
		t.Fatalf("%d waits in 150 ms: the loop spins", n)
	}
}
