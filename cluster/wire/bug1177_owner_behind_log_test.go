package wire

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// bug1177PairStates are the ways a declaration owner's pair is not proven current while its store holds
// a document: each one can leave a table of the pair's log out of the store (BUG-1177).
var bug1177PairStates = []struct {
	name string
	set  func(*cluster.Pair)
}{
	{"a failed apply to replay", func(p *cluster.Pair) { p.Flags |= flagReplayNeeded }},
	{"a deferred boot replay", func(p *cluster.Pair) { p.Flags |= flagBootReplay }},
	{"a log tail not replayed since the restart", func(p *cluster.Pair) { p.Flags &^= flagReplayed }},
	{"a previous owner not proved stopped", func(p *cluster.Pair) { p.Flags &^= flagStopProved }},
}

// setPairState applies set to the declaration's pair and returns the function that puts the flags back.
func (o *vouchOwner) setPairState(set func(*cluster.Pair)) (restore func()) {
	var before uint8
	o.node.pairs.With(o.slot, o.dbID, func(p *cluster.Pair) {
		before = p.Flags
		set(p)
	})
	restore = func() { o.node.pairs.With(o.slot, o.dbID, func(p *cluster.Pair) { p.Flags = before }) }
	o.t.Cleanup(restore)
	return restore
}

// TestADeclarationOwnerBehindItsLogDoesNotVouchForItsStore (BUG-1177): an owner whose declaration pair is
// not proven current holds a document, but the document may lack a table its log holds. A vouched read
// at its own published version must be refused, never answered with the document and the version
// (which the asker caches as current until the next schema change). The plain stored read, which the
// pair's own replay uses, still answers.
// [BREAK: drop the unproven check in LocalDeclarationReader.ReadVouched]
func TestADeclarationOwnerBehindItsLogDoesNotVouchForItsStore(t *testing.T) {
	for _, state := range bug1177PairStates {
		t.Run(state.name, func(t *testing.T) {
			owner := newVouchOwner(t)
			published := owner.published()
			if current := owner.serve(true, published); current.err != nil || !current.found || current.vouched != published {
				t.Fatalf("PRECONDITION: a current owner answered found %v vouched %d err %v, want the document at %d", current.found, current.vouched, current.err, published)
			}
			restore := owner.setPairState(state.set)

			behind := owner.serve(true, published)
			var refusal *cluster.Error
			if !errors.As(behind.err, &refusal) || refusal.Code != cluster.CodeUnavailable {
				t.Fatalf("a vouched read from an owner with %s answered found %v vouched %d err %v, want UNAVAILABLE and no vouch for its store",
					state.name, behind.found, behind.vouched, behind.err)
			}
			if plain := owner.serve(false, 0); plain.err != nil || !plain.found {
				t.Fatalf("the plain stored read (the replay's) from an owner with %s: found %v err %v, want the document", state.name, plain.found, plain.err)
			}

			restore()
			if again := owner.serve(true, published); again.err != nil || !again.found || again.vouched != published {
				t.Fatalf("once current again the owner answered found %v vouched %d err %v, want the document at %d", again.found, again.vouched, again.err, published)
			}
		})
	}
}

// namedOwner swaps the slot table this node routes by for one whose only member is another node, so
// the table it has applied no longer names it the owner of any slot, and returns the put-back.
func (o *vouchOwner) namedOwner(other string) (restore func()) {
	topology := o.node.topology
	before := topology.view.Load()
	state := topology.source.State()
	state.Members = []cluster.Member{{ID: other, State: cluster.MemberActive}}
	swapped := *before
	swapped.table = cluster.BuildTable(state)
	topology.view.Store(&swapped)
	restore = func() { topology.view.Store(before) }
	o.t.Cleanup(restore)
	return restore
}

// TestAVouchedReadIsRefusedByANodeTheAppliedTableDoesNotNameOwner (BUG-1177): a node whose
// applied slot table names another node the owner of the slot holds pair flags that say nothing about
// what the real owner acknowledged, so it must not vouch for its store; named the owner again it does.
// [BREAK: Node.ownsSlot returns true]
func TestAVouchedReadIsRefusedByANodeTheAppliedTableDoesNotNameOwner(t *testing.T) {
	owner := newVouchOwner(t)
	published := owner.published()
	if current := owner.serve(true, published); current.err != nil || !current.found || current.vouched != published {
		t.Fatalf("PRECONDITION: the owner answered found %v vouched %d err %v, want the document at %d", current.found, current.vouched, current.err, published)
	}

	restore := owner.namedOwner("another-node")
	refused := owner.serve(true, published)
	var refusal *cluster.Error
	if !errors.As(refused.err, &refusal) || refusal.Code != cluster.CodeUnavailable ||
		!strings.Contains(refusal.Message, ownerNotCurrentPhrase) || !strings.Contains(refusal.Message, "does not name it the slot's owner") {
		t.Fatalf("a vouched read at a node the table names no owner answered found %v vouched %d err %v, want UNAVAILABLE with %q and the epoch cause",
			refused.found, refused.vouched, refused.err, ownerNotCurrentPhrase)
	}

	restore()
	if again := owner.serve(true, published); again.err != nil || !again.found || again.vouched != published {
		t.Fatalf("named the owner again it answered found %v vouched %d err %v, want the document at %d", again.found, again.vouched, again.err, published)
	}
}

// TestALookupFromAnOwnerWhosePairIsNotCurrentCachesNothing (BUG-1177): the asker, here the owner itself,
// does not cache a declaration its owner will not vouch for. It asks again while it may wait (vouchWait),
// then returns the owner's refusal (a retryable UNAVAILABLE carrying the owner's text, wrapping
// ErrDeclUnavailable), and the cache holds nothing for the bucket.
// [BREAK: return the refusal at once in Fetcher.fetchVouched; drop the unproven check]
func TestALookupFromAnOwnerWhosePairIsNotCurrentCachesNothing(t *testing.T) {
	// The wait is long against the 2 to 16 ms polls, so a loaded host that stalls a few polls still
	// records the two the assertion below needs; the test ends when the wait does.
	u50ShortWait(t, 400*time.Millisecond)
	owner := newVouchOwner(t)
	owner.node.fetcher.Forget(owner.dbID)
	cachedBefore := owner.node.DeclCacheEntriesForTest()
	unvouchedBefore := owner.node.fetcher.Stats().Unvouched
	owner.setPairState(bug1177PairStates[0].set)

	_, err := owner.node.TableForTest(context.Background(), u30iDB, "User")
	var refusal *cluster.Error
	if !errors.Is(err, ErrDeclUnavailable) || !errors.As(err, &refusal) || refusal.Code != cluster.CodeUnavailable ||
		!strings.Contains(refusal.Message, ownerNotCurrentPhrase) {
		t.Fatalf("a lookup of User while its declaration pair has a failed apply to replay: %v, want the owner's UNAVAILABLE carrying %q", err, ownerNotCurrentPhrase)
	}
	if got := owner.node.DeclCacheEntriesForTest(); got != cachedBefore {
		t.Fatalf("%d cached declarations after the refused lookup, want %d (nothing cached)", got, cachedBefore)
	}
	if asked := owner.node.fetcher.Stats().Unvouched - unvouchedBefore; asked < 2 {
		t.Fatalf("the owner was asked again %d times, want at least 2 within vouchWait", asked)
	}
}

// TestALookupWaitsOutAnOwnerPairThatBecomesCurrent (BUG-1177): a pair that becomes current while the
// lookup waits is read then, and that read is cached.
// [BREAK: return the refusal at once in Fetcher.fetchVouched]
func TestALookupWaitsOutAnOwnerPairThatBecomesCurrent(t *testing.T) {
	u50ShortWait(t, 10*time.Second)
	owner := newVouchOwner(t)
	owner.node.fetcher.Forget(owner.dbID)
	unvouchedBefore := owner.node.fetcher.Stats().Unvouched
	restore := owner.setPairState(bug1177PairStates[1].set)

	done := make(chan error, 1)
	go func() {
		_, err := owner.node.TableForTest(context.Background(), u30iDB, "User")
		done <- err
	}()
	deadline := time.Now().Add(vouchOwnerLimit)
	for owner.node.fetcher.Stats().Unvouched == unvouchedBefore {
		select {
		case err := <-done:
			t.Fatalf("the lookup ended (%v) before the pair was current, want it to wait", err)
		case <-time.After(time.Millisecond):
		}
		if time.Now().After(deadline) {
			t.Fatal("the lookup never asked the owner again")
		}
	}
	restore()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("the lookup after the pair became current: %v", err)
		}
	case <-time.After(vouchOwnerLimit):
		t.Fatal("the lookup did not end after the pair became current")
	}
	if got := owner.node.DeclCacheEntriesForTest(); got == 0 {
		t.Fatal("no cached declaration after a vouched read, want User's")
	}
}
