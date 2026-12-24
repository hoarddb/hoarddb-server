package wire

import (
	"context"
	"errors"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
	"github.com/hoarddb/hoarddb-server/store"
)

// u50Reader is the keyed read of a declaration that vouches: it serves the declarations of a
// u38Reader, counts which read each caller made (sub-kind 1 through ReadDeclaration, sub-kind 4
// through ReadVouched) and answers a vouched read at the version it is told to have published.
type u50Reader struct {
	inner        *u38Reader
	plainReads   atomic.Int64
	vouchedReads atomic.Int64
	askedAt      atomic.Int64
	published    atomic.Int64
}

func (r *u50Reader) put(t *testing.T, name string, decl machine.Declaration) {
	r.inner.put(t, name, decl)
}

func (r *u50Reader) ReadDeclaration(ctx context.Context, owner cluster.Member, read DeclarationRead) (map[uint16][]byte, bool, error) {
	r.plainReads.Add(1)
	return r.inner.ReadDeclaration(ctx, owner, read)
}

func (r *u50Reader) ReadBucketName(ctx context.Context, owner cluster.Member, read DeclarationRead) (string, bool, error) {
	return r.inner.ReadBucketName(ctx, owner, read)
}

func (r *u50Reader) ReadVouched(ctx context.Context, owner cluster.Member, read DeclarationRead, asked int64) (VouchedRead, error) {
	r.vouchedReads.Add(1)
	r.askedAt.Store(asked)
	vouched := r.published.Load()
	if vouched < asked {
		return VouchedRead{Vouched: vouched}, nil
	}
	stored, found, err := r.inner.ReadDeclaration(ctx, owner, read)
	return VouchedRead{Stored: stored, Found: found, Vouched: vouched}, err
}

// u50NewRig is u38NewRig with a vouching reader whose owner has published version 1, and a level the
// test sets: vouching says whether the cluster carries the vouched read.
func u50NewRig(t *testing.T) (*u38Rig, *u50Reader, *atomic.Bool) {
	t.Helper()
	rig := u38NewRig(t, machine.CacheConfig{})
	reader := &u50Reader{inner: rig.reader}
	reader.published.Store(1)
	var vouching atomic.Bool
	config := rig.fetcher.cfg
	config.Reader = reader
	config.Vouching = vouching.Load
	rig.fetcher = NewFetcher(config)
	return rig, reader, &vouching
}

func u50ShortWait(t *testing.T, wait time.Duration) {
	t.Helper()
	previous := vouchWait
	vouchWait = wait
	t.Cleanup(func() { vouchWait = previous })
}

// TestAMemberBelowLevel8SendsSubKind1AndNoVouch (BUG-1050, gate): below the level the cluster carries
// the vouched read the asker sends sub-kind 1 and stores the entry as it always did; at the level it
// sends sub-kind 4 with the version it needs.
func TestAMemberBelowLevel8SendsSubKind1AndNoVouch(t *testing.T) {
	rig, reader, vouching := u50NewRig(t)
	reader.put(t, "users", u38Decl(10, 1, machine.StateActive))
	ctx := context.Background()

	if _, err := rig.fetcher.Lookup(ctx, testDB, "users", 1); err != nil {
		t.Fatalf("a lookup below the level: %v", err)
	}
	if got := reader.vouchedReads.Load(); got != 0 {
		t.Fatalf("a member below the level sent %d vouched reads, want 0: an owner of an older build refuses sub-kind 4", got)
	}
	if got := rig.fetcher.Stats().Entries; got != 1 {
		t.Fatalf("the read of the old form left %d cached entries, want 1", got)
	}

	vouching.Store(true)
	rig.published.Store(2)
	reader.published.Store(2)
	if _, err := rig.fetcher.Lookup(ctx, testDB, "users", 2); err != nil {
		t.Fatalf("a lookup at the level: %v", err)
	}
	if got, asked := reader.vouchedReads.Load(), reader.askedAt.Load(); got != 1 || asked != 2 {
		t.Fatalf("at the level the asker sent %d vouched reads asking %d, want 1 asking 2", got, asked)
	}
}

// TestTheFirstVouchedReadForgetsTheCache (BUG-1050, gate): no hook tells a Fetcher the cluster crossed
// the level, so the first vouched read drops what the old form cached, and a flight still running from
// before it stores nothing. The level is read after the flight is registered.
func TestTheFirstVouchedReadForgetsTheCache(t *testing.T) {
	rig, reader, vouching := u50NewRig(t)
	reader.put(t, "old", u38Decl(10, 1, machine.StateActive))
	reader.put(t, "new", u38Decl(11, 1, machine.StateActive))
	ctx := context.Background()
	if _, err := rig.fetcher.Lookup(ctx, testDB, "old", 1); err != nil {
		t.Fatal(err)
	}
	if got := rig.fetcher.Stats().Entries; got != 1 {
		t.Fatalf("setup: %d cached entries, want 1", got)
	}

	vouching.Store(true)
	if _, err := rig.fetcher.Lookup(ctx, testDB, "new", 1); err != nil {
		t.Fatal(err)
	}
	if got := rig.fetcher.Stats().Entries; got != 1 {
		t.Fatalf("after the first vouched read the cache holds %d entries, want only the vouched one: the entry read in the old form was kept", got)
	}
	if _, err := rig.fetcher.Lookup(ctx, testDB, "new", 1); err != nil {
		t.Fatal(err)
	}
	if _, err := rig.fetcher.Lookup(ctx, testDB, "old", 1); err != nil {
		t.Fatal(err)
	}
	if got := rig.fetcher.Stats().Entries; got != 2 {
		t.Fatalf("a second vouched read forgot the cache again: %d entries, want 2", got)
	}
}

// TestTheLevelIsReadAfterTheFlightIsRegistered (BUG-1050, gate): a flight registered before the first
// vouched read is marked forgotten by it, which only works for a flight that is already visible when its
// own level is read.
func TestTheLevelIsReadAfterTheFlightIsRegistered(t *testing.T) {
	rig, reader, _ := u50NewRig(t)
	reader.put(t, "users", u38Decl(10, 1, machine.StateActive))
	config := rig.fetcher.cfg
	var fetcher *Fetcher
	var flightsAtLevelRead []int
	config.Vouching = func() bool {
		fetcher.mu.Lock()
		defer fetcher.mu.Unlock()
		flightsAtLevelRead = append(flightsAtLevelRead, len(fetcher.flights))
		return true
	}
	fetcher = NewFetcher(config)
	if _, err := fetcher.Lookup(context.Background(), testDB, "users", 1); err != nil {
		t.Fatal(err)
	}
	for _, flights := range flightsAtLevelRead {
		if flights != 1 {
			t.Fatalf("the level was read with %d flights registered, want the lookup's own flight (1); every read: %v", flights, flightsAtLevelRead)
		}
	}
	if len(flightsAtLevelRead) == 0 {
		t.Fatal("the level was never read")
	}
}

// TestAnOwnerBehindTheAskerRefusesAfterVouchWait: the leader asks again until the owner has published
// the asked version; past vouchWait the lookup is refused, nothing is cached, and the refusal is the
// retryable DECL_UNAVAILABLE that names the owner.
func TestAnOwnerBehindTheAskerRefusesAfterVouchWait(t *testing.T) {
	u50ShortWait(t, 40*time.Millisecond)
	rig, reader, vouching := u50NewRig(t)
	vouching.Store(true)
	reader.put(t, "users", u38Decl(10, 1, machine.StateActive))
	rig.published.Store(2)

	_, err := rig.fetcher.Lookup(context.Background(), testDB, "users", 2)
	if !errors.Is(err, ErrDeclUnavailable) || errors.Is(err, ErrBucketNotFound) {
		t.Fatalf("a lookup at 2 from an owner at 1: %v, want DECL_UNAVAILABLE and not NOT_FOUND", err)
	}
	var coded *codedLookupError
	if refusal := codedLookup(err); !errors.As(refusal, &coded) || coded.refusal.Code != cluster.CodeDeclUnavailable {
		t.Fatalf("the refusal is %#v, want code DECL_UNAVAILABLE", refusal)
	}
	if got := rig.fetcher.Stats(); got.Entries != 0 || got.Unvouched < 2 {
		t.Fatalf("stats %+v: want no cached entry and the owner asked again at least once (Unvouched >= 2)", got)
	}
}

// TestALeaderAsksAgainUntilTheOwnerHasPublished: the owner publishes while the leader waits, and the
// entry it stores is vouched.
func TestALeaderAsksAgainUntilTheOwnerHasPublished(t *testing.T) {
	u50ShortWait(t, 5*time.Second)
	rig, reader, vouching := u50NewRig(t)
	vouching.Store(true)
	reader.put(t, "users", u38Decl(10, 1, machine.StateActive))
	rig.published.Store(2)
	done := make(chan error, 1)
	go func() {
		_, err := rig.fetcher.Lookup(context.Background(), testDB, "users", 2)
		done <- err
	}()
	deadline := time.Now().Add(5 * time.Second)
	for rig.fetcher.Stats().Unvouched == 0 {
		if time.Now().After(deadline) {
			t.Fatal("the leader never asked the owner behind it")
		}
		runtime.Gosched()
	}
	reader.published.Store(2)
	if err := <-done; err != nil {
		t.Fatalf("the lookup after the owner published 2: %v", err)
	}
	if got := rig.fetcher.Stats().Entries; got != 1 {
		t.Fatalf("%d cached entries after a vouched read, want 1", got)
	}
}

// TestEveryCallerOfTheDeclarationReadSendsTheRightSubKind (BUG-1050): Fetcher.fetch, behind Lookup, is the
// only read whose result is stored and the only one that sends sub-kind 4. Read (alter's rewrite and
// drop's marker, inside the pair's lock), ReadOnce (the apply) and the local read of a replay send sub-kind
// 1, or an alter would wait on its own lock and a one-shot read would store an entry no vouch covers.
func TestEveryCallerOfTheDeclarationReadSendsTheRightSubKind(t *testing.T) {
	rig, reader, vouching := u50NewRig(t)
	vouching.Store(true)
	reader.put(t, "users", u38Decl(10, 1, machine.StateActive))
	ctx := context.Background()

	if _, err := rig.fetcher.Lookup(ctx, testDB, "users", 1); err != nil {
		t.Fatal(err)
	}
	if plain, vouched := reader.plainReads.Load(), reader.vouchedReads.Load(); plain != 0 || vouched != 1 {
		t.Fatalf("Lookup made %d plain reads and %d vouched reads, want 0 and 1", plain, vouched)
	}

	callers := []struct {
		name string
		read func() error
	}{
		{"Read", func() error { _, _, _, err := rig.fetcher.Read(ctx, testDB, "users"); return err }},
		{"ReadOnce", func() error {
			_, err := NewCacheSchema(rig.fetcher).ReadOnce(ctx, testDB, 10)
			return err
		}},
		{"readInPair", func() error {
			enc, _ := store.EncodeComponent("users")
			placed, err := rig.fetcher.placement(testDB, enc)
			if err != nil {
				return err
			}
			_, held, err := rig.fetcher.readInPair(ctx, pairReadRequest{db: testDB, bucketID: 10, slot: placed.Slot, local: reader, self: cluster.Member{ID: "n1"}})
			if !held {
				return errors.New("the declaration did not live in the slot the test named")
			}
			return err
		}},
	}
	for _, caller := range callers {
		plainBefore, vouchedBefore := reader.plainReads.Load(), reader.vouchedReads.Load()
		if err := caller.read(); err != nil {
			t.Fatalf("%s: %v", caller.name, err)
		}
		if plain, vouched := reader.plainReads.Load()-plainBefore, reader.vouchedReads.Load()-vouchedBefore; plain != 1 || vouched != 0 {
			t.Fatalf("%s made %d plain reads and %d vouched reads, want 1 and 0", caller.name, plain, vouched)
		}
	}
}
