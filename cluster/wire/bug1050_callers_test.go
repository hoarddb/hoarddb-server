package wire

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/storage"
)

// u50BehindMember makes the node's own Fetcher a member one bump ahead of its owner: the cache holds the
// declaration of User read at the owner's version, and the member's published version is then moved above
// the owner's, so the entry is stale and every read of it must be vouched by an owner that is behind.
func u50BehindMember(t *testing.T, r *u40Rig) (bucketID uint64) {
	t.Helper()
	ownerAt := r.node.topology.Published(r.dbID)
	var memberAt atomic.Int64
	memberAt.Store(ownerAt)
	config := r.node.fetcher.cfg
	config.Published = func(uint64) int64 { return memberAt.Load() }
	member := NewFetcher(config)
	r.node.fetcher, r.node.schema = member, NewCacheSchema(member)
	entry, err := member.Lookup(context.Background(), r.dbID, "User", ownerAt)
	if err != nil {
		t.Fatalf("filling the member's cache: %v", err)
	}
	memberAt.Store(ownerAt + 1)
	return entry.Decl.BucketID
}

// TestExpiryTableGivesUpAtSchemaFetchWait (BUG-1050): the expiry sweep judges an entry by the declaration
// in force, and reads a stale one again. With the owner behind, the vouched read waits for the owner, but
// the sweep's own context ends it at schemaFetchWait, not vouchWait, and the entry waits for the next sweep
// as a failed read does today.
func TestExpiryTableGivesUpAtSchemaFetchWait(t *testing.T) {
	u50ShortWait(t, 20*time.Second)
	r := newU40Rig(t)
	bucketID := u50BehindMember(t, r)

	started := time.Now()
	_, known := r.node.expiryTable(storage.ExpiryEntry{DBID: r.dbID, BucketID: bucketID}, lookOutside)
	elapsed := time.Since(started)
	if known {
		t.Fatal("the sweep judged an entry by a declaration an owner behind it had not vouched for")
	}
	if elapsed < schemaFetchWait/2 || elapsed > schemaFetchWait*10 {
		t.Fatalf("the sweep gave up after %v, want about schemaFetchWait (%v) and far below vouchWait (%v)", elapsed, schemaFetchWait, vouchWait)
	}
}

// TestPlanCurrentRefusesDeclUnavailableWhenTheOwnerIsBehind (BUG-1050): a scan whose filter names a
// field the declaration lacks catches the node up and reads the declaration again; an owner still behind
// that read is a DECL_UNAVAILABLE, which the driver retries, not a refusal about the filter.
func TestPlanCurrentRefusesDeclUnavailableWhenTheOwnerIsBehind(t *testing.T) {
	u50ShortWait(t, 30*time.Millisecond)
	r := newU40Rig(t)
	bucketID := u50BehindMember(t, r)
	filter, err := bson.Marshal(bson.D{{Key: "Newq", Value: "x"}})
	if err != nil {
		t.Fatal(err)
	}
	scanner := NewSlotScanner(SlotScannerConfig{
		Topology: r.node.fetcher.cfg.Topology, Schema: r.node.schema,
		CatchUp: func(context.Context, uint64, string, string) error { return nil },
	})
	_, err = scanner.planCurrent(context.Background(), scanPlanRequest{db: r.dbID, bucketID: bucketID, filter: filter, epoch: scanner.cfg.Topology.Committed()})
	var refusal *cluster.Error
	if !errors.As(err, &refusal) || refusal.Code != cluster.CodeDeclUnavailable {
		t.Fatalf("a scan read of a declaration from an owner behind: %v, want DECL_UNAVAILABLE", err)
	}
	if !strings.Contains(refusal.Message, "has applied schema version") {
		t.Fatalf("the refusal does not say the owner is behind: %s", refusal.Message)
	}
}

// u50LockProbe fails the test when a declaration read is made while any pair of the node is locked: a
// lookup that waits for an owner under a pair lock deadlocks against a bump's pass, which takes the pair
// locks one at a time, or against the declaration's own pair, which PairSet.With does not re-enter. The
// test is single-threaded, so a lock held when a read arrives is held by the caller.
type u50LockProbe struct {
	DeclarationReader
	node *Node
	t    *testing.T
	seen atomic.Int64
}

func (p *u50LockProbe) check() {
	p.seen.Add(1)
	p.node.pairs.Held(func(slot uint16, db uint64) {
		free := make(chan struct{})
		go func() {
			p.node.pairs.With(slot, db, func(*cluster.Pair) {})
			close(free)
		}()
		select {
		case <-free:
		case <-time.After(3 * time.Second):
			// The goroutine above ends when the caller, which is waiting here, releases the pair.
			p.t.Errorf("a declaration read was made while pair (slot %d, database %d) was locked", slot, db)
		}
	})
}

func (p *u50LockProbe) ReadDeclaration(ctx context.Context, owner cluster.Member, read DeclarationRead) (map[uint16][]byte, bool, error) {
	p.check()
	return p.DeclarationReader.ReadDeclaration(ctx, owner, read)
}

func (p *u50LockProbe) ReadVouched(ctx context.Context, owner cluster.Member, read DeclarationRead, asked int64) (VouchedRead, error) {
	p.check()
	return p.DeclarationReader.(VouchedDeclarationReader).ReadVouched(ctx, owner, read, asked)
}

// TestNoLookupCallerRunsUnderAPairLock (BUG-1050): the client verbs that look a declaration up (21
// Node.bucket sites are untraced) are run against a cold cache, and none of their declaration reads is
// made under a pair lock. This is a sample of the verbs, not a proof for every site.
func TestNoLookupCallerRunsUnderAPairLock(t *testing.T) {
	r := newU40Rig(t)
	probe := &u50LockProbe{DeclarationReader: r.node.fetcher.cfg.Reader, node: r.node, t: t}
	config := r.node.fetcher.cfg
	config.Reader = probe
	r.node.fetcher = NewFetcher(config)
	r.node.schema = NewCacheSchema(r.node.fetcher)
	ctx := context.Background()

	verbs := []struct {
		name string
		run  func() error
	}{
		{"insert", func() error { return r.insertUser("u1") }},
		{"get", func() error { _, err := r.node.Get(ctx, u30iDB, "User", "u1"); return err }},
		{"list", func() error { _, err := r.node.List(ctx, u30iDB, "User", nil, 10); return err }},
		{"alter", func() error { _, err := r.alter.Run(ctx, r.dbID, "User", u40Add("Email", "string")); return err }},
		{"insert after the alter", func() error { return r.insertUser("u2") }},
		{"delete", func() error { return r.node.Delete(ctx, u30iDB, "User", "u2") }},
	}
	for _, verb := range verbs {
		r.node.fetcher.Forget(r.dbID)
		before := probe.seen.Load()
		if err := verb.run(); err != nil {
			t.Fatalf("%s: %v", verb.name, err)
		}
		t.Logf("%s made %d declaration reads", verb.name, probe.seen.Load()-before)
	}
	if probe.seen.Load() == 0 {
		t.Fatal("no verb read a declaration: the probe saw nothing")
	}
}
