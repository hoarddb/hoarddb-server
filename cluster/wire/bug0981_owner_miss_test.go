package wire

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/storage"
	"github.com/hoarddb/hoarddb-server/store"
	"github.com/hoarddb/hoarddb-server/transport"
)

// BUG-0981: a declaration or reverse-index slot's owner that cannot prove its pair is current
// (a restart that has not replayed, a handoff, a catch-up) answered "no such document" from its
// raw store, and the asking node turned that into PERMISSION_DENIED or NOT_FOUND for a bucket
// that exists. These tests drive a real restarted node whose pair is deferred (newGateNode).

// bug0981Committed waits until the restarted node's committed state names the database: its Raft
// apply was held for the fixture and runs after the node serves.
func bug0981Committed(t *testing.T, g *gateNode) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for {
		if _, named := g.node.topology.DatabaseName(g.db); named {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("the restarted node's committed state did not name the database within 30 s")
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// bug0981NameInSlot finds a bucket name whose declaration document is placed in slot of database db.
func bug0981NameInSlot(t *testing.T, db string, slot uint16) string {
	t.Helper()
	for i := 0; i < 1<<20; i++ {
		name := fmt.Sprintf("Ghost%d", i)
		enc, err := store.EncodeComponent(name)
		if err != nil {
			t.Fatal(err)
		}
		if storage.SlotOf(storage.PlacementKey(db, systemBucketName, enc)) == slot {
			return name
		}
	}
	t.Fatalf("no bucket name places its declaration in slot %d", slot)
	return ""
}

// bug0981IDInSlot finds a bucket id whose reverse-index document is placed in slot of database db.
func bug0981IDInSlot(t *testing.T, db string, slot uint16) uint64 {
	t.Helper()
	for id := uint64(1 << 40); id < 1<<40+1<<20; id++ {
		var raw [8]byte
		binary.BigEndian.PutUint64(raw[:], id)
		enc, err := store.EncodeComponent(raw[:])
		if err != nil {
			t.Fatal(err)
		}
		if storage.SlotOf(storage.PlacementKey(db, systemBucketName, enc)) == slot {
			return id
		}
	}
	t.Fatalf("no bucket id places its reverse document in slot %d", slot)
	return 0
}

func bug0981Code(t *testing.T, err error) cluster.Code {
	t.Helper()
	var refusal *cluster.Error
	if !errors.As(err, &refusal) {
		t.Fatalf("err = %v carries no code", err)
	}
	return refusal.Code
}

// TestOwnerMissWhilePairDeferredIsUnavailableNotNotFound is the declaration read: the owner's
// store lacks the document while its pair is deferred behind its log, so the entry node must
// answer UNAVAILABLE, and once the pair is current the same miss is NOT_FOUND as before.
func TestOwnerMissWhilePairDeferredIsUnavailableNotNotFound(t *testing.T) {
	g := newGateNode(t)
	bug0981Committed(t, g)
	ctx := context.Background()
	name := bug0981NameInSlot(t, u30iDB, g.slot)

	_, err := g.node.bucket(ctx, u30iDB, name)
	if err == nil {
		t.Fatal("a bucket nobody created resolved")
	}
	if code := bug0981Code(t, err); code != cluster.CodeUnavailable {
		t.Fatalf("while the owner's pair is deferred the lookup answered %v (%v), want UNAVAILABLE", code, err)
	}

	g.release()
	_, err = g.node.bucket(ctx, u30iDB, name)
	if code := bug0981Code(t, err); code != cluster.CodeNotFound {
		t.Fatalf("on a settled pair a real miss answered %v (%v), want NOT_FOUND", code, err)
	}
}

// TestOwnerMissWhilePairDeferredIsUnavailableNotDenied is the reverse-index read: the owner of the
// bucket id's reverse document cannot vouch for a miss, so the entry node must not answer
// PERMISSION_DENIED; on a settled pair an unknown id is still PERMISSION_DENIED.
func TestOwnerMissWhilePairDeferredIsUnavailableNotDenied(t *testing.T) {
	g := newGateNode(t)
	bug0981Committed(t, g)
	ctx := context.Background()
	id := bug0981IDInSlot(t, u30iDB, g.slot)
	admitAll := func(database, bucket string) error { return nil }

	_, err := g.node.bucketByID(ctx, id, admitAll)
	if err == nil {
		t.Fatal("a bucket id nobody has resolved")
	}
	if code := bug0981Code(t, err); code != cluster.CodeUnavailable {
		t.Fatalf("while the owner's pair is deferred the id lookup answered %v (%v), want UNAVAILABLE", code, err)
	}

	g.release()
	_, err = g.node.bucketByID(ctx, id, admitAll)
	if code := bug0981Code(t, err); code != cluster.CodePermissionDenied {
		t.Fatalf("on a settled pair an unknown id answered %v (%v), want PERMISSION_DENIED", code, err)
	}
}

// bug0981PeerReader is the declaration reader of an entry node whose slot owner is g.node: each
// read crosses the owner's data-channel handler and the wire codec, as a peer's would.
type bug0981PeerReader struct{ g *gateNode }

func (r bug0981PeerReader) stored(read DeclarationRead) (map[uint16][]byte, bool, error) {
	body, err := EncodeForwardReadBody(ForwardReadBody{Stored: true, Req: ReadRequest{BucketID: store.BucketsBucketID, EncID: read.EncodedID}})
	if err != nil {
		return nil, false, err
	}
	reply, err := r.g.node.serveData(context.Background(), transport.Handshake{NodeID: "entry"},
		transport.Message{Env: r.g.envelope(transport.KindForwardRead, read.Slot, read.DBID), Body: body})
	if err != nil {
		return nil, false, err
	}
	return DecodeForwardReadStored(reply.Body)
}

func (r bug0981PeerReader) ReadDeclaration(_ context.Context, _ cluster.Member, read DeclarationRead) (map[uint16][]byte, bool, error) {
	return r.stored(read)
}

func (r bug0981PeerReader) ReadBucketName(_ context.Context, _ cluster.Member, read DeclarationRead) (string, bool, error) {
	stored, found, err := r.stored(read)
	if err != nil || !found {
		return "", false, err
	}
	name, err := storedString(stored[createFieldName])
	return name, err == nil, err
}

// TestRemoteOwnerMissWhilePairDeferredIsUnavailable is the entry node that did not restart (gate
// 17): it asks the slot owner through the peer path, and the owner's bare miss must reach the
// client as UNAVAILABLE for both the declaration and the reverse-index read.
func TestRemoteOwnerMissWhilePairDeferredIsUnavailable(t *testing.T) {
	g := newGateNode(t)
	bug0981Committed(t, g)
	ctx := context.Background()
	entry := &Node{topology: g.node.topology, bucketIDs: g.node.bucketIDs}
	entry.fetcher = NewFetcher(FetcherConfig{
		Topology: g.node.topology, Reader: bug0981PeerReader{g}, DatabaseName: g.node.topology.DatabaseName,
		Published: g.node.topology.Published, Cache: g.node.fetcher.cfg.Cache,
	})
	name := bug0981NameInSlot(t, u30iDB, g.slot)
	id := bug0981IDInSlot(t, u30iDB, g.slot)
	dbID := g.db

	_, err := entry.fetcher.Lookup(ctx, dbID, name, entry.topology.Published(dbID))
	if err == nil || bug0981Code(t, codedLookup(err)) != cluster.CodeUnavailable {
		t.Fatalf("a declaration miss from a deferred owner answered %v, want it coded UNAVAILABLE", err)
	}
	if _, found, err := entry.fetcher.readName(ctx, dbID, id); err == nil || found {
		t.Fatalf("a reverse-index miss from a deferred owner answered found=%v err=%v, want an error", found, err)
	}

	g.release()
	if _, err := entry.fetcher.Lookup(ctx, dbID, name, entry.topology.Published(dbID)); !errors.Is(err, ErrBucketNotFound) {
		t.Fatalf("a real miss from a current owner answered %v, want ErrBucketNotFound", err)
	}
	if _, found, err := entry.fetcher.readName(ctx, dbID, id); err != nil || found {
		t.Fatalf("a real reverse-index miss from a current owner answered found=%v err=%v, want a clean miss", found, err)
	}
}

// TestHeldPairStillServesTheDocumentItHolds: only a miss is refused. A document that is there is
// served whatever the fence says, which is how another node's deferred pair reads a declaration
// (the gate spec, row 11); refusing hits could deadlock two restarting nodes.
func TestHeldPairStillServesTheDocumentItHolds(t *testing.T) {
	g := newGateNode(t)
	bug0981Committed(t, g)
	g.release()
	enc, err := store.EncodeComponent("Box")
	if err != nil {
		t.Fatal(err)
	}
	slot := storage.SlotOf(storage.PlacementKey(u30iDB, systemBucketName, enc))
	g.node.pairs.With(slot, g.db, func(p *cluster.Pair) { p.Flags |= flagReplayNeeded })
	t.Cleanup(func() { g.node.pairs.With(slot, g.db, func(p *cluster.Pair) { p.Flags &^= flagReplayNeeded }) })

	reader := bug0981PeerReader{g}
	if stored, found, err := reader.stored(DeclarationRead{DBID: g.db, Slot: slot, EncodedID: enc}); err != nil || !found || len(stored) == 0 {
		t.Fatalf("the declaration of Box in a held pair answered found=%v err=%v, want the document", found, err)
	}
	missing, err := store.EncodeComponent("NoSuchBucket")
	if err != nil {
		t.Fatal(err)
	}
	_, found, err := reader.stored(DeclarationRead{DBID: g.db, Slot: slot, EncodedID: missing})
	if found || err == nil || bug0981Code(t, err) != cluster.CodeUnavailable {
		t.Fatalf("a miss in a held pair answered found=%v err=%v, want UNAVAILABLE", found, err)
	}
}
