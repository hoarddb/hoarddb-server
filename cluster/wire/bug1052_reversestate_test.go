package wire

import (
	"context"
	"encoding/binary"
	"errors"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
	"github.com/hoarddb/hoarddb-server/cluster/peer"
	"github.com/hoarddb/hoarddb-server/storage"
	"github.com/hoarddb/hoarddb-server/store"
	"github.com/hoarddb/hoarddb-server/transport"
)

// bug1052Owner is a member that owns the reverse-index document of a bucket id and answers the
// stored read of it over its declaration lane, as serveStoredRead does.
type bug1052Owner struct {
	t      *testing.T
	stored map[uint16][]byte
	found  bool
	mu     sync.Mutex
	asked  []ForwardReadBody
	slots  []uint16
	dbs    []uint64
}

func (o *bug1052Owner) data(_ context.Context, _ transport.Handshake, req transport.Message) (*transport.Message, error) {
	env := transport.Envelope{Version: transport.EnvelopeVersion, Kind: transport.KindForwardReadReply}
	if req.Env.Kind != transport.KindForwardRead {
		o.t.Errorf("the owner was asked with kind %#02x, want FORWARD_READ", req.Env.Kind)
		return &transport.Message{Env: env}, nil
	}
	body, err := DecodeForwardReadBody(req.Body)
	if err != nil {
		return nil, err
	}
	o.mu.Lock()
	o.asked = append(o.asked, body)
	o.slots = append(o.slots, req.Env.Slot)
	o.dbs = append(o.dbs, req.Env.DBID)
	stored, found := o.stored, o.found
	o.mu.Unlock()
	raw, err := EncodeForwardReadStored(stored, found)
	if err != nil {
		return nil, err
	}
	return &transport.Message{Env: env, Body: raw}, nil
}

// bug1052Rig is an entry node asking the owner over a real peer link: the declaration reader is
// the networked one the cluster builds (networkDeclarations), over a link to the owner's data
// channel.
type bug1052Rig struct {
	fetcher *Fetcher
	owner   *bug1052Owner
	table   *cluster.SlotTable
	kv      *storage.BadgerKV
}

func newBug1052Rig(t *testing.T) *bug1052Rig {
	t.Helper()
	owner := &bug1052Owner{t: t, found: true, stored: map[uint16][]byte{
		createFieldState: stringValue(machine.StateDropping),
		createFieldName:  stringValue("User"),
	}}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ownerPeer, err := peer.New(peer.Config{
		Self: "n2", Listener: ln, Addr: func(string) (string, bool) { return "", false },
		Hello: func() transport.Handshake { return transport.Handshake{NodeID: "n2", Incarnation: 1} },
		Data:  owner.data,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ownerPeer.Close() })
	callerLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	hello := func() transport.Handshake { return transport.Handshake{NodeID: "n1", Incarnation: 1} }
	caller, err := peer.New(peer.Config{
		Self: "n1", Listener: callerLn, Addr: func(string) (string, bool) { return ownerPeer.Addr().String(), true }, Hello: hello,
		BackoffBase: 20 * time.Millisecond, BackoffMax: 100 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = caller.Close() })
	links := &peerLinks{self: "n1", net: caller, hello: hello}
	kv := openKV(t, t.TempDir())
	t.Cleanup(func() { _ = kv.Close() })
	table := cluster.BuildTable(cluster.ClusterState{Members: []cluster.Member{
		{ID: "n1", State: cluster.MemberActive},
		{ID: "n2", State: cluster.MemberActive},
	}})
	topology := &fakeTopology{self: "n1", members: 2, table: table, dbRow: DatabaseInfo{RF: 1}}
	return &bug1052Rig{
		fetcher: NewFetcher(FetcherConfig{
			Topology:     topology,
			Reader:       networkDeclarations{self: "n1", local: NewLocalDeclarationReader(kv, "n1", ""), links: links},
			DatabaseName: func(db uint64) (string, bool) { return u38DBName, db == testDB },
			Published:    func(uint64) int64 { return 1 },
			Cache:        machine.CacheConfig{MaxEntries: 16, MaxBytes: 1 << 20, MaxDeclBytes: 1 << 20},
		}),
		owner: owner,
		table: table,
		kv:    kv,
	}
}

// bug1052IDOwnedBy finds a bucket id whose reverse-index document is owned by member.
func bug1052IDOwnedBy(t *testing.T, table *cluster.SlotTable, member string) uint64 {
	t.Helper()
	for id := uint64(1); id < 1<<20; id++ {
		var raw [8]byte
		binary.BigEndian.PutUint64(raw[:], id)
		enc, err := store.EncodeComponent(raw[:])
		if err != nil {
			t.Fatal(err)
		}
		if owner, ok := table.Owner(storage.SlotOf(storage.PlacementKey(u38DBName, "_buckets", enc)), 1); ok && owner.ID == member {
			return id
		}
	}
	t.Fatalf("no bucket id places its reverse-index document on %s", member)
	return 0
}

// TestANetworkedNodeReadsARemoteReverseDocumentsState is BUG-1052: a networked node's Fetcher is
// built over networkDeclarations, and a drop asks its ReverseState for the state of the bucket id's
// reverse-index document. When another member owns that document's slot the state must come from
// that member over the declaration lane, as ReadDeclaration and ReadBucketName already do; before
// the fix the read answered "this declaration reader cannot read a reverse-index document's
// state" whatever the placement, so the drop's freeing step never passed on a cluster.
func TestANetworkedNodeReadsARemoteReverseDocumentsState(t *testing.T) {
	rig := newBug1052Rig(t)
	id := bug1052IDOwnedBy(t, rig.table, "n2")

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	state, found, err := rig.fetcher.readReverse(ctx, testDB, id)
	if err != nil || !found {
		t.Fatalf("the state of the reverse-index document of bucket %016x answered %q, found %v, err %v, want %q from its owner n2", id, state, found, err, machine.StateDropping)
	}
	if state != machine.StateDropping {
		t.Fatalf("the state is %q, want %q", state, machine.StateDropping)
	}
	rig.owner.mu.Lock()
	defer rig.owner.mu.Unlock()
	if len(rig.owner.asked) != 1 {
		t.Fatalf("the owner was asked %d times, want the one keyed read", len(rig.owner.asked))
	}
	body := rig.owner.asked[0]
	if !body.Stored || body.Req.BucketID != store.BucketsBucketID {
		t.Fatalf("the owner was asked %+v, want the stored form of a _buckets document", body)
	}
	var raw [8]byte
	binary.BigEndian.PutUint64(raw[:], id)
	enc, err := store.EncodeComponent(raw[:])
	if err != nil {
		t.Fatal(err)
	}
	if string(body.Req.EncID) != string(enc) {
		t.Fatalf("the owner was asked for document %x, want the reverse-index document %x", body.Req.EncID, enc)
	}
	wantSlot := storage.SlotOf(storage.PlacementKey(u38DBName, "_buckets", enc))
	if rig.owner.slots[0] != wantSlot || rig.owner.dbs[0] != testDB {
		t.Fatalf("the read named slot %d of database %d, want slot %d of database %d", rig.owner.slots[0], rig.owner.dbs[0], wantSlot, testDB)
	}
}

// TestANetworkedNodeAnswersAMissOfARemoteReverseDocumentAsAbsent: the owner answering that the
// document is not there is a clean miss for the caller, as the local reader's is.
func TestANetworkedNodeAnswersAMissOfARemoteReverseDocumentAsAbsent(t *testing.T) {
	rig := newBug1052Rig(t)
	rig.owner.mu.Lock()
	rig.owner.found = false
	rig.owner.mu.Unlock()
	id := bug1052IDOwnedBy(t, rig.table, "n2")

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	state, found, err := rig.fetcher.readReverse(ctx, testDB, id)
	if err != nil || found || state != "" {
		t.Fatalf("a remote miss answered %q, found %v, err %v, want the empty state, not found, no error", state, found, err)
	}
}

// TestANetworkedNodeRefusesALocalMissItCannotVouchFor: when this node owns the reverse-index
// document's slot, the state is read from its own store and a miss while its pair is not proven
// current is refused with the node's coded refusal, never reported as the document being absent.
func TestANetworkedNodeRefusesALocalMissItCannotVouchFor(t *testing.T) {
	rig := newBug1052Rig(t)
	networked, ok := rig.fetcher.cfg.Reader.(networkDeclarations)
	if !ok {
		t.Fatalf("the fetcher's reader is %T, want the networked declarations", rig.fetcher.cfg.Reader)
	}
	refusal := &cluster.Error{Code: cluster.CodeUnavailable, Message: "the owner cannot vouch for this miss"}
	networked.miss = func(slot uint16, db uint64) *cluster.Error {
		if db != testDB {
			t.Errorf("the refusal was asked for database %d, want %d", db, testDB)
		}
		return refusal
	}
	rig.fetcher.cfg.Reader = networked
	id := bug1052IDOwnedBy(t, rig.table, "n1")

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_, found, err := rig.fetcher.readReverse(ctx, testDB, id)
	if found || err == nil {
		t.Fatalf("a local miss answered found=%v err=%v, want the coded refusal", found, err)
	}
	if !errors.Is(err, refusal) {
		t.Fatalf("a local miss answered %v, want the refusal %v", err, refusal)
	}
}
