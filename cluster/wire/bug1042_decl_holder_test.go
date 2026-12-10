package wire

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
	"github.com/hoarddb/hoarddb-server/storage"
	"github.com/hoarddb/hoarddb-server/store"

	"github.com/hoarddb/hoarddb-bson/bson"
)

// BUG-1042: a member with no cached declaration asks one member, the owner of the declaration's
// slot, and while that member's answers are lost it refuses the whole bucket DECL_UNAVAILABLE.
// The fetch keeps its one source (a copy cannot be proved current); what the refusal owes the
// developer is the member that holds the declaration, the slot, and what to run.

const bug1042Bucket = "users"

// bug1042Reader is a declaration reader whose holder never answers: every read ends in err.
type bug1042Reader struct{ err error }

func (r bug1042Reader) ReadDeclaration(context.Context, cluster.Member, DeclarationRead) (map[uint16][]byte, bool, error) {
	return nil, false, r.err
}

func (r bug1042Reader) ReadBucketName(context.Context, cluster.Member, DeclarationRead) (string, bool, error) {
	return "", false, r.err
}

// bug1042Rig is a two-member ring whose asking member is not the one that holds the document.
type bug1042Rig struct {
	fetcher  *Fetcher
	topology *ClusterTopology
	holder   string
	slot     uint16
}

// bug1042SlotOf is the _buckets slot of the document keyed by key in database "app".
func bug1042SlotOf(t *testing.T, key any) uint16 {
	t.Helper()
	encID, err := store.EncodeComponent(key)
	if err != nil {
		t.Fatalf("encoding %v: %v", key, err)
	}
	return storage.SlotOf(storage.PlacementKey(u38DBName, systemBucketName, encID))
}

// bug1042NewRig builds the ring for the document keyed by key (a bucket name, or the eight bytes
// of a bucket id), with self set to the member that does not hold it. askHolder true makes the
// holder itself the asking member.
func bug1042NewRig(t *testing.T, key any, readErr error, askHolder bool) *bug1042Rig {
	t.Helper()
	state := cluster.ClusterState{
		StateSeq: 1, Epoch: 1,
		Members:   testMembers("n1", "n2"),
		Databases: []cluster.Database{{Name: u38DBName, ID: int64(testDB), RF: 1, SchemaVersion: 1}},
	}
	slot := bug1042SlotOf(t, key)
	holder, held := cluster.BuildTable(state).Owner(slot, 1)
	if !held {
		t.Fatalf("slot %d has no owner in a ring of two active members", slot)
	}
	self := "n1"
	if (holder.ID == "n1") != askHolder {
		self = "n2"
	}
	topology := NewClusterTopology(self, staticState{state: state})
	fetcher := NewFetcher(FetcherConfig{
		Topology:     topology,
		Reader:       bug1042Reader{err: readErr},
		DatabaseName: func(db uint64) (string, bool) { return u38DBName, db == testDB },
		Published:    func(uint64) int64 { return 1 },
		Cache:        machine.CacheConfig{MaxEntries: 16, MaxBytes: 1 << 20, MaxDeclBytes: 1 << 20},
	})
	return &bug1042Rig{fetcher: fetcher, topology: topology, holder: holder.ID, slot: slot}
}

// errBug1042Silent is what the transport answers when the holder's reply never arrives.
var errBug1042Silent = errors.New("reading a declaration at the holder: context deadline exceeded")

// bug1042NamesTheHolder fails unless text says which member holds the document, in which slot,
// that nothing was done, and what to run, and sends nobody to replace a node (BUG-0770).
func bug1042NamesTheHolder(t *testing.T, text, holder string, slot uint16) {
	t.Helper()
	for _, want := range []string{
		"is stored on " + holder, fmt.Sprintf("_buckets slot %d", slot), `database "` + u38DBName + `"`,
		holder + " did not answer", "Nothing was written", "Run 'nodes'", "'status'",
	} {
		if !strings.Contains(text, want) {
			t.Errorf("the refusal lacks %q:\n%s", want, text)
		}
	}
	for _, banned := range []string{"replace-node", "is down"} {
		if strings.Contains(text, banned) {
			t.Errorf("the refusal has %q:\n%s", banned, text)
		}
	}
	if token := refusalPlaceholder.FindString(text); token != "" {
		t.Errorf("the refusal left %s unfilled:\n%s", token, text)
	}
}

// TestAnUnansweredDeclarationReadNamesItsHolder: the fetch of a declaration whose holder does not
// answer fails as ErrDeclUnavailable with a text that names the holder and the slot.
func TestAnUnansweredDeclarationReadNamesItsHolder(t *testing.T) {
	rig := bug1042NewRig(t, bug1042Bucket, errBug1042Silent, false)
	_, err := rig.fetcher.Lookup(context.Background(), testDB, bug1042Bucket, 1)
	if !errors.Is(err, ErrDeclUnavailable) {
		t.Fatalf("err = %v, want ErrDeclUnavailable", err)
	}
	if !errors.Is(err, errBug1042Silent) {
		t.Fatalf("err = %v no longer carries its cause", err)
	}
	if !strings.Contains(err.Error(), `bucket "`+bug1042Bucket+`"`) {
		t.Errorf("the refusal does not name the bucket:\n%s", err)
	}
	bug1042NamesTheHolder(t, err.Error(), rig.holder, rig.slot)
}

// TestAnUnansweredNameReadNamesItsHolder: a cold refetch by bucket id reads the reverse-index
// document first, which has a holder of its own; its silence is named the same way.
func TestAnUnansweredNameReadNamesItsHolder(t *testing.T) {
	const bucketID = 10
	key := []byte{0, 0, 0, 0, 0, 0, 0, bucketID}
	rig := bug1042NewRig(t, key, errBug1042Silent, false)
	err := NewCacheSchema(rig.fetcher).Refetch(context.Background(), testDB, bucketID)
	if !errors.Is(err, ErrDeclUnavailable) {
		t.Fatalf("err = %v, want ErrDeclUnavailable", err)
	}
	if code := refetchCode(err); code != cluster.CodeDeclUnavailable {
		t.Fatalf("code = %v, want DECL_UNAVAILABLE", code)
	}
	if !strings.Contains(err.Error(), fmt.Sprintf("bucket id %d", bucketID)) {
		t.Errorf("the refusal does not name the bucket id:\n%s", err)
	}
	bug1042NamesTheHolder(t, err.Error(), rig.holder, rig.slot)
}

// TestABucketLookupTellsTheClientWhichMemberHoldsTheDeclaration is the refusal a client reads
// when the entry node cannot resolve a bucket name: DECL_UNAVAILABLE, the code a driver retries,
// with the holder, the slot and the check.
func TestABucketLookupTellsTheClientWhichMemberHoldsTheDeclaration(t *testing.T) {
	rig := bug1042NewRig(t, bug1042Bucket, errBug1042Silent, false)
	node := &Node{topology: rig.topology, fetcher: rig.fetcher}
	_, err := node.Insert(context.Background(), u38DBName, bug1042Bucket, bson.D{{Key: "_id_", Value: "a"}})
	wantDeclUnavailable(t, err)
	text := u57refusal(t, err)
	if !strings.HasPrefix(text, "cannot read the declaration of bucket") {
		t.Errorf("the refusal does not start with what could not be read:\n%s", text)
	}
	bug1042NamesTheHolder(t, text, rig.holder, rig.slot)
}

// bug1042RefetchFailure is the error a real refetch returns while the holder of bucket id 10's
// reverse-index document does not answer, after that holder and its slot.
func bug1042RefetchFailure(t *testing.T) (holder string, slot uint16, failed error) {
	t.Helper()
	rig := bug1042NewRig(t, []byte{0, 0, 0, 0, 0, 0, 0, 10}, errBug1042Silent, false)
	failed = NewCacheSchema(rig.fetcher).Refetch(context.Background(), testDB, 10)
	if failed == nil {
		t.Fatal("the refetch succeeded with a holder that never answers")
	}
	return rig.holder, rig.slot, failed
}

// TestAWriteRefusedOnAnUnansweredRefetchNamesTheHolder: the owner path refetches a declaration
// it holds at an older version; when the holder does not answer, the write's DECL_UNAVAILABLE
// names it instead of "the node that stores it".
func TestAWriteRefusedOnAnUnansweredRefetchNamesTheHolder(t *testing.T) {
	holder, slot, failed := bug1042RefetchFailure(t)
	t.Run("at admission", func(t *testing.T) {
		fx := newFixture(t)
		fx.schema.seen = testSeen - 1
		fx.schema.refetchErr = failed
		req := fx.request(testSlot, "p1")
		req.Op.SchemaVersionSeen = testSeen - 1
		_, err := fx.w.Write(context.Background(), req)
		u36Refusal(t, err, cluster.CodeDeclUnavailable)
		bug1042NamesTheHolder(t, u57refusal(t, err), holder, slot)
		if got := len(fx.logged()); got != 0 {
			t.Fatalf("the refused write left %d log entries, want 0", got)
		}
	})
	t.Run("after a bump between admission and the append", func(t *testing.T) {
		fx := newFixture(t)
		fx.schema.beforeView = func(n int, s *fakeSchema) {
			if n == 2 {
				s.published = testSeen + 1
				s.refetchErr = failed
			}
		}
		_, err := fx.write(testSlot, "p1")
		u36Refusal(t, err, cluster.CodeDeclUnavailable)
		bug1042NamesTheHolder(t, u57refusal(t, err), holder, slot)
	})
}

// TestAReadRefusedOnAnUnansweredRefetchNamesTheHolder is the same refusal through the read gate.
func TestAReadRefusedOnAnUnansweredRefetchNamesTheHolder(t *testing.T) {
	holder, slot, failed := bug1042RefetchFailure(t)
	world := newU36World(t)
	world.fx.mustWrite(world.slot, "p1")
	world.fx.schema.published = testSeen + 1
	world.fx.schema.refetchErr = failed
	_, err := u36Bounded(t, func() (Document, error) { return world.get("p1") })
	u36Refusal(t, err, cluster.CodeDeclUnavailable)
	bug1042NamesTheHolder(t, u57refusal(t, err), holder, slot)
}

// TestAHolderThatAnswersARefusalKeepsItsOwnText: a holder that answers UNAVAILABLE (it cannot
// yet say whether the document exists, BUG-0981) did answer. Its code and words reach the
// client, and nothing says it was silent.
func TestAHolderThatAnswersARefusalKeepsItsOwnText(t *testing.T) {
	answered := &cluster.Error{Code: cluster.CodeUnavailable, Message: "the holder cannot yet say whether a bucket document exists. Retry in a few seconds"}
	rig := bug1042NewRig(t, bug1042Bucket, answered, false)
	node := &Node{topology: rig.topology, fetcher: rig.fetcher}
	_, err := node.Insert(context.Background(), u38DBName, bug1042Bucket, bson.D{{Key: "_id_", Value: "a"}})
	u36Refusal(t, err, cluster.CodeUnavailable)
	text := u57refusal(t, err)
	if !strings.Contains(text, answered.Message) {
		t.Errorf("the holder's own words are gone:\n%s", text)
	}
	if strings.Contains(text, "did not answer") {
		t.Errorf("a holder that answered is called silent:\n%s", text)
	}
}

// TestAFailedReadOfThisNodesOwnStoreBlamesNoPeer: when the asking member is the holder, the read
// is of its own store, and a failure there is not a member that did not answer.
func TestAFailedReadOfThisNodesOwnStoreBlamesNoPeer(t *testing.T) {
	rig := bug1042NewRig(t, bug1042Bucket, errors.New("badger: the value log is closed"), true)
	_, err := rig.fetcher.Lookup(context.Background(), testDB, bug1042Bucket, 1)
	if !errors.Is(err, ErrDeclUnavailable) {
		t.Fatalf("err = %v, want ErrDeclUnavailable", err)
	}
	if strings.Contains(err.Error(), "did not answer") {
		t.Errorf("a failed local read is blamed on a member that did not answer:\n%s", err)
	}
}
