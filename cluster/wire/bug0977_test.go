package wire

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/machine"

	"github.com/hoarddb/hoarddb-bson/bson"
)

// staticState is a StateSource over one fixed committed state.
type staticState struct{ state cluster.ClusterState }

func (s staticState) State() cluster.ClusterState { return s.state }

// ownerlessNode builds a Node whose database "app" has a declaration slot with no live
// owner (its only member is down), so a bucket lookup cannot be routed.
func ownerlessNode(t *testing.T) *Node { return nodeWithMember(t, cluster.MemberDown) }

// nodeWithMember is ownerlessNode with the single member in the given state.
func nodeWithMember(t *testing.T, memberState cluster.MemberState) *Node {
	t.Helper()
	state := cluster.ClusterState{
		StateSeq:  1,
		Epoch:     1,
		Members:   []cluster.Member{{ID: "n1", State: memberState}},
		Databases: []cluster.Database{{Name: u38DBName, ID: int64(testDB), RF: 1, SchemaVersion: 1}},
	}
	topology := NewClusterTopology("n1", staticState{state: state})
	fetcher := NewFetcher(FetcherConfig{
		Topology:     topology,
		Reader:       &u38Reader{},
		DatabaseName: func(db uint64) (string, bool) { return u38DBName, db == testDB },
		Published:    func(uint64) int64 { return 1 },
		Cache:        machine.CacheConfig{MaxEntries: 16, MaxBytes: 1 << 20, MaxDeclBytes: 1 << 20},
	})
	return &Node{topology: topology, fetcher: fetcher}
}

// TestBucketLookupWithNoLiveDeclarationOwnerRefusesDeclUnavailable (BUG-0977): the entry node's
// lookup of a bucket whose declaration slot has no live owner must answer DECL_UNAVAILABLE, the
// code a driver retries on, and still match ErrDeclUnavailable.
func TestBucketLookupWithNoLiveDeclarationOwnerRefusesDeclUnavailable(t *testing.T) {
	node := ownerlessNode(t)
	_, err := node.Insert(context.Background(), u38DBName, "users", bson.D{{Key: "_id_", Value: "a"}})
	if err == nil {
		t.Fatal("insert with no live declaration owner succeeded")
	}
	if !errors.Is(err, ErrDeclUnavailable) {
		t.Fatalf("err = %v, want it to match ErrDeclUnavailable", err)
	}
	var refusal *cluster.Error
	if !errors.As(err, &refusal) || refusal.Code != cluster.CodeDeclUnavailable {
		t.Fatalf("err = %v carries no DECL_UNAVAILABLE code", err)
	}
}

// TestBucketLookupOfAMissingBucketRefusesNotFound: through the same path a bucket the ring does
// not know is NOT_FOUND, not DECL_UNAVAILABLE.
func TestBucketLookupOfAMissingBucketRefusesNotFound(t *testing.T) {
	node := nodeWithMember(t, cluster.MemberActive)
	_, err := node.Insert(context.Background(), u38DBName, "ghost", bson.D{{Key: "_id_", Value: "a"}})
	if !errors.Is(err, ErrBucketNotFound) {
		t.Fatalf("err = %v, want it to match ErrBucketNotFound", err)
	}
	var refusal *cluster.Error
	if !errors.As(err, &refusal) || refusal.Code != cluster.CodeNotFound {
		t.Fatalf("err = %v carries no NOT_FOUND code", err)
	}
}

// wantDeclUnavailable fails unless err is a refusal coded DECL_UNAVAILABLE that still matches
// ErrDeclUnavailable and names the fix.
func wantDeclUnavailable(t *testing.T, err error) {
	t.Helper()
	if !errors.Is(err, ErrDeclUnavailable) {
		t.Fatalf("err = %v, want it to match ErrDeclUnavailable", err)
	}
	var refusal *cluster.Error
	if !errors.As(err, &refusal) || refusal.Code != cluster.CodeDeclUnavailable {
		t.Fatalf("err = %v carries no DECL_UNAVAILABLE code", err)
	}
	if !strings.Contains(refusal.Message, "Run 'nodes'") {
		t.Fatalf("refusal text %q does not name the fix", refusal.Message)
	}
	if answered := ringRefusalOf(err); answered.Code != cluster.CodeDeclUnavailable {
		t.Fatalf("the wire answers %s, want DECL_UNAVAILABLE", answered.Code)
	}
}

// TestCreateBucketWithNoLiveDeclarationOwnerRefusesDeclUnavailable (BUG-0977 audit): create
// bucket reads the declaration from its owner first; with no live owner the client must get
// DECL_UNAVAILABLE, not the uncoded text the wire turns into UNAVAILABLE.
func TestCreateBucketWithNoLiveDeclarationOwnerRefusesDeclUnavailable(t *testing.T) {
	node := ownerlessNode(t)
	create := NewCreateBucket(CreateBucketConfig{
		Declarations: node.fetcher, Topology: node.topology,
		DatabaseName: func(db uint64) (string, bool) { return u38DBName, db == testDB },
		Published:    func(uint64) int64 { return 1 },
	})
	_, err := create.Run(context.Background(), testDB, "users", []FieldEntry{{Name: "Name", Type: "string"}})
	wantDeclUnavailable(t, err)
}

// TestAlterBucketWithNoLiveDeclarationOwnerRefusesDeclUnavailable (BUG-0977 audit): the same
// for alter bucket's first read.
func TestAlterBucketWithNoLiveDeclarationOwnerRefusesDeclUnavailable(t *testing.T) {
	node := ownerlessNode(t)
	alter := NewAlterBucket(AlterBucketConfig{
		Declarations: node.fetcher, Topology: node.topology,
		DatabaseName: func(db uint64) (string, bool) { return u38DBName, db == testDB },
		Committed:    func(uint64) int64 { return 1 },
		Published:    func(uint64) int64 { return 1 },
	})
	_, err := alter.Run(context.Background(), testDB, "users", AlterChange{Add: []FieldEntry{{Name: "Age", Type: "int"}}})
	wantDeclUnavailable(t, err)
}

// TestDropBucketWithNoLiveDeclarationOwnerRefusesDeclUnavailable (BUG-0977 audit): the same
// for drop bucket, waited (Run) and started (StartExpecting).
func TestDropBucketWithNoLiveDeclarationOwnerRefusesDeclUnavailable(t *testing.T) {
	node := ownerlessNode(t)
	drop := NewDropBucket(DropBucketConfig{
		Declarations: node.fetcher, Topology: node.topology,
		DatabaseName: func(db uint64) (string, bool) { return u38DBName, db == testDB },
	})
	wantDeclUnavailable(t, drop.Run(context.Background(), testDB, "users"))
	_, err := drop.StartExpecting(context.Background(), testDB, "users", 0)
	wantDeclUnavailable(t, err)
}

// TestCountOfABucketWhoseDatabaseLeftTheStateRefusesNotFound (BUG-0977 audit): a count whose
// database left the committed state after the bucket was resolved must answer NOT_FOUND with the
// fix, not uncoded text.
func TestCountOfABucketWhoseDatabaseLeftTheStateRefusesNotFound(t *testing.T) {
	node := nodeWithMember(t, cluster.MemberActive)
	_, err := node.countBucket(context.Background(), bucketRef{dbID: testDB + 1, db: "gone", name: "users"}, nil)
	if !errors.Is(err, ErrBucketNotFound) {
		t.Fatalf("err = %v, want it to match ErrBucketNotFound", err)
	}
	var refusal *cluster.Error
	if !errors.As(err, &refusal) || refusal.Code != cluster.CodeNotFound {
		t.Fatalf("err = %v carries no NOT_FOUND code", err)
	}
	if !strings.Contains(refusal.Message, "show databases") {
		t.Fatalf("refusal text %q does not name the fix", refusal.Message)
	}
}
