package wire

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/store"
	"github.com/hoarddb/hoarddb-server/transport"
)

// BUG-0763 proposed fix 3: a create that is refused on its _buckets pair answers with the bucket
// and database the developer named, never with the ids the member that orders it holds. Every
// write of a create goes to the system bucket, so the owner's NOT_FOUND names the system bucket's
// id, and a member that has not applied the database names the database's id; a ring client shows
// that coded text alone, because ringRefusalOf keeps the first *cluster.Error's message.

// requireCreateRefusalNamed fails unless err is a refusal of the code whose text names the bucket
// and database by name, quotes a runnable retry, and names neither id.
func requireCreateRefusalNamed(t *testing.T, err error, code cluster.Code, bucket, db string) {
	t.Helper()
	var coded *cluster.Error
	if !errors.As(err, &coded) {
		t.Fatalf("error = %v, want a coded refusal: a retry of a create depends on the code", err)
	}
	if coded.Code != code {
		t.Errorf("code = %s, want it kept as %s: a retry of a create depends on the code", coded.Code, code)
	}
	retry := fmt.Sprintf("'create bucket %s in %s { … }'", bucket, db)
	for _, want := range []string{fmt.Sprintf("%q", bucket), fmt.Sprintf("%q", db), retry, "safe to repeat"} {
		if !strings.Contains(coded.Message, want) {
			t.Errorf("the refusal %q must contain %q", coded.Message, want)
		}
	}
	dbID := strconv.FormatUint(u39DB, 10)
	for _, banned := range []string{
		strconv.FormatUint(store.BucketsBucketID, 10),
		fmt.Sprintf("database %s", dbID),
		fmt.Sprintf("database %q", dbID),
	} {
		if strings.Contains(err.Error(), banned) {
			t.Errorf("the refusal %q names %q, and the developer named %q and %q", err.Error(), banned, bucket, db)
		}
	}
}

// TestCreateRefusalNamesTheBucketAndDatabaseWhenTheOwnerHasNotAppliedTheDatabase is the text of
// BUG-0763 part 1: the member that orders the reverse-index insert has not applied the database,
// so its refusal carries the system bucket's id and the database's id.
func TestCreateRefusalNamesTheBucketAndDatabaseWhenTheOwnerHasNotAppliedTheDatabase(t *testing.T) {
	ownerRefusal := &cluster.Error{Code: cluster.CodeNotFound, Message: cluster.CodeNotFound.Text(cluster.CondBucketNotFound, map[string]string{
		"db": strconv.FormatUint(u39DB, 10), "bucket": strconv.FormatUint(store.BucketsBucketID, 10),
	})}
	ring := newU39Ring()
	ring.failWrite = func(int, WriteRequest) error { return ownerRefusal }

	_, err := u39Create(ring, 0xAAAA).Run(context.Background(), u39DB, "Person", u39Fields())
	if err == nil {
		t.Fatal("the create succeeded although the member that orders it has not applied the database")
	}
	requireCreateRefusalNamed(t, err, cluster.CodeNotFound, "Person", u39DBName)
}

// TestCreateRefusalNamesTheBucketAndDatabaseOfAForwardedFrame is the forwarded-frame text of
// BUG-0763 part 1 (Node.notAppliedYet): the frame carries the database's id, not its name.
func TestCreateRefusalNamesTheBucketAndDatabaseOfAForwardedFrame(t *testing.T) {
	node := catchUpNode(t)
	forwarded := node.notAppliedYet(transport.Envelope{DBID: u39DB, Slot: 4, StateSeq: uint64(node.raft.StateSeq()) + 9}, "write")
	ring := newU39Ring()
	ring.failWrite = func(int, WriteRequest) error { return forwarded }

	_, err := u39Create(ring, 0xAAAA).Run(context.Background(), u39DB, "Person", u39Fields())
	if err == nil {
		t.Fatal("the create succeeded although the member that orders it has not applied the database")
	}
	requireCreateRefusalNamed(t, err, cluster.CodeUnavailable, "Person", u39DBName)
}
