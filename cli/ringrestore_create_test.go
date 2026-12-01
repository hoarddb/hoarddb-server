package cli

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
	"github.com/hoarddb/hoarddb-server/ringclient"
)

// restoreOrderDeclaration is the declaration both tests recreate: a scalar, the bucket's
// expiry field, each store type, one queue field that expires its elements and the two
// aggregate forms a non-blob store accepts (aggregate kind words are "sum", "sum by" and
// "count by"; "sum" needs a Field and "count by" needs a By).
func restoreOrderDeclaration() []ringclient.FieldDecl {
	return []ringclient.FieldDecl{
		{Name: "Name", Type: "string"},
		{Name: "Due", Type: "datetime"},
		{Name: "Lines", Type: "fifoStore", ExpirePath: "at", Aggregates: []ringclient.AggregateDecl{
			{Kind: "sum", Field: "qty"},
		}},
		{Name: "Events", Type: "hashStore", Aggregates: []ringclient.AggregateDecl{
			{Kind: "count by", By: "kind"},
		}},
		{Name: "Tags", Type: "btreeStore"},
		{Name: "Scores", Type: "heapStore"},
		{Name: "Raw", Type: "blobStore"},
	}
}

// restoreFieldShapes reduces a declaration's fields to the part a restore must reproduce:
// the wording in declared order, without the ids the ring mints for them.
func restoreFieldShapes(fields []ringclient.FieldInfo) []string {
	shapes := make([]string, len(fields))
	for index, field := range fields {
		shapes[index] = field.Name + " " + field.Type + " " + field.Of
	}
	return shapes
}

// restoreAggregateShapes reduces a declaration's aggregates to what a create carries. State
// is left out because a rebuilt aggregate may still be catching up when describe answers,
// and the id is the ring's to mint.
func restoreAggregateShapes(aggregates []ringclient.AggregateInfo) []string {
	shapes := make([]string, len(aggregates))
	for index, aggregate := range aggregates {
		shapes[index] = aggregate.Store + "|" + aggregate.Kind + "|" + aggregate.Field + "|" + aggregate.By
	}
	return shapes
}

// TestRestoreRecreatesDeclarationExpiryAndAggregates: a bucket record taken from one ring
// declaration rebuilds a bucket that describes the same under another name, which is what
// a restore must do before it can put any entity back.
func TestRestoreRecreatesDeclarationExpiryAndAggregates(t *testing.T) {
	_, client := newRingTestHost(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	if _, err := client.CreateDatabase(ctx, "src", 1); err != nil {
		t.Fatalf("creating database src on the test host: %v", err)
	}
	if _, err := client.CreateBucketExpiring(ctx, "src", "Order", "Due", restoreOrderDeclaration()); err != nil {
		t.Fatalf("creating bucket src.Order on the test host: %v", err)
	}
	before, err := client.DescribeBucket(ctx, "src", "Order")
	if err != nil {
		t.Fatalf("describing src.Order: %v", err)
	}
	record := dumpBucketRecord(before)
	target := &ringRestoreRun{ctx: ctx, client: client}
	// The target name differs from the record's database, which is the --as path.
	if err := target.createDatabase(&dumpDB{Name: "src", RF: 1, Storage: "disk"}, "dst"); err != nil {
		t.Fatalf("creating database dst from the record: %v", err)
	}
	if err := target.createBucket(record, "dst"); err != nil {
		t.Fatalf("creating bucket dst.Order from the record: %v", err)
	}
	after, err := client.DescribeBucket(ctx, "dst", "Order")
	if err != nil {
		t.Fatalf("describing the restored bucket dst.Order: %v", err)
	}

	if got, want := restoreFieldShapes(after.Fields), restoreFieldShapes(before.Fields); !reflect.DeepEqual(got, want) {
		t.Errorf("the restored fields are %q, want %q", got, want)
	}
	if after.ExpireField != before.ExpireField {
		t.Errorf("the restored bucket expires at %q, want %q", after.ExpireField, before.ExpireField)
	}
	if !reflect.DeepEqual(after.ExpireStores, before.ExpireStores) {
		t.Errorf("the restored expiring stores are %+v, want %+v", after.ExpireStores, before.ExpireStores)
	}
	if got, want := restoreAggregateShapes(after.Aggregates), restoreAggregateShapes(before.Aggregates); !reflect.DeepEqual(got, want) {
		t.Errorf("the restored aggregates are %q, want %q", got, want)
	}

	if lines := restoreBlobFieldLines(record, "dst"); len(lines) != 0 {
		t.Errorf("a format 2 bucket record gives the blob lines %q, want none: its unsupported list is empty", lines)
	}
	// A format 1 file named its blob fields under unsupported, and its restore keeps saying so.
	record.Unsupported = []string{"Raw"}
	lines := restoreBlobFieldLines(record, "dst")
	wantLine := fmt.Sprintf("Bucket %s field %s (blobStore): payloads are not in a dump, so this field restored empty.",
		terminalSafeText("dst.Order"), terminalSafeText("Raw"))
	if len(lines) != 1 || lines[0] != wantLine {
		t.Errorf("the blob lines of dst.Order are %q, want the one line %q", lines, wantLine)
	}
	if strings.HasSuffix(wantLine, "\n") {
		t.Fatalf("the blob line ends in a newline, and the restore adds the line break itself")
	}
}

// TestRestoreCreateDatabaseTwiceWithTheSameDeclarationIsANoOp: a create repeated with the
// record it came from succeeded already, so it must succeed again; the same name with
// another replication factor is the server's refusal and must reach the caller.
func TestRestoreCreateDatabaseTwiceWithTheSameDeclarationIsANoOp(t *testing.T) {
	_, client := newRingTestHost(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	target := &ringRestoreRun{ctx: ctx, client: client}
	record := &dumpDB{Name: "src", RF: 1, Storage: "disk"}
	if err := target.createDatabase(record, "dst"); err != nil {
		t.Fatalf("creating database dst the first time: %v", err)
	}
	if err := target.createDatabase(record, "dst"); err != nil {
		t.Fatalf("creating database dst again from the same record: %v", err)
	}
	otherRF := &dumpDB{Name: "src", RF: 2, Storage: "disk"}
	if err := target.createDatabase(otherRF, "dst"); err == nil {
		t.Fatalf("creating database dst with another replication factor succeeded, want a refusal")
	}
}

// transientCreateAnswers is the script of a node whose first create answers code and whose
// later creates are answered by next.
func transientCreateAnswers(code cluster.Code, next func(request wire.RingAdminRequest) (wire.RingAdminReply, cluster.Code, string)) func(int, wire.RingAdminRequest) (wire.RingAdminReply, cluster.Code, string) {
	return func(n int, request wire.RingAdminRequest) (wire.RingAdminReply, cluster.Code, string) {
		if n == 1 {
			return wire.RingAdminReply{}, code, "the declaration insert of bucket \"B2\" in database \"three\" has an unknown outcome. Retry 'create bucket B2 in three { ... }': it is safe to repeat"
		}
		return next(request)
	}
}

func createdBucketReply(wire.RingAdminRequest) (wire.RingAdminReply, cluster.Code, string) {
	return wire.RingAdminReply{BucketID: 77, State: "active", DeclVersion: 1, Fields: []wire.RingAdminReplyField{{ID: 1, Name: "_id_", Type: "string"}, {ID: 2, Name: "Name", Type: "string"}}}, 0, ""
}

// TestRestoreCreatesABucketAgainAfterATransientRefusal: a create answered UNAVAILABLE
// ("unknown outcome ... it is safe to repeat") is sent again, because a restore that stops on
// it leaves the database half restored and cannot be run again (BUG-0963). A real conflict
// (BUCKET_EXISTS, the same name with another declaration) is not a transient refusal and is
// still the restore's stop, and a refusal that never clears is bounded.
// [BREAK: return the first UNAVAILABLE from createBucket]
func TestRestoreCreatesABucketAgainAfterATransientRefusal(t *testing.T) {
	restoreDDLRetryWait = time.Millisecond
	t.Cleanup(func() { restoreDDLRetryWait = time.Second })
	record := &dumpBucket{Name: "B2", Fields: []dumpField{{Name: "Name", Type: "string"}}}

	t.Run("unavailable once, then created (the first insert may have applied: a repeat of an equal declaration answers the existing bucket)", func(t *testing.T) {
		stub, client := startAdminStub(t, transientCreateAnswers(cluster.CodeUnavailable, createdBucketReply))
		run := &ringRestoreRun{ctx: context.Background(), client: client, flags: &ringRestoreFlags{}}
		if err := run.createBucket(record, "three"); err != nil {
			t.Fatalf("a create answered UNAVAILABLE once and then OK stopped the restore: %v", err)
		}
		if got := stub.sent(); len(got) != 2 {
			t.Fatalf("sent %v, want the create and one resend", got)
		}
	})
	t.Run("a conflicting declaration is refused", func(t *testing.T) {
		stub, client := startAdminStub(t, transientCreateAnswers(cluster.CodeUnavailable, func(wire.RingAdminRequest) (wire.RingAdminReply, cluster.Code, string) {
			return wire.RingAdminReply{}, cluster.CodeBucketExists, "bucket B2 exists with another declaration"
		}))
		run := &ringRestoreRun{ctx: context.Background(), client: client, flags: &ringRestoreFlags{}}
		err := run.createBucket(record, "three")
		var refusal *ringclient.Error
		if !errors.As(err, &refusal) || refusal.Code != cluster.CodeBucketExists {
			t.Fatalf("a real conflict returned %v, want the BUCKET_EXISTS refusal", err)
		}
		if got := stub.sent(); len(got) != 2 {
			t.Fatalf("sent %v, want the create and one resend", got)
		}
	})
	t.Run("a refusal that never clears is bounded", func(t *testing.T) {
		stub, client := startAdminStub(t, func(int, wire.RingAdminRequest) (wire.RingAdminReply, cluster.Code, string) {
			return wire.RingAdminReply{}, cluster.CodeUnavailable, "unknown outcome"
		})
		run := &ringRestoreRun{ctx: context.Background(), client: client, flags: &ringRestoreFlags{}}
		err := run.createBucket(record, "three")
		var refusal *ringclient.Error
		if !errors.As(err, &refusal) || refusal.Code != cluster.CodeUnavailable {
			t.Fatalf("returned %v, want the UNAVAILABLE refusal", err)
		}
		if got := stub.sent(); len(got) != restoreDDLTries {
			t.Fatalf("sent %d times, want %d", len(got), restoreDDLTries)
		}
	})
	t.Run("a database create repeats the same way", func(t *testing.T) {
		stub, client := startAdminStub(t, func(n int, request wire.RingAdminRequest) (wire.RingAdminReply, cluster.Code, string) {
			if n == 1 {
				return wire.RingAdminReply{}, cluster.CodeUnavailable, "unknown outcome"
			}
			return wire.RingAdminReply{DatabaseID: 5, RF: 1, Storage: "disk"}, 0, ""
		})
		run := &ringRestoreRun{ctx: context.Background(), client: client, flags: &ringRestoreFlags{}}
		if err := run.createDatabase(&dumpDB{Name: "three", RF: 1, Storage: "disk"}, "three"); err != nil {
			t.Fatalf("a database create answered UNAVAILABLE once stopped the restore: %v", err)
		}
		if got := stub.sent(); len(got) != 2 {
			t.Fatalf("sent %v, want two", got)
		}
	})
}

const giveUpText = "no Raft leader answered in time and the command may have been committed (timeout). Do not run it again yet: run 'nodes' to see who leads and check the cluster state first"

// TestRestoreCompletesWhenACreateWasCommittedButAnsweredWithTheGiveUpText: a create the cluster
// committed but could not confirm is answered UNAVAILABLE with text that says not to run it
// again yet. That text is for a person; the restore sends the create again on purpose, because
// the repeat creates nothing twice: a database that exists is CONFLICT and an equal one is read
// as success (databaseHoldsRecordOptions), and a bucket with an equal declaration answers the
// existing bucket.
func TestRestoreCompletesWhenACreateWasCommittedButAnsweredWithTheGiveUpText(t *testing.T) {
	restoreDDLRetryWait = time.Millisecond
	t.Cleanup(func() { restoreDDLRetryWait = time.Second })

	t.Run("a database", func(t *testing.T) {
		var mu sync.Mutex
		applied := 0
		stub, client := startAdminStub(t, func(_ int, request wire.RingAdminRequest) (wire.RingAdminReply, cluster.Code, string) {
			mu.Lock()
			defer mu.Unlock()
			switch request.Cmd {
			case wire.AdminCreateDatabase:
				if applied == 0 {
					applied++
					return wire.RingAdminReply{}, cluster.CodeUnavailable, giveUpText
				}
				return wire.RingAdminReply{}, cluster.CodeConflict, "database \"three\" already exists"
			default:
				return wire.RingAdminReply{Name: "three", DatabaseID: 5, RF: 1, Storage: "disk", Buckets: []wire.RingAdminListed{}}, 0, ""
			}
		})
		run := &ringRestoreRun{ctx: context.Background(), client: client, flags: &ringRestoreFlags{}}
		if err := run.createDatabase(&dumpDB{Name: "three", RF: 1, Storage: "disk"}, "three"); err != nil {
			t.Fatalf("the restore stopped on a create that had been committed: %v", err)
		}
		if applied != 1 {
			t.Fatalf("the database was created %d times, want once (sent %v)", applied, stub.sent())
		}
	})
	t.Run("a bucket", func(t *testing.T) {
		var mu sync.Mutex
		applied := 0
		_, client := startAdminStub(t, func(_ int, request wire.RingAdminRequest) (wire.RingAdminReply, cluster.Code, string) {
			mu.Lock()
			defer mu.Unlock()
			if applied == 0 {
				applied++
				return wire.RingAdminReply{}, cluster.CodeUnavailable, giveUpText
			}
			return createdBucketReply(request)
		})
		run := &ringRestoreRun{ctx: context.Background(), client: client, flags: &ringRestoreFlags{}}
		if err := run.createBucket(&dumpBucket{Name: "B2", Fields: []dumpField{{Name: "Name", Type: "string"}}}, "three"); err != nil {
			t.Fatalf("the restore stopped on a create that had been committed: %v", err)
		}
		if applied != 1 {
			t.Fatalf("the bucket was created %d times, want once", applied)
		}
	})
}

// TestRestoreCreatesABucketAgainAfterDeclUnavailable (BUG-0977 audit): a create bucket whose
// declaration cannot be read because its slot has no live owner is answered DECL_UNAVAILABLE
// since the server codes that read (it was UNAVAILABLE before, which the restore resent). The
// window is as transient and the repeat as safe, so the restore sends the create again.
func TestRestoreCreatesABucketAgainAfterDeclUnavailable(t *testing.T) {
	restoreDDLRetryWait = time.Millisecond
	t.Cleanup(func() { restoreDDLRetryWait = time.Second })
	record := &dumpBucket{Name: "B2", Fields: []dumpField{{Name: "Name", Type: "string"}}}
	stub, client := startAdminStub(t, transientCreateAnswers(cluster.CodeDeclUnavailable, createdBucketReply))
	run := &ringRestoreRun{ctx: context.Background(), client: client, flags: &ringRestoreFlags{}}
	if err := run.createBucket(record, "three"); err != nil {
		t.Fatalf("a create answered DECL_UNAVAILABLE once and then OK stopped the restore: %v", err)
	}
	if got := stub.sent(); len(got) != 2 {
		t.Fatalf("sent %v, want the create and one resend", got)
	}
}
