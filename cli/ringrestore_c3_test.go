package cli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"reflect"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-go/hoarddbwire"
	"github.com/hoarddb/hoarddb-go/ring"
	ringwire "github.com/hoarddb/hoarddb-wire"
	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/transport"
)

// These tests are C3's acceptance on the dev host: restore and ingest send through
// github.com/hoarddb/hoarddb-go/ring, so every place they decide what a refusal means reads a
// *ring.Error and a ringwire.Code, a frame whose outcome the ring never confirmed is resent
// under the same request id and then reported unknown rather than applied, a create that ended
// unknown is read back instead of sent again blind, a write a member refuses because it has not
// applied the database the run just created is retried and then explained, and a document the
// owner answered unknown is never counted applied. Each test states the user-visible behaviour;
// they fail on this build, where restore and ingest still send through the older client and the
// C3 seam (ringrestore_c3_stub.go) answers nothing.
//
// The names start with TestC3Restore or TestC3Ingest, and no other test in cli/ does, so the
// fast gate selects exactly these ten:
//
//	go test ./cli -count=1 -run '^TestC3(Restore|Ingest)'
//
// The live leg (cli/ringrestore_c3_live_test.go) starts a server and runs on a test VM.

// bug1040Refusal is the answer a member that has not applied a just-created database gives a
// keyed write for one of its buckets (BUG-1040): a bucket id it does not know, in a
// text a person reads as a final refusal. The words are the server's whole sentence
// (cluster/wire/ringserve.go:ringDenied), which is also what a genuine no-role denial answers.
func bug1040Refusal() *ring.Error {
	return &ring.Error{
		Code: ringwire.CodePermissionDenied,
		Message: "this session cannot use that bucket: no bucket has the id the request carried on this node, " +
			"or the user holds no role on the bucket's database that allows this operation. Nothing was done. " +
			"Check the bucket's id with 'describe bucket <bucket> in <database>', and ask an administrator to run " +
			"'grant role <reader or writer>@<database> to <user>' if the user should have access",
	}
}

// createRoleRefusal is a genuine PERMISSION_DENIED that is not BUG-1040: a login that may write
// to a database but not create buckets in it, in the server's words (the same fixture
// cli/ringingest_guard_test.go uses). BUG-1040's catch-up sentence must never be added to it.
func createRoleRefusal() *ring.Error {
	return &ring.Error{
		Code:    ringwire.CodePermissionDenied,
		Message: "this login may write to database app but not create buckets in it; ask an administrator for the db-manager role on app",
	}
}

// stubFrameUnknown replaces the unknown-outcome seam for one test and restores it after.
func stubFrameUnknown(t *testing.T, unknown func(error) bool) {
	t.Helper()
	previous := ringFrameUnknown
	ringFrameUnknown = unknown
	t.Cleanup(func() { ringFrameUnknown = previous })
}

// TestC3RestoreADriverRefusalIsReadThroughWhateverWrappedIt pins the two classifiers restore and
// ingest decide from, on the shapes the driver actually produces. Every admin call is answered
// by ring/admin.go:Client.adminWithID, which wraps the refusal, so a classifier that asserts the
// type on the error itself reads an absent database as "the ring did not answer", and an
// oversized frame as a document's fault. No positive fixture says its cause in words: only the
// code can classify the absent row, so a text match cannot pass this test.
func TestC3RestoreADriverRefusalIsReadThroughWhateverWrappedIt(t *testing.T) {
	t.Run("a wrapped NOT_FOUND is an absent row", func(t *testing.T) {
		wrapped := fmt.Errorf("describe_database: %w", &ring.Error{Code: ringwire.CodeNotFound, Message: "away"})
		if !isRingNotFound(wrapped) {
			t.Error("a NOT_FOUND the driver wrapped was not read as an absent row: admin calls always wrap it")
		}
	})

	t.Run("a refusal of another code is not an absent row", func(t *testing.T) {
		if isRingNotFound(fmt.Errorf("describe_database: %w", &ring.Error{Code: ringwire.CodePermissionDenied,
			Message: "away"})) {
			t.Error("a PERMISSION_DENIED was read as an absent row")
		}
		if isRingNotFound(errors.New("the disk filled while writing")) {
			t.Error("an error the ring did not answer was read as an absent row")
		}
	})

	t.Run("every shape of a frame too large", func(t *testing.T) {
		// The server answers a frame over the cap with INVALID_ARGUMENT and the sentence
		// transport/tcp.go:answerOversizeRequest writes: this is the real text, not an invented one.
		oversize := &transport.FrameTooLargeError{
			BodyLength: transport.MaxFrameLength + 1, Opcode: transport.OpRingBatch, Limit: transport.MaxFrameLength,
		}
		shapes := map[string]error{
			// ringwire refuses to encode a batch of more operations than a frame numbers.
			"the batch encoder": fmt.Errorf("queueing operation 256 of the batch on app.User: %w",
				&ringwire.Error{Code: ringwire.CodeInvalidArgument,
					Message: "a batch of 256 operations is too large: a batch carries at most 255 operations"}),
			// the driver's link refuses to write a frame over the protocol limit.
			"the link": fmt.Errorf("ring: sending the batch: %w", hoarddbwire.ErrFrameTooLarge),
			// a server that was sent one anyway answers INVALID_ARGUMENT with that sentence.
			"the server": fmt.Errorf("ring_batch: %w", &ring.Error{Code: ringwire.CodeInvalidArgument,
				Message: oversize.Error()}),
		}
		for name, shape := range shapes {
			if !isFrameTooLarge(shape) {
				t.Errorf("%s: a frame too large for one frame was not recognised, so the frame is never halved: %v", name, shape)
			}
		}
		if isFrameTooLarge(fmt.Errorf("pushes: %w", &ring.Error{Code: ringwire.CodeInvalidArgument,
			Message: `field "Nope" is not declared in this bucket`})) {
			t.Error("an INVALID_ARGUMENT that does not name the frame limit was read as a frame to halve")
		}
	})
}

// TestC3RestoreEveryRefusalIsReadThroughOneHelper keeps the port from copying a classifier per
// site: one helper reads a refusal out of whatever the driver wrapped it in, and every other file
// reads only the code, so a wrapped admin refusal cannot be read as "the ring did not answer" at a
// site nobody remembered. It also keeps the port from leaving a file on the older client: no C3
// file may name ringclient at all.
func TestC3RestoreEveryRefusalIsReadThroughOneHelper(t *testing.T) {
	helper := map[string]bool{}
	for _, file := range c3FilesUnder(t, ".") {
		body, err := os.ReadFile(file)
		if err != nil {
			t.Fatalf("reading %s: %v", file, err)
		}
		if c3IsRefusalHelper(body) {
			helper[file] = true
		}
	}
	if len(helper) == 0 {
		t.Fatal("no file defines the refusal reader (func ringRefusalOf, func ringRefusalCodeOf), so this guard cannot check anything")
	}
	for _, file := range c3RefusalFiles {
		body, err := os.ReadFile(file)
		if errors.Is(err, fs.ErrNotExist) {
			// The port deletes two of the files this list once named, and a test may run
			// part-way through it: a file that is gone has no refusal site to guard.
			continue
		}
		if err != nil {
			t.Fatalf("reading %s: %v", file, err)
		}
		if helper[file] {
			continue
		}
		for _, banned := range []string{"*ring.Error", "ringclient"} {
			if strings.Contains(string(body), banned) {
				t.Errorf("%s names %s; read the refusal through the one helper (ringRefusalOf or ringRefusalCodeOf) so a wrapped admin refusal is still read as one", file, banned)
			}
		}
	}
}

// c3RefusalFiles are the files C3 owns and keeps: restore, ingest and the member set both verbs
// share. A file the port deletes is not listed (a missing file cannot hold a refusal site); the
// file that defines the reader is exempted by c3IsRefusalHelper wherever the builder keeps it.
var c3RefusalFiles = []string{
	"ringingest_run.go",
	"ringingest_send.go",
	"ringingest_target.go",
	"ringmembers.go",
	"ringrestore.go",
	"ringrestore_apply.go",
	"ringrestore_create.go",
	"ringrestore_links.go",
	"ringrestore_send.go",
	"ringrestore_target.go",
}

// c3IsRefusalHelper reports whether body defines the shared refusal reader. It matches the
// reader's name and not ringexec.go's ringRefusal, which builds a *RingError for the CLI's own
// reports and reads nothing: that constructor used to satisfy this guard, which made its "no
// helper" fatal unreachable.
func c3IsRefusalHelper(body []byte) bool {
	for _, line := range strings.Split(string(body), "\n") {
		if strings.HasPrefix(line, "func ringRefusalOf(") || strings.HasPrefix(line, "func ringRefusalCodeOf(") ||
			strings.HasPrefix(line, "func ringRefusalOf(") {
			return true
		}
	}
	return false
}

// c3FilesUnder returns every Go file below root, so a file the port adds is guarded the day it
// appears.
func c3FilesUnder(t *testing.T, root string) []string {
	t.Helper()
	entries, err := os.ReadDir(root)
	if err != nil {
		t.Fatalf("reading %s: %v", root, err)
	}
	var files []string
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".go") {
			continue
		}
		files = append(files, entry.Name())
	}
	return files
}

// unknownFrameTransport fails every send with err and records the request id and the operation
// count of each one.
type unknownFrameTransport struct {
	err  error
	ids  [][16]byte
	docs []int
}

func (u *unknownFrameTransport) NextRequestID() [16]byte {
	var id [16]byte
	id[0] = byte(len(u.ids) + 1)
	return id
}

func (u *unknownFrameTransport) Send(_ context.Context, ops []restoreOp, id [16]byte) ([]ringDocAnswer, error) {
	u.ids = append(u.ids, id)
	u.docs = append(u.docs, len(ops))
	return nil, u.err
}

func (u *unknownFrameTransport) close() error { return nil }

// TestC3RestoreAnUnknownFrameIsResentUnderTheSameRequestIDThenStopsUnknown: a frame that was
// written and never answered may or may not have been applied. It is sent again whole under the
// same request id, where the owner answers Deduped for what it applied, and when the sends run out
// the run stops with the outcome unknown (exit 8) instead of reporting the operations restored.
func TestC3RestoreAnUnknownFrameIsResentUnderTheSameRequestIDThenStopsUnknown(t *testing.T) {
	sentinel := errors.New("ring: the connection to 127.0.0.1:7433 ended")
	stubFrameUnknown(t, func(err error) bool { return errors.Is(err, sentinel) })
	script := &unknownFrameTransport{err: sentinel}
	sender := &restoreSender{transport: script, pause: func(context.Context, int) error { return nil }}
	ops := []restoreOp{
		{kind: restoreInsert, database: "app", bucket: "User", id: "one"},
		{kind: restorePush, database: "app", bucket: "User", id: "one", field: "Purchases"},
	}

	answers, err := sender.send(context.Background(), ops)
	if err == nil {
		t.Fatalf("a frame that was never answered came back as %d answers: the run would report the operations restored", len(answers))
	}
	var unknown *restoreUnknownError
	if !errors.As(err, &unknown) {
		t.Fatalf("a frame that was never answered failed as %v; want the outcome declared unknown, exit %d", err, ExitUnavailable)
	}
	if want := ringMaxResends + 1; len(script.ids) != want {
		t.Errorf("the frame was sent %d times, want %d (the first send and %d resends)", len(script.ids), want, ringMaxResends)
	}
	for index, id := range script.ids {
		if id != script.ids[0] {
			t.Errorf("send %d went out under request id %x; a resend must reuse %x, or the owner cannot answer Deduped", index, id, script.ids[0])
		}
		if script.docs[index] != len(ops) {
			t.Errorf("send %d carried %d operations, want the whole frame's %d: a resend replays the same operations at the same positions", index, script.docs[index], len(ops))
		}
	}
	if !strings.Contains(err.Error(), "were sent and the ring never confirmed them") {
		t.Errorf("the failure does not say the outcome is unknown: %v", err)
	}
	if answers != nil {
		t.Errorf("the sender returned %d answers for a frame nobody answered", len(answers))
	}
	if got := restoreExit(context.Background(), err); got != ExitUnavailable {
		t.Errorf("the unknown frame exits %d, want %d", got, ExitUnavailable)
	}
}

// createSourceStub answers the four calls of a restore's create path without a node: one create
// answer, one read-back answer, and a count of each. A test asserts that the port made exactly one
// of each, because the read-back is the thing a blind resend skips.
type createSourceStub struct {
	createErr   error
	databaseRow *ring.DatabaseDescription
	bucketRow   *ring.BucketInfo
	describeErr error
	creates     int
	describes   int
}

func (s *createSourceStub) CreateDatabaseWithStorage(context.Context, string, int32, string) (ring.DatabaseInfo, error) {
	s.creates++
	return ring.DatabaseInfo{}, s.createErr
}

func (s *createSourceStub) CreateDatabaseBuffered(context.Context, string, int32, string) (ring.DatabaseInfo, error) {
	s.creates++
	return ring.DatabaseInfo{}, s.createErr
}

func (s *createSourceStub) SyncDatabase(context.Context, string) (ring.DatabaseSync, error) {
	return ring.DatabaseSync{}, s.createErr
}

func (s *createSourceStub) AlterDatabaseDurable(context.Context, string) (ring.DatabaseSync, error) {
	return ring.DatabaseSync{}, s.createErr
}

func (s *createSourceStub) CreateBucketExpiring(context.Context, string, string, string, []ring.FieldDecl) (ring.BucketInfo, error) {
	s.creates++
	return ring.BucketInfo{}, s.createErr
}

func (s *createSourceStub) DescribeDatabase(_ context.Context, _ string, _ ring.PageRequest) (ring.DatabaseDescription, error) {
	s.describes++
	if s.databaseRow == nil {
		return ring.DatabaseDescription{}, s.describeErr
	}
	return *s.databaseRow, nil
}

func (s *createSourceStub) DescribeBucket(context.Context, string, string) (ring.BucketInfo, error) {
	s.describes++
	if s.bucketRow == nil {
		return ring.BucketInfo{}, s.describeErr
	}
	return *s.bucketRow, nil
}

// requireOneReadBack asserts the shape every unknown-outcome create has: one send, one read-back,
// and never a second send.
func requireOneReadBack(t *testing.T, source *createSourceStub) {
	t.Helper()
	if source.creates != 1 {
		t.Errorf("the create was sent %d times, want one: a create whose outcome is unknown is read back, never sent again blind", source.creates)
	}
	if source.describes != 1 {
		t.Errorf("the row was read back %d times, want one: without the read-back the restore cannot know whether the create made somebody else's row", source.describes)
	}
}

// c3AbsentBucketTarget answers the applier's absence check with NOT_FOUND, which is what a fresh
// target answers, and nothing else: pass 2 is not part of these subtests. It implements the
// target seam as it is typed on this build; C3.2 retypes it onto ring.* with the rest of the file.
type c3AbsentBucketTarget struct{}

func (c3AbsentBucketTarget) DescribeDatabase(context.Context, string, ring.PageRequest) (ring.DatabaseDescription, error) {
	return ring.DatabaseDescription{}, &ring.Error{Code: ringwire.CodeNotFound, Message: "there is no database"}
}

func (c3AbsentBucketTarget) ShowBuckets(context.Context, string, ring.PageRequest) (ring.BucketPage, error) {
	return ring.BucketPage{}, nil
}

func (c3AbsentBucketTarget) DescribeBucket(context.Context, string, string) (ring.BucketInfo, error) {
	return ring.BucketInfo{}, &ring.Error{Code: ringwire.CodeNotFound, Message: "there is no bucket"}
}

// TestC3RestoreAnUnknownCreateIsReadBackNotSentAgain: a create_database or create_bucket that ends
// on an unknown outcome may or may not have made the row. The restore's create path reads the row
// back, once, and goes on only when the row is the one the dump asks for: it never sends the create
// again blind, and it never adopts a row that belongs to somebody else. The comparison covers
// everything a create can differ in — the field table including each link target, the expire field
// of the bucket and of each queue field, every aggregate, and the storage word (empty asks for the
// default, which is disk) — and the refusal names what differs.
func TestC3RestoreAnUnknownCreateIsReadBackNotSentAgain(t *testing.T) {
	sentinel := errors.New("ring: the link ended")
	stubFrameUnknown(t, func(err error) bool { return errors.Is(err, sentinel) })

	t.Run("a plain bucket that holds the declaration is adopted", func(t *testing.T) {
		source := &createSourceStub{createErr: sentinel, bucketRow: &ring.BucketInfo{
			Database: "app", Name: "User",
			Fields: []ring.FieldInfo{{Name: dumpBucketIDField, Type: "string"}, {Name: "Name", Type: "string"}},
		}}
		record := &dumpBucket{Name: "User", DB: "app", Fields: []dumpField{{Name: "Name", Type: "string"}}}
		decls := []ring.FieldDecl{{Name: "Name", Type: "string"}}
		if err := restoreCreateBucket(context.Background(), source, record, "app", decls); err != nil {
			t.Errorf("a bucket that holds the record's declaration was not adopted: %v", err)
		}
		requireOneReadBack(t, source)
	})

	t.Run("a bucket with another field is refused, naming it", func(t *testing.T) {
		source := &createSourceStub{createErr: sentinel, bucketRow: &ring.BucketInfo{
			Database: "app", Name: "User",
			Fields: []ring.FieldInfo{{Name: dumpBucketIDField, Type: "string"},
				{Name: "Name", Type: "string"}, {Name: "Age", Type: "int"}},
		}}
		record := &dumpBucket{Name: "User", DB: "app", Fields: []dumpField{{Name: "Name", Type: "string"}}}
		decls := []ring.FieldDecl{{Name: "Name", Type: "string"}}
		err := restoreCreateBucket(context.Background(), source, record, "app", decls)
		if err == nil {
			t.Fatal("a bucket of the same name with another declaration was adopted, so the restore would fill somebody else's bucket")
		}
		if !strings.Contains(err.Error(), "Age") {
			t.Errorf("the refusal does not name the field that differs: %v", err)
		}
		requireOneReadBack(t, source)
	})

	t.Run("a linked bucket is compared through the link it was created with", func(t *testing.T) {
		source := &createSourceStub{createErr: sentinel, bucketRow: &ring.BucketInfo{
			Database: "app", Name: "Order",
			Fields: []ring.FieldInfo{{Name: dumpBucketIDField, Type: "string"},
				{Name: "Lines", Type: "hashStore", Of: "app.Line"}},
		}}
		record := &dumpBucket{Name: "Order", DB: "app",
			Fields: []dumpField{{Name: "Lines", Type: "hashStore", Of: "app.Line"}}}
		decls := []ring.FieldDecl{{Name: "Lines", Type: "hashStore", Of: "app.Line"}}
		if err := restoreCreateBucket(context.Background(), source, record, "app", decls); err != nil {
			t.Errorf("a bucket whose link points where the dump asks was not adopted: %v", err)
		}
		requireOneReadBack(t, source)
	})

	t.Run("a bucket whose link points elsewhere is refused, naming the target", func(t *testing.T) {
		source := &createSourceStub{createErr: sentinel, bucketRow: &ring.BucketInfo{
			Database: "app", Name: "Order",
			Fields: []ring.FieldInfo{{Name: dumpBucketIDField, Type: "string"},
				{Name: "Lines", Type: "hashStore", Of: "app.Invoice"}},
		}}
		record := &dumpBucket{Name: "Order", DB: "app",
			Fields: []dumpField{{Name: "Lines", Type: "hashStore", Of: "app.Line"}}}
		decls := []ring.FieldDecl{{Name: "Lines", Type: "hashStore", Of: "app.Line"}}
		err := restoreCreateBucket(context.Background(), source, record, "app", decls)
		if err == nil {
			t.Fatal("a bucket whose link points at another bucket was adopted, so every element of this restore would join the wrong bucket")
		}
		for _, want := range []string{"app.Line", "app.Invoice"} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("the refusal does not name %q, so it does not say which link differs: %v", want, err)
			}
		}
		requireOneReadBack(t, source)
	})

	t.Run("a bucket with another aggregate is refused, naming it", func(t *testing.T) {
		source := &createSourceStub{createErr: sentinel, bucketRow: &ring.BucketInfo{
			Database: "app", Name: "User",
			Fields: []ring.FieldInfo{{Name: dumpBucketIDField, Type: "string"},
				{Name: "Purchases", Type: "fifoStore"}},
			Aggregates: []ring.AggregateInfo{{Store: "Purchases", Kind: "count by", By: "Name"}},
		}}
		record := &dumpBucket{Name: "User", DB: "app",
			Fields:     []dumpField{{Name: "Purchases", Type: "fifoStore"}},
			Aggregates: []dumpAggregate{{Store: "Purchases", Kind: "count by", By: "Age"}},
		}
		decls := []ring.FieldDecl{{Name: "Purchases", Type: "fifoStore",
			Aggregates: []ring.AggregateDecl{{Kind: "count by", By: "Age"}}}}
		err := restoreCreateBucket(context.Background(), source, record, "app", decls)
		if err == nil {
			t.Fatal("a bucket whose aggregate differs was adopted, so the aggregate would be double-counted for the life of the bucket")
		}
		for _, want := range []string{"Purchases", "Age"} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("the refusal does not name %q, so it does not say which aggregate differs: %v", want, err)
			}
		}
		requireOneReadBack(t, source)
	})

	t.Run("a bucket with another expire field is refused, naming it", func(t *testing.T) {
		source := &createSourceStub{createErr: sentinel, bucketRow: &ring.BucketInfo{
			Database: "app", Name: "User",
			Fields: []ring.FieldInfo{{Name: dumpBucketIDField, Type: "string"}, {Name: "Name", Type: "string"}},
		}}
		record := &dumpBucket{Name: "User", DB: "app",
			Fields: []dumpField{{Name: "Name", Type: "string"}}, ExpireField: "ExpiresAt"}
		decls := []ring.FieldDecl{{Name: "Name", Type: "string"}}
		err := restoreCreateBucket(context.Background(), source, record, "app", decls)
		if err == nil {
			t.Fatal("a bucket whose expire field differs was adopted, so the restore's documents would never expire")
		}
		if !strings.Contains(err.Error(), "ExpiresAt") {
			t.Errorf("the refusal does not name the expire field that differs: %v", err)
		}
		requireOneReadBack(t, source)
	})

	t.Run("a queue field with another expiry path is refused, naming it", func(t *testing.T) {
		source := &createSourceStub{createErr: sentinel, bucketRow: &ring.BucketInfo{
			Database: "app", Name: "User",
			Fields: []ring.FieldInfo{{Name: dumpBucketIDField, Type: "string"},
				{Name: "Events", Type: "fifoStore"}},
			ExpireStores: []ring.ExpireStoreInfo{{Field: "Events", Path: "Wrong"}},
		}}
		record := &dumpBucket{Name: "User", DB: "app",
			Fields: []dumpField{{Name: "Events", Type: "fifoStore", ExpirePath: "At"}}}
		decls := []ring.FieldDecl{{Name: "Events", Type: "fifoStore", ExpirePath: "At"}}
		err := restoreCreateBucket(context.Background(), source, record, "app", decls)
		if err == nil {
			t.Fatal("a bucket whose queue field expires at another path was adopted, so the restore's elements would never expire")
		}
		for _, want := range []string{"Events", "At"} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("the refusal does not name %q, so it does not say which expiry path differs: %v", want, err)
			}
		}
		requireOneReadBack(t, source)
	})

	t.Run("the bucket is not there", func(t *testing.T) {
		source := &createSourceStub{createErr: sentinel, describeErr: fmt.Errorf("describe_bucket: %w",
			&ring.Error{Code: ringwire.CodeNotFound, Message: `there is no bucket "User" in database "app"`})}
		record := &dumpBucket{Name: "User", DB: "app", Fields: []dumpField{{Name: "Name", Type: "string"}}}
		decls := []ring.FieldDecl{{Name: "Name", Type: "string"}}
		err := restoreCreateBucket(context.Background(), source, record, "app", decls)
		if err == nil {
			t.Fatal("a create that ended unknown and a bucket that is not there was read as success")
		}
		for _, want := range []string{"may or may not have been applied", "describe bucket User in app", "Nothing was written into it"} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("the refusal does not say %q: %v", want, err)
			}
		}
		requireOneReadBack(t, source)
	})

	t.Run("an empty storage word is adopted against the default, which is disk", func(t *testing.T) {
		source := &createSourceStub{createErr: sentinel, databaseRow: &ring.DatabaseDescription{
			Name: "app", RF: 3, Storage: "disk",
		}}
		record := &dumpDB{Name: "app", RF: 3}
		if err := restoreCreateDatabase(context.Background(), source, record, "app", false); err != nil {
			t.Errorf("a record that asks for the default storage was not adopted against the disk row the server made: %v", err)
		}
		requireOneReadBack(t, source)
	})

	t.Run("the database holds another factor", func(t *testing.T) {
		source := &createSourceStub{createErr: sentinel, databaseRow: &ring.DatabaseDescription{
			Name: "app", RF: 1, Storage: "disk",
		}}
		record := &dumpDB{Name: "app", RF: 3, Storage: "disk"}
		err := restoreCreateDatabase(context.Background(), source, record, "app", false)
		if err == nil {
			t.Fatal("a database that exists with another replication factor was adopted, so the restore would write into somebody else's layout")
		}
		for _, want := range []string{"1", "3"} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("the refusal does not name %q, so it does not say what differs: %v", want, err)
			}
		}
		requireOneReadBack(t, source)
	})

	t.Run("the database is not there", func(t *testing.T) {
		source := &createSourceStub{createErr: sentinel, describeErr: fmt.Errorf("describe_database: %w",
			&ring.Error{Code: ringwire.CodeNotFound, Message: `there is no database "app"`})}
		record := &dumpDB{Name: "app", RF: 3, Storage: "disk"}
		err := restoreCreateDatabase(context.Background(), source, record, "app", false)
		if err == nil {
			t.Fatal("a create that ended unknown and a row that is not there was read as success")
		}
		for _, want := range []string{"may or may not have been applied", "describe database app", "Nothing was written into it"} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("the refusal does not say %q: %v", want, err)
			}
		}
		requireOneReadBack(t, source)
	})

	// The subtests below drive the create path the applier calls, not the free functions: the
	// applier's own method is the only thing that can send a create, and a build whose applier
	// never reads the row back must fail here.
	t.Run("the applier's own bucket create reads the row back", func(t *testing.T) {
		source := &createSourceStub{createErr: sentinel, bucketRow: &ring.BucketInfo{
			Database: "app", Name: "User",
			Fields: []ring.FieldInfo{{Name: dumpBucketIDField, Type: "string"}, {Name: "Name", Type: "string"}},
		}}
		run := &ringRestoreRun{ctx: context.Background(), stderr: io.Discard, stdout: io.Discard,
			flags: &ringRestoreFlags{}, creates: source, target: c3AbsentBucketTarget{}}
		record := &dumpBucket{Name: "User", DB: "app", Fields: []dumpField{{Name: "Name", Type: "string"}}}
		if err := run.createBucket(record, "app"); err != nil {
			t.Errorf("the applier's own create path did not adopt a bucket that holds the declaration: %v", err)
		}
		requireOneReadBack(t, source)
	})

	t.Run("the applier's own database create reads the row back", func(t *testing.T) {
		source := &createSourceStub{createErr: sentinel, databaseRow: &ring.DatabaseDescription{
			Name: "app", RF: 3, Storage: "disk",
		}}
		run := &ringRestoreRun{ctx: context.Background(), stderr: io.Discard, stdout: io.Discard,
			flags: &ringRestoreFlags{}, creates: source}
		if err := run.createDatabase(&dumpDB{Name: "app", RF: 3, Storage: "disk"}, "app"); err != nil {
			t.Errorf("the applier's own create path did not adopt a database that holds the record's options: %v", err)
		}
		requireOneReadBack(t, source)
	})

	t.Run("a linked bucket created ahead is compared through the renamed link the create sent", func(t *testing.T) {
		// --as renames the link target the create carries (app.Line becomes app2.Line), so the
		// row the read-back finds holds the renamed target and the record holds the dump's. A
		// comparison that reads the record instead of the declaration refuses a correct adoption.
		flags := &ringRestoreFlags{database: "app", as: "app2"}
		source := &createSourceStub{createErr: sentinel, bucketRow: &ring.BucketInfo{
			Database: "app2", Name: "Order",
			Fields: []ring.FieldInfo{{Name: dumpBucketIDField, Type: "string"},
				{Name: "Lines", Type: "hashStore", Of: "app2.Line"}},
		}}
		run := &ringRestoreRun{ctx: context.Background(), stderr: io.Discard, stdout: io.Discard,
			flags: flags, creates: source, target: c3AbsentBucketTarget{}}
		applier := &restoreApplier{run: run}
		record := &dumpBucket{Name: "Order", DB: "app",
			Fields: []dumpField{{Name: "Lines", Type: "hashStore", Of: "app.Line"}}}
		if err := applier.createAheadBucket(record); err != nil {
			t.Errorf("the applier's ahead create did not adopt its row: a bucket whose link the restore renamed was refused: %v", err)
		}
		requireOneReadBack(t, source)
	})

	t.Run("a read-back that fails for another reason is reported, not adopted", func(t *testing.T) {
		source := &createSourceStub{createErr: sentinel,
			describeErr: fmt.Errorf("describe_bucket: %w", context.DeadlineExceeded)}
		record := &dumpBucket{Name: "User", DB: "app", Fields: []dumpField{{Name: "Name", Type: "string"}}}
		decls := []ring.FieldDecl{{Name: "Name", Type: "string"}}
		err := restoreCreateBucket(context.Background(), source, record, "app", decls)
		if err == nil {
			t.Fatal("a read-back that timed out was read as success, so the restore writes into a bucket it never confirmed")
		}
		for _, want := range []string{"read back", "describe bucket User in app"} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("the refusal does not say %q, so it does not report the read-back's own failure: %v", want, err)
			}
		}
		if strings.Contains(err.Error(), "Nothing was written into it") {
			t.Errorf("a read-back that failed was reported as a row that is not there, which asserts the create wrote nothing: %v", err)
		}
		requireOneReadBack(t, source)
	})
}

// answeredTransport answers each Send from answer and records every request id.
type answeredTransport struct {
	answer func(send int, ops []restoreOp) []ringDocAnswer
	ids    [][16]byte
}

func (a *answeredTransport) NextRequestID() [16]byte {
	var id [16]byte
	id[0] = byte(len(a.ids) + 1)
	return id
}

func (a *answeredTransport) Send(_ context.Context, ops []restoreOp, id [16]byte) ([]ringDocAnswer, error) {
	a.ids = append(a.ids, id)
	return a.answer(len(a.ids)-1, ops), nil
}

func (a *answeredTransport) close() error { return nil }

// TestC3RestoreAWriteRefusedByAMemberBehindIsRetriedThenExplained: a member that has not applied
// the database a run just created answers a keyed write PERMISSION_DENIED with the "no bucket has
// the id" text (BUG-1040). The write was not applied, so the frame is sent again whole under the
// same request id, and a run that still meets it stops with the ring's refusal and a sentence.
// That sentence may state only what the CLI knows: the text is also the genuine no-role denial's,
// so it names both causes, keeps the server's own 'describe bucket' and 'grant role' advice, and is
// added only to that one refusal and code, never to another PERMISSION_DENIED.
func TestC3RestoreAWriteRefusedByAMemberBehindIsRetriedThenExplained(t *testing.T) {
	t.Run("the branch is matched by its pinned prefix and code", func(t *testing.T) {
		if !strings.HasPrefix(bug1040Refusal().Message, writeCatchUpPrefix) {
			t.Errorf("the CLI matches %q, which is not the opening of the server's sentence %q", writeCatchUpPrefix, bug1040Refusal().Message)
		}
		if !ringWriteTransient(bug1040Refusal()) {
			t.Error("a write a member refused because it has not caught up was not read as transient, so the frame is never sent again")
		}
		if ringWriteTransient(createRoleRefusal()) {
			t.Error("a genuine no-role denial was read as a member that has not caught up, so a permission problem would be retried and explained as a race")
		}
		if ringWriteTransient(&ring.Error{Code: ringwire.CodeConflict, Message: bug1040Refusal().Message}) {
			t.Error("a CONFLICT carrying the catch-up sentence was read as transient: the branch is the PERMISSION_DENIED code and the pinned prefix, and a conflict is an answer that is not going to change")
		}
	})

	t.Run("the member catches up and the frame goes in", func(t *testing.T) {
		script := &answeredTransport{answer: func(send int, ops []restoreOp) []ringDocAnswer {
			answers := make([]ringDocAnswer, len(ops))
			if send == 0 {
				answers[0].Err = bug1040Refusal()
			}
			return answers
		}}
		sender := &restoreSender{transport: script, pause: func(context.Context, int) error { return nil }}
		ops := []restoreOp{{kind: restorePush, database: "app", bucket: "User", id: "one", field: "Purchases"}}
		answers, err := sender.send(context.Background(), ops)
		if err != nil {
			t.Fatalf("the frame was not sent again after a member that had not caught up: %v", err)
		}
		if answers[0].Err != nil {
			t.Fatalf("the answer is still the refusal of a member that was behind: %v", answers[0].Err)
		}
		if len(script.ids) != 2 || script.ids[0] != script.ids[1] {
			t.Errorf("the frame was sent %d times with ids %x, want the same frame twice under one id", len(script.ids), script.ids)
		}
	})

	t.Run("the refusal is explained when it persists", func(t *testing.T) {
		fix := writeCatchUpFix()
		if fix == "" {
			t.Fatal("the run prints no sentence for a write refused by a member that has not caught up, so a person reads it as a permission problem")
		}
		// The sentence may not assert a cause the CLI cannot know: the same words are a genuine
		// no-role denial's, so it must offer the possibility and leave the server's advice standing.
		for _, want := range []string{"If this write was refused", "has not yet applied", "again", "nodes", "describe bucket", "grant role", "Nothing needs cleaning up"} {
			if !strings.Contains(fix, want) {
				t.Errorf("the sentence does not say %q: %q", want, fix)
			}
		}
		op := restoreOp{kind: restorePush, database: "app", bucket: "User", id: "one", field: "Purchases"}
		refused := &restoreRefusedError{op: op, cause: bug1040Refusal()}
		if text := refused.Error(); !strings.Contains(text, fix) {
			t.Errorf("a restore that stops on the refusal does not carry the sentence: %q", text)
		}
		doc := ringIngestDoc{Ordinal: 3, ID: "one"}
		failure := ringDocFailure{Doc: doc, Err: bug1040Refusal()}
		if text := failure.text("users.jsonl"); !strings.Contains(text, fix) {
			t.Errorf("an ingest that stops on the refusal does not carry the sentence: %q", text)
		}
	})

	t.Run("a genuine no-role denial does not carry the sentence", func(t *testing.T) {
		fix := writeCatchUpFix()
		if fix == "" {
			t.Fatal("there is no sentence to place, so this subtest cannot check where it goes")
		}
		op := restoreOp{kind: restorePush, database: "app", bucket: "User", id: "one", field: "Purchases"}
		if text := (&restoreRefusedError{op: op, cause: createRoleRefusal()}).Error(); strings.Contains(text, fix) {
			t.Errorf("a restore that stops on a login without the role carries the catch-up sentence, which names the wrong cause: %q", text)
		}
		doc := ringIngestDoc{Ordinal: 3, ID: "one"}
		if text := (ringDocFailure{Doc: doc, Err: createRoleRefusal()}).text("users.jsonl"); strings.Contains(text, fix) {
			t.Errorf("an ingest that stops on a login without the role carries the catch-up sentence, which names the wrong cause: %q", text)
		}
	})
}

// TestC3RestoreAnUnknownOutcomeIsTheDriversPropertyNotItsWords: the driver exports the predicate
// and the type is unexported, so the CLI asks it instead of matching a phrase. A text that merely
// says a write "may or may not have been applied" is not an outcome of ours, and a script must not
// read it as one: only a failure the driver declares unknown exits 8 with the advice to read the
// document back.
func TestC3RestoreAnUnknownOutcomeIsTheDriversPropertyNotItsWords(t *testing.T) {
	t.Run("the seam is the driver's predicate", func(t *testing.T) {
		got := reflect.ValueOf(ringFrameUnknown).Pointer()
		want := reflect.ValueOf(ring.IsUnknownOutcome).Pointer()
		if got != want {
			t.Error("the unknown-outcome question is not ring.IsUnknownOutcome: a phrase match cannot tell a refusal from a frame that may have been applied")
		}
	})

	t.Run("the session reads a declared unknown outcome as exit 8", func(t *testing.T) {
		sentinel := errors.New("ring: the connection to 127.0.0.1:7433 ended after the write")
		stubFrameUnknown(t, func(err error) bool { return errors.Is(err, sentinel) })
		failed := ringFailure(sentinel)
		if failed.Exit != ExitUnavailable {
			t.Errorf("a write whose outcome is unknown exits %d, want %d: a script must not resend it blindly", failed.Exit, ExitUnavailable)
		}
		if !strings.Contains(failed.Message, `'db.<bucket>["<id>"].get()'`) {
			t.Errorf("the text does not say to read the document back: %q", failed.Message)
		}
	})

	t.Run("the words alone are not an unknown outcome", func(t *testing.T) {
		failed := ringFailure(errors.New(driverUnknownWriteText))
		if failed.Exit == ExitUnavailable {
			t.Errorf("an error that only says \"may or may not have applied it\" exits %d; only ring.IsUnknownOutcome may answer that: %q", failed.Exit, failed.Message)
		}
	})
}

// TestC3RestoreThePortKeepsNoSecondWay guards what the port deletes, which no behavioural test can
// see: the CLI's own create loop and its second-client redial must be gone, the ingest transport
// must carry the owner's outcome (BUG-1041), and the imports guard must walk the package that
// hands every tool a login, so the day the older client goes the guard sees it. The create path is
// not here: a create file that names its own read-back can be a file whose applier never calls it,
// so it is pinned by the applier-level subtests of the create test instead.
func TestC3RestoreThePortKeepsNoSecondWay(t *testing.T) {
	t.Run("no create loop and no redial of its own", func(t *testing.T) {
		for _, name := range []string{"restoreDDLTries", "restoreDDLRetryWait", "retryCreate", "resendsCreate"} {
			for _, file := range c3FilesUnder(t, ".") {
				if file == "ringrestore_c3_test.go" {
					// This file names them in order to look for them; the files it guards do not.
					continue
				}
				body, err := os.ReadFile(file)
				if err != nil {
					t.Fatalf("reading %s: %v", file, err)
				}
				if strings.Contains(string(body), name) {
					t.Errorf("%s still names %s; the driver's admin layer resends a create under one id until the caller's deadline, so the CLI's own loop multiplies the wait and hides the driver's notice", file, name)
				}
			}
		}
		for _, file := range []string{"ringrestore_send.go", "ringingest_send.go", "ringrestore.go", "ringingest_run.go"} {
			body, err := os.ReadFile(file)
			if errors.Is(err, fs.ErrNotExist) {
				continue
			}
			if err != nil {
				t.Fatalf("reading %s: %v", file, err)
			}
			for _, banned := range []string{"ringRedial", "redialRing", "func (s *restoreSender) reconnect", "func (s *ringBatchSender) reconnect"} {
				if strings.Contains(string(body), banned) {
					t.Errorf("%s still names %s; the driver's pool redials its own links, so a second client per run is a second argon2id derivation for no gain", file, banned)
				}
			}
		}
	})

	t.Run("the ingest transport carries the owner's outcome", func(t *testing.T) {
		body, err := os.ReadFile("ringingest_send.go")
		if err != nil {
			t.Fatalf("reading ringingest_send.go: %v", err)
		}
		if !strings.Contains(string(body), "Write.Outcome") {
			t.Error("ringingest_send.go never reads Write.Outcome, so a document the owner answered unknown is counted applied (BUG-1041)")
		}
	})
}

// unknownUpsertTransport fails every upsert frame with err and records the request id of each.
type unknownUpsertTransport struct {
	err   error
	ids   [][16]byte
	frame []int
}

func (u *unknownUpsertTransport) NextRequestID() [16]byte {
	var id [16]byte
	id[0] = byte(len(u.ids) + 1)
	return id
}

func (u *unknownUpsertTransport) Upserts(_ context.Context, _, _ string, docs []ringIngestDoc, id [16]byte) ([]ringDocAnswer, error) {
	u.ids = append(u.ids, id)
	u.frame = append(u.frame, len(docs))
	return nil, u.err
}

func (u *unknownUpsertTransport) close() error { return nil }

// TestC3IngestAnUnknownFrameIsResentThenReportedWithItsSpan: ingest sends every document as an
// upsert, so an unanswered frame is sent again whole under the same request id; when the sends run
// out the run names the span of documents whose outcome is unknown and stops at exit 8, because the
// report may not count a document it cannot say was written.
func TestC3IngestAnUnknownFrameIsResentThenReportedWithItsSpan(t *testing.T) {
	sentinel := errors.New("ring: no answer to RING_BATCH before the deadline")
	stubFrameUnknown(t, func(err error) bool { return errors.Is(err, sentinel) })
	script := &unknownUpsertTransport{err: sentinel}
	sender := &ringBatchSender{
		database: "app", bucket: "User", transport: script,
		pause:        func(context.Context, int) error { return nil },
		maxDocuments: ringMaxBatchDocuments, maxBytes: ringFrameByteBudget,
	}
	docs := []ringIngestDoc{{Ordinal: 7, ID: "one"}, {Ordinal: 8, ID: "two"}}

	failures, err := sender.sendFrame(context.Background(), docs)
	if err == nil {
		t.Fatalf("a frame nobody answered came back as %d document failures: the run would count the documents applied or refused", len(failures))
	}
	var unknown *ringOutcomeUnknownError
	if !errors.As(err, &unknown) {
		t.Fatalf("an unanswered frame failed as %v; want the outcome declared unknown, exit %d", err, ExitUnavailable)
	}
	if unknown.FirstOrdinal != 7 || unknown.LastOrdinal != 8 || unknown.Documents != 2 {
		t.Errorf("the unknown span is %d to %d of %d documents, want 7 to 8 of 2", unknown.FirstOrdinal, unknown.LastOrdinal, unknown.Documents)
	}
	if want := ringMaxResends + 1; len(script.ids) != want {
		t.Errorf("the frame was sent %d times, want %d", len(script.ids), want)
	}
	for index, id := range script.ids {
		if id != script.ids[0] {
			t.Errorf("send %d went out under request id %x; a resend must reuse %x", index, id, script.ids[0])
		}
		if script.frame[index] != len(docs) {
			t.Errorf("send %d carried %d documents, want the whole frame's %d: a resend replays the same documents at the same positions", index, script.frame[index], len(docs))
		}
	}

	// The run's own classification: an unknown outcome is exit 8 and names the command to run
	// again, which is safe because every document is an upsert.
	var outcome ringIngestOutcome
	(&ringIngestRun{}).stopOnSendError(context.Background(), &outcome, err)
	if outcome.stopExit != ExitUnavailable {
		t.Errorf("the run stops at exit %d, want %d", outcome.stopExit, ExitUnavailable)
	}
	for _, want := range []string{"documents 7 to 8", "Run the same command again", "upsert"} {
		if !strings.Contains(outcome.stopped, want) {
			t.Errorf("the stop text does not say %q: %q", want, outcome.stopped)
		}
	}
}

// answeredUpsertTransport answers a frame the way the driver does: one answer per document, with
// the owner's outcome, and no error at all.
type answeredUpsertTransport struct{ answers []ringDocAnswer }

func (a *answeredUpsertTransport) NextRequestID() [16]byte { return [16]byte{1} }

func (a *answeredUpsertTransport) Upserts(_ context.Context, _, _ string, docs []ringIngestDoc, _ [16]byte) ([]ringDocAnswer, error) {
	if len(a.answers) != len(docs) {
		return nil, fmt.Errorf("the stub answers %d documents, the frame carries %d", len(a.answers), len(docs))
	}
	return a.answers, nil
}

func (a *answeredUpsertTransport) close() error { return nil }

// TestC3IngestAnUnknownAnswerIsNotCountedApplied is BUG-1041's acceptance: a batch answer carries
// a per-document outcome, and one value, "unknown", says the owner holds the document durably but
// can no longer vouch that it reached enough copies. Ingest must not count it applied or refused:
// it stops at exit 8 and names the span, exactly as for a frame nobody answered. An answer the
// owner marked applied or deduped is counted as before.
func TestC3IngestAnUnknownAnswerIsNotCountedApplied(t *testing.T) {
	t.Run("an unknown outcome stops the run and names the span", func(t *testing.T) {
		script := &answeredUpsertTransport{answers: []ringDocAnswer{
			{Outcome: ringDocOutcomeUnknown}, {Outcome: ringDocOutcomeUnknown},
		}}
		sender := &ringBatchSender{
			database: "app", bucket: "User", transport: script,
			pause:        func(context.Context, int) error { return nil },
			maxDocuments: ringMaxBatchDocuments, maxBytes: ringFrameByteBudget,
		}
		docs := []ringIngestDoc{{Ordinal: 7, ID: "one"}, {Ordinal: 8, ID: "two"}}

		failures, err := sender.sendFrame(context.Background(), docs)
		if len(failures) != 0 {
			t.Errorf("the run recorded %d refused documents; a write the owner could not vouch for is not a refusal of the input", len(failures))
		}
		var unknown *ringOutcomeUnknownError
		if !errors.As(err, &unknown) {
			t.Fatalf("an answer with no error and the outcome unknown came back as %v: the run would report the documents written", err)
		}
		if unknown.FirstOrdinal != 7 || unknown.LastOrdinal != 8 || unknown.Documents != 2 {
			t.Errorf("the unknown span is %d to %d of %d documents, want 7 to 8 of 2", unknown.FirstOrdinal, unknown.LastOrdinal, unknown.Documents)
		}
		if sender.stats.Applied != 0 || sender.stats.Deduped != 0 {
			t.Errorf("the run counted %d applied and %d deduped, want 0 and 0: an unknown outcome is neither", sender.stats.Applied, sender.stats.Deduped)
		}

		var outcome ringIngestOutcome
		(&ringIngestRun{}).stopOnSendError(context.Background(), &outcome, err)
		if outcome.stopExit != ExitUnavailable {
			t.Errorf("the run stops at exit %d, want %d: a script must not read it as a refusal of the input", outcome.stopExit, ExitUnavailable)
		}
		for _, want := range []string{"documents 7 to 8", "Run the same command again", "upsert"} {
			if !strings.Contains(outcome.stopped, want) {
				t.Errorf("the stop text does not say %q: %q", want, outcome.stopped)
			}
		}
	})

	t.Run("applied and deduped are counted as before", func(t *testing.T) {
		script := &answeredUpsertTransport{answers: []ringDocAnswer{
			{Outcome: "applied"}, {Outcome: "applied", Deduped: true},
		}}
		sender := &ringBatchSender{
			database: "app", bucket: "User", transport: script,
			pause:        func(context.Context, int) error { return nil },
			maxDocuments: ringMaxBatchDocuments, maxBytes: ringFrameByteBudget,
		}
		docs := []ringIngestDoc{{Ordinal: 1, ID: "one"}, {Ordinal: 2, ID: "two"}}

		failures, err := sender.sendFrame(context.Background(), docs)
		if err != nil {
			t.Fatalf("two applied documents failed the frame: %v", err)
		}
		if len(failures) != 0 {
			t.Errorf("two applied documents were recorded as %d refusals", len(failures))
		}
		if sender.stats.Applied != 1 || sender.stats.Deduped != 1 {
			t.Errorf("the run counted %d applied and %d deduped, want 1 and 1", sender.stats.Applied, sender.stats.Deduped)
		}
	})
}

// TestC3IngestTheOutcomeConversionCarriesTheOwnersWord is BUG-1041's transport half: the driver
// answers each document with the owner's own word for the write, and the conversion ingest uses
// must carry it into ringDocAnswer. It is the twin of
// TestRestoreAnswersOfTurnsAnUndecidedWriteIntoARefusalThatClearsByWaiting, driven by a real
// ring.BatchResult with no error and the outcome "unknown": a build whose conversion drops the
// outcome counts that document applied and exits 0, which is the bug. The second half sends the
// converted answers and pins that settle stops the run naming the span.
func TestC3IngestTheOutcomeConversionCarriesTheOwnersWord(t *testing.T) {
	result := ring.BatchResult{Outcome: "ok", Answers: []ring.BatchAnswer{
		{Write: ring.WriteResult{Outcome: "applied"}},
		{Write: ring.WriteResult{Outcome: ringDocOutcomeUnknown}},
		{Err: &ring.Error{Code: ringwire.CodeDocumentExists, Message: "there"}},
	}}
	answers := ringDocAnswersOf(result)
	if len(answers) != len(result.Answers) {
		t.Fatalf("the conversion returned %d answers for %d operations", len(answers), len(result.Answers))
	}
	if answers[0].Err != nil {
		t.Errorf("an applied answer became %v", answers[0].Err)
	}
	if answers[0].Outcome != "applied" {
		t.Errorf("the conversion returned %q for an applied write, want the owner's %q", answers[0].Outcome, "applied")
	}
	if answers[1].Err != nil {
		t.Errorf("an answer with no error came back as a refusal: %v", answers[1].Err)
	}
	if answers[1].Outcome != ringDocOutcomeUnknown {
		t.Errorf("the conversion dropped the owner's outcome (%q), so the transport reports a document the owner could not vouch for as applied (BUG-1041)", answers[1].Outcome)
	}
	if answers[2].Err == nil {
		t.Error("a refusal was lost in the conversion")
	}

	// The settle half, on the converted answers: an unknown outcome is exit 8 with the span,
	// and nothing is counted applied.
	unknown := ring.BatchResult{Answers: []ring.BatchAnswer{
		{Write: ring.WriteResult{Outcome: ringDocOutcomeUnknown}},
		{Write: ring.WriteResult{Outcome: ringDocOutcomeUnknown}},
	}}
	sender := &ringBatchSender{
		database: "app", bucket: "User", transport: &answeredUpsertTransport{answers: ringDocAnswersOf(unknown)},
		pause:        func(context.Context, int) error { return nil },
		maxDocuments: ringMaxBatchDocuments, maxBytes: ringFrameByteBudget,
	}
	docs := []ringIngestDoc{{Ordinal: 7, ID: "one"}, {Ordinal: 8, ID: "two"}}
	failures, err := sender.sendFrame(context.Background(), docs)
	if len(failures) != 0 {
		t.Errorf("the run recorded %d refused documents; a write the owner could not vouch for is not a refusal of the input", len(failures))
	}
	var unknownSpan *ringOutcomeUnknownError
	if !errors.As(err, &unknownSpan) {
		t.Fatalf("the answers the conversion produced came back as %v: the run would report the documents written (BUG-1041)", err)
	}
	if unknownSpan.FirstOrdinal != 7 || unknownSpan.LastOrdinal != 8 || unknownSpan.Documents != 2 {
		t.Errorf("the unknown span is %d to %d of %d documents, want 7 to 8 of 2", unknownSpan.FirstOrdinal, unknownSpan.LastOrdinal, unknownSpan.Documents)
	}
	if sender.stats.Applied != 0 || sender.stats.Deduped != 0 {
		t.Errorf("the run counted %d applied and %d deduped, want 0 and 0: an unknown outcome is neither", sender.stats.Applied, sender.stats.Deduped)
	}
}

// TestC3RestoreRetriesAWriteAStoppingNodeRefused: a node that drains before it stops answers STOPPING
// without writing anything, so the frame goes again whole under the same request id, to the node
// that serves the slot after the restart. [BREAK: drop CodeStopping from ringWriteTransient]
func TestC3RestoreRetriesAWriteAStoppingNodeRefused(t *testing.T) {
	stopping := &ring.Error{Code: ringwire.Code(cluster.CodeStopping), Message: "node n2 is stopping and orders no new writes"}
	if !ringWriteTransient(stopping) {
		t.Error("a write refused STOPPING was not read as transient, so a restore through a rolling restart stops at the first refusal")
	}
}
