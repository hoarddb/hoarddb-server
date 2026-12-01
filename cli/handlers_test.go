package cli

import (
	"bytes"
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/server"
	"github.com/hoarddb/hoarddb-server/transport"
)

// TestDescribeMissingBucketIsAnError is the Found:false path of `describe
// bucket`: the handler used to print the server's message and return nil, so a
// script exited 0 on a bucket that does not exist. It is a refused statement
// (a container the statement named is absent, spec 6.1 source 5). A real server
// never sends this reply for a missing bucket (it answers an OpError), so the
// reply is stubbed; the handler is what is under test.
func TestDescribeMissingBucketIsAnError(t *testing.T) {
	var out bytes.Buffer
	_, c := newStubServer(t, map[transport.Opcode]interface{}{
		transport.OpBucketStats: server.BucketStatsResponse{Found: false, Message: `bucket "Ghost" not found in database "app"`},
	}, &out)
	c.currentDB = "app"
	out.Reset()

	err := c.handle("describe bucket Ghost")
	var notFound *NotFoundError
	if !errors.As(err, &notFound) {
		t.Fatalf("describe bucket <missing> returned %v (%T), want a *NotFoundError", err, err)
	}
	if notFound.Kind != "bucket" || notFound.Message != `bucket "Ghost" not found in database "app"` {
		t.Errorf("NotFoundError = %+v, want Kind bucket and the server's message", notFound)
	}
	if info := classify(err); info.Code != "NOT_FOUND" || info.Exit != ExitRefused {
		t.Errorf("classify = %s exit %d, want NOT_FOUND exit %d", info.Code, info.Exit, ExitRefused)
	}
	if out.Len() != 0 {
		t.Errorf("describe bucket <missing> printed %q before failing; the error line is the whole output", out.String())
	}
}

// TestFindPopPeekSurfaceAServerMessage: The server answers a find,
// pop or peek that produced no document with Found:false and a message, and
// the message says whether the thing was absent or the call failed. The
// handlers printed NOT FOUND or "EMPTY  <message>" for all of it and returned
// nil, so a failing store read as a drained queue. A message that is not one
// of the server's absence literals is now an error and nothing is printed.
// The real server cannot be made to fail a read, so a stub answers.
func TestFindPopPeekSurfaceAServerMessage(t *testing.T) {
	var out bytes.Buffer
	_, c := newStubServer(t, map[transport.Opcode]interface{}{
		transport.OpGet:      server.FindResponse{Found: false, Message: "hash get failed: disk I/O error"},
		transport.OpFIFOPop:  server.PopResponse{Found: false, Message: "queue pop failed: disk I/O error"},
		transport.OpFIFOPeek: server.PeekResponse{Found: false, Message: "peek is not defined for hash buckets: a hash has no order to take from"},
		transport.OpBlobRead: server.BlobReadResponse{Found: false, Message: "blob read failed: disk I/O error"},
		// get asks for the bucket's type first to choose between a point read
		// and a blob read; BUCKET_INFO answers it without walking the stores.
		transport.OpBucketInfo: server.BucketInfoResponse{Found: true, Bucket: server.BucketInfo{Type: server.BucketTypeBlob}},
	}, &out)
	c.currentDB = "app"

	cases := []struct {
		statement string
		message   string
	}{
		{`db.Users.find("k")`, "hash get failed: disk I/O error"},
		{`db.Jobs.pop()`, "queue pop failed: disk I/O error"},
		{`db.Users.peek()`, "peek is not defined for hash buckets: a hash has no order to take from"},
		{`db.Files.get("k")`, "blob read failed: disk I/O error"},
		{`db.Files.info("k")`, "blob read failed: disk I/O error"},
	}
	for _, tc := range cases {
		out.Reset()
		requireRefused(t, c.handle(tc.statement), tc.message)
		if out.Len() != 0 {
			t.Errorf("%s printed %q before failing; the error line is the whole output", tc.statement, out.String())
		}
	}
}

// TestApplyUpdateOperatorsFillsPushAddToSetMulMinMaxRename: the
// help listed six update operators the parser refused. Each now fills the
// UpdateRequest field the server reads, with the value the user typed (an
// int32 stays an int32, the TF-1 number rule) and $mul's amount as a float64.
func TestApplyUpdateOperatorsFillsPushAddToSetMulMinMaxRename(t *testing.T) {
	ops, err := parseDocument(`{
		$push: {Tags: "y", "Lines[0].Opts": 3},
		$addToSet: {Tags: "z"},
		$mul: {Price: 2, Rate: 1.5, Big: 3000000000},
		$min: {Low: 4},
		$max: {High: 9.5},
		$rename: {old: "new"}
	}`)
	if err != nil {
		t.Fatalf("parseDocument: %v", err)
	}
	request := &server.UpdateRequest{}
	if err := applyUpdateOperators(request, ops); err != nil {
		t.Fatalf("applyUpdateOperators refused the six operators: %v", err)
	}
	if want := (map[string]interface{}{"Tags": "y", "Lines[0].Opts": int32(3)}); !reflect.DeepEqual(request.Push, want) {
		t.Errorf("Push = %#v, want %#v", request.Push, want)
	}
	if want := (map[string]interface{}{"Tags": "z"}); !reflect.DeepEqual(request.AddToSet, want) {
		t.Errorf("AddToSet = %#v, want %#v", request.AddToSet, want)
	}
	if want := (map[string]float64{"Price": 2, "Rate": 1.5, "Big": 3000000000}); !reflect.DeepEqual(request.Mul, want) {
		t.Errorf("Mul = %#v, want %#v", request.Mul, want)
	}
	if want := (map[string]interface{}{"Low": int32(4)}); !reflect.DeepEqual(request.Min, want) {
		t.Errorf("Min = %#v, want %#v", request.Min, want)
	}
	if want := (map[string]interface{}{"High": 9.5}); !reflect.DeepEqual(request.Max, want) {
		t.Errorf("Max = %#v, want %#v", request.Max, want)
	}
	if want := (map[string]string{"old": "new"}); !reflect.DeepEqual(request.Rename, want) {
		t.Errorf("Rename = %#v, want %#v", request.Rename, want)
	}
}

// TestApplyUpdateOperatorsExplainsABadOperand: each new arm names the operator
// and shows the form that works, as the $set and $inc arms do (rule 3).
func TestApplyUpdateOperatorsExplainsABadOperand(t *testing.T) {
	tests := []struct {
		statement string
		wantInErr []string
	}{
		{`{$push: ["a"]}`, []string{"$push needs a document", "{$push: {field: value}}"}},
		{`{$addToSet: 3}`, []string{"$addToSet needs a document"}},
		{`{$mul: {Price: "two"}}`, []string{`$mul on "Price"`, "number", "$set"}},
		{`{$mul: 2}`, []string{"$mul needs a document"}},
		{`{$min: "x"}`, []string{"$min needs a document"}},
		{`{$max: "x"}`, []string{"$max needs a document"}},
		{`{$rename: {old: 5}}`, []string{"$rename", `"old"`, "string", `{$rename: {oldName: "newName"}}`}},
		{`{$rename: ["a"]}`, []string{"$rename needs a document"}},
	}
	for _, test := range tests {
		t.Run(test.statement, func(t *testing.T) {
			ops, err := parseDocument(test.statement)
			if err != nil {
				t.Fatalf("parseDocument: %v", err)
			}
			err = applyUpdateOperators(&server.UpdateRequest{}, ops)
			if err == nil {
				t.Fatalf("%s was accepted", test.statement)
			}
			if strings.Contains(err.Error(), "is not supported") {
				t.Fatalf("%s was refused as an unsupported operator: %v", test.statement, err)
			}
			for _, want := range test.wantInErr {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("error %q does not contain %q", err, want)
				}
			}
		})
	}
}

// TestGetSendsNoBucketStatsFrames: BUG-0520. get asked the server for the
// bucket's type with BUCKET_STATS, which walks every element of every store
// field the bucket declares, once per statement. A hundred reads of one bucket
// must send none, and ask the declaration (which walks nothing) once.
func TestGetSendsNoBucketStatsFrames(t *testing.T) {
	stub, c, _ := newDeclarationStub(t, declarationScript(declaredBucket{
		bucketType: server.BucketTypeHash,
		stores:     []server.StoreStats{{Name: "Purchases", Engine: "fifo", Elements: 60000}},
	}))
	for range 100 {
		if err := c.handle(`db.Users.get("u1")`); err != nil {
			t.Fatalf("get: %v", err)
		}
	}
	if got := stub.sent(transport.OpGet); got != 100 {
		t.Fatalf("100 gets sent %d GET frames: the fixture is not reading", got)
	}
	if got := stub.sent(transport.OpBucketStats); got != 0 {
		t.Errorf("100 gets sent %d BUCKET_STATS frames, want 0", got)
	}
	// Owner decision 2026-10-12 (option Z): every lookup that routes a statement
	// is one fresh BUCKET_INFO, never a cached type.
	if got := stub.sent(transport.OpBucketInfo); got != 100 {
		t.Errorf("100 gets sent %d BUCKET_INFO frames, want 100: one fresh answer per statement", got)
	}
}

// TestNoteFewerCopiesPointsToStatus is BUG-0601. A write confirmed by fewer
// copies than the bucket's factor made the CLI say only "stored on 1 of 3
// copies", which names no cause and no next step: a developer at 3am could not
// tell a replica still connecting just after 'create bucket' from a node that
// refused the bucket, and had nowhere to look. The note now names the two
// places the cause is - 'status' and the node logs - and names the common
// causes briefly. A write on every copy still says nothing.
func TestNoteFewerCopiesPointsToStatus(t *testing.T) {
	cases := []struct {
		name     string
		answer   server.InsertResponse
		wantNote bool
	}{
		{"a copy is missing", server.InsertResponse{ID: "k1", Success: true, CopiesConfirmed: 1, ReplicationFactor: 3}, true},
		{"every copy holds it", server.InsertResponse{ID: "k1", Success: true, CopiesConfirmed: 3, ReplicationFactor: 3}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var results, chatter bytes.Buffer
			_, c := newStubServer(t, map[transport.Opcode]interface{}{transport.OpPut: tc.answer}, &results)
			c.handler.SetChatter(&chatter)
			c.currentDB = "app"
			results.Reset()
			if err := c.handle(`db.Users.insert({"_id_": "k1"})`); err != nil {
				t.Fatalf("insert: %v", err)
			}
			note := chatter.String()
			if !tc.wantNote {
				if note != "" {
					t.Errorf("a write on every copy printed %q, want silence", note)
				}
				return
			}
			for _, want := range []string{"stored on 1 of 3 copies", "status", "node logs", "create bucket"} {
				if !strings.Contains(note, want) {
					t.Errorf("the fewer-copies note is %q, and does not name %q", note, want)
				}
			}
			if lines := strings.Count(strings.TrimRight(note, "\n"), "\n") + 1; lines > 2 {
				t.Errorf("the fewer-copies note is %d lines, want at most two: %q", lines, note)
			}
		})
	}
}
