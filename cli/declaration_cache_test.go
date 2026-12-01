package cli

import (
	"bytes"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/server"
	"github.com/hoarddb/hoarddb-server/transport"
)

// BUG-0520: the CLI asked BUCKET_STATS, which walks every store element, before
// every get. These tests count the frames a statement sends, because the
// answer is right either way: only the cost and the error texts are at stake.

// declaredBucket is what a stub server answers for one bucket's declaration.
type declaredBucket struct {
	bucketType server.BucketType
	stores     []server.StoreStats
}

// declarationScript answers the bucket's declaration the way the server does:
// BUCKET_INFO with the top-level stores only, BUCKET_STATS with all of them,
// plus one reply for each verb the tests send afterwards.
func declarationScript(bucket declaredBucket) map[transport.Opcode]interface{} {
	var topLevel []server.StoreFieldInfo
	for _, store := range bucket.stores {
		if store.Parent == "" {
			topLevel = append(topLevel, server.StoreFieldInfo{Name: store.Name, Engine: store.Engine})
		}
	}
	document, _ := bson.Marshal(bson.M{"_id_": "u1", "n": 1})
	return map[transport.Opcode]interface{}{
		transport.OpBucketInfo: server.BucketInfoResponse{Found: true, Database: "app",
			Bucket: server.BucketInfo{Name: "Users", Type: bucket.bucketType}, StoreFields: topLevel},
		transport.OpBucketStats: server.BucketStatsResponse{Found: true, Database: "app", Bucket: "Users",
			Type: bucket.bucketType, Stores: bucket.stores},
		transport.OpGet:       server.FindResponse{Found: true, Data: document},
		transport.OpFIFOPush:  server.PushResponse{Success: true, ID: "e1"},
		transport.OpFieldPut:  server.FieldResponse{Success: true},
		transport.OpFieldPush: server.FieldResponse{Success: true},
	}
}

// newDeclarationStub is a connected CLI on a stub that answers the script, with
// the connection's own start-up frames already forgotten.
func newDeclarationStub(t *testing.T, script map[transport.Opcode]interface{}) (*stubServer, *CLI, *bytes.Buffer) {
	t.Helper()
	var out bytes.Buffer
	stub, c := newStubServer(t, script, &out)
	c.currentDB = "app"
	stub.sequence()
	out.Reset()
	return stub, c, &out
}

// errorFrame is a scripted reply that is an ERROR frame.
func errorFrame(t *testing.T, code transport.ErrorCode, message string) stubRawReply {
	t.Helper()
	payload, err := bson.Marshal(server.ErrorResponse{Code: int(code), Message: message})
	if err != nil {
		t.Fatalf("marshalling the scripted error: %v", err)
	}
	return stubRawReply{Opcode: transport.OpError, Payload: payload}
}

// TestPushWithANumericPrioritySendsOneFreshBucketInfoEach: a bucket push whose
// document has a numeric priority asks the type, to know whether it is a heap.
func TestPushWithANumericPrioritySendsOneFreshBucketInfoEach(t *testing.T) {
	for _, bucketType := range []server.BucketType{server.BucketTypeHeap, server.BucketTypeFIFO} {
		t.Run(string(bucketType), func(t *testing.T) {
			stub, c, _ := newDeclarationStub(t, declarationScript(declaredBucket{bucketType: bucketType}))
			for range 20 {
				if err := c.handle(`db.Users.push({priority: 3, n: 1})`); err != nil {
					t.Fatalf("push: %v", err)
				}
			}
			if got := stub.sent(transport.OpBucketStats); got != 0 {
				t.Errorf("20 pushes with a priority sent %d BUCKET_STATS frames, want 0", got)
			}
			if got := stub.sent(transport.OpBucketInfo); got != 20 {
				t.Errorf("20 pushes with a priority sent %d BUCKET_INFO frames, want 20: one fresh answer per statement, never the cached type", got)
			}
		})
	}
}

// TestANestedFieldKeepsTheBucketStatsLookup: BUCKET_INFO names the top-level
// stores only, so a nested store field's engine cannot be read from it. That
// case alone still asks BUCKET_STATS, which carries the parent of each store.
func TestANestedFieldKeepsTheBucketStatsLookup(t *testing.T) {
	stub, c, out := newDeclarationStub(t, declarationScript(declaredBucket{
		bucketType: server.BucketTypeHash,
		stores: []server.StoreStats{
			{Name: "Comments", Engine: "fifo"},
			{Name: "Flags", Engine: "blob", Parent: "Comments"},
		},
	}))
	cmd, err := ParseCommand(`db.Users["u1"].Comments["c1"].Flags.put("k", {data: "x"})`)
	if err != nil || len(cmd.Path) == 0 {
		t.Fatalf("the fixture is not a nested address: %+v, %v", cmd, err)
	}
	if err := c.handle(`db.Users["u1"].Comments["c1"].Flags.put("k", {data: "x"})`); err != nil {
		t.Fatalf("nested put: %v\n%s", err, out)
	}
	if got := stub.sent(transport.OpBucketStats); got != 1 {
		t.Errorf("a nested field put sent %d BUCKET_STATS frames, want 1", got)
	}
}

// TestGetKeepsTheErrorsAUserSees pins what each failing get prints, captured
// from main before the change. Every row must read the same after it.
func TestGetKeepsTheErrorsAUserSees(t *testing.T) {
	notFoundMessage := `bucket "Ghost" not found in database "app". Run 'show buckets in app' to list what exists, or 'create bucket Ghost in app { type: hash }' to create it`
	rows := []struct {
		name      string
		statement string
		reply     interface{}
		wantError string
	}{
		{
			name:      "a missing bucket answered as an ERROR frame",
			statement: `db.Ghost.get("k")`,
			reply:     errorFrame(t, transport.ErrNotFound, "bucket not found: "+notFoundMessage),
			wantError: `inspecting bucket "Ghost": server error (1): bucket not found: ` + notFoundMessage,
		},
		{
			name:      "a bucket the user cannot read",
			statement: `db.Users.get("k")`,
			reply:     errorFrame(t, transport.ErrPermissionDenied, `permission denied: user "bob" has no read grant on app`),
			wantError: `inspecting bucket "Users": server error (3): permission denied: user "bob" has no read grant on app`,
		},
		{
			name:      "a reply that says found:false",
			statement: `db.Ghost.get("k")`,
			reply:     server.BucketStatsResponse{Found: false},
			wantError: `bucket "Ghost" not found in database "app" — run 'show buckets' to list what exists, or 'create bucket <name> in app {type: hash}' to create it`,
		},
		{
			name:      "a fifo bucket",
			statement: `db.Users.get("k")`,
			reply:     server.BucketStatsResponse{Found: true, Type: server.BucketTypeFIFO},
			wantError: "db.Users.get() is not defined for fifo buckets — they are read by position:\n       db.Users.peek()  shows the next entry without removing it\n       db.Users.pop()   removes and returns the next entry",
		},
		{
			name:      "a heap bucket",
			statement: `db.Users.get("k")`,
			reply:     server.BucketStatsResponse{Found: true, Type: server.BucketTypeHeap},
			wantError: "db.Users.get() is not defined for heap buckets — use db.Users.peek() for the highest-priority entry, or db.Users.pop() to remove it",
		},
	}
	// The same refusal is scripted on both declaration calls: before the change
	// the CLI asked BUCKET_STATS, after it asks BUCKET_INFO, and the user must
	// read the same line either way.
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			script := map[transport.Opcode]interface{}{
				transport.OpBucketStats: row.reply,
				transport.OpBucketInfo:  infoReplyLike(row.reply),
			}
			_, c, out := newDeclarationStub(t, script)
			err := c.handle(row.statement)
			if err == nil {
				t.Fatalf("%s succeeded and printed %q", row.statement, out)
			}
			if err.Error() != row.wantError {
				t.Errorf("%s returned\n%q\nwant\n%q", row.statement, err.Error(), row.wantError)
			}
			if out.Len() != 0 {
				t.Errorf("%s printed %q before failing; the error line is the whole output", row.statement, out)
			}
		})
	}
}

// infoReplyLike is the BUCKET_INFO reply that says what a BUCKET_STATS reply
// said, so one row can be run against either call.
func infoReplyLike(statsReply interface{}) interface{} {
	stats, isStats := statsReply.(server.BucketStatsResponse)
	if !isStats {
		return statsReply
	}
	return server.BucketInfoResponse{Found: stats.Found, Database: stats.Database,
		Bucket: server.BucketInfo{Name: stats.Bucket, Type: stats.Type}}
}

// TestARefusalAfterAFreshTypeIsNotRetried: the retry is for a stale type. A
// refusal that arrives after the type was just asked is the server's answer.
func TestARefusalAfterAFreshTypeIsNotRetried(t *testing.T) {
	stub, c, _ := newDeclarationStub(t, declarationScript(declaredBucket{bucketType: server.BucketTypeHash}))
	stub.answerWith(func(op transport.Opcode) (interface{}, bool) {
		if op == transport.OpGet {
			return server.FindResponse{Found: false, Message: "find not supported for bucket type hash"}, true
		}
		return nil, false
	})
	for range 2 {
		err := c.handle(`db.Users.get("u1")`)
		var refused *RefusedError
		if !errors.As(err, &refused) || refused.Message != "find not supported for bucket type hash" {
			t.Fatalf("get returned %v, want the server's refusal", err)
		}
		want := []transport.Opcode{transport.OpBucketInfo, transport.OpGet}
		if got := stub.sequence(); !slices.Equal(got, want) {
			t.Errorf("a refusal after a fresh declaration sent %v, want %v", got, want)
		}
	}
}

// TestAnOlderServerFallsBackToBucketStats: a server that does not know
// BUCKET_INFO answers "unsupported opcode"; the CLI asks the call it always
// asked, once per bucket, and the read works.
func TestAnOlderServerFallsBackToBucketStats(t *testing.T) {
	script := declarationScript(declaredBucket{bucketType: server.BucketTypeHash})
	script[transport.OpBucketInfo] = errorFrame(t, transport.ErrInternal,
		"unsupported opcode 0xD9 (request id 1): this server does not implement it")
	stub, c, out := newDeclarationStub(t, script)

	for round := range 3 {
		out.Reset()
		if err := c.handle(`db.Users.get("u1")`); err != nil {
			t.Fatalf("get %d on an older server: %v", round, err)
		}
		if got := strings.TrimSpace(out.String()); got != `{"_id_": "u1", "n": 1}` {
			t.Fatalf("get %d printed %q", round, got)
		}
	}
	if got := stub.sent(transport.OpBucketStats); got != 3 {
		t.Errorf("three gets on an older server sent %d BUCKET_STATS frames, want 3: asked every time, as before BUCKET_INFO", got)
	}
	if got := stub.sent(transport.OpBucketInfo); got != 1 {
		t.Errorf("three gets on an older server sent %d BUCKET_INFO frames, want 1: the refusal is remembered for the bucket", got)
	}
}

// TestAnOlderServerDecoratesNothing: the fallback gives the type and the
// engines; it must not turn the terminal display on where it was off.
func TestAnOlderServerDecoratesNothing(t *testing.T) {
	script := declarationScript(declaredBucket{bucketType: server.BucketTypeHash,
		stores: []server.StoreStats{{Name: "Photos", Engine: "lifo"}}})
	script[transport.OpBucketInfo] = errorFrame(t, transport.ErrInternal,
		"unsupported opcode 0xD9 (request id 1): this server does not implement it")
	_, c, out := newDeclarationStub(t, script)
	c.handler.SetDocumentDecoration(true)
	if err := c.handle(`db.Users.get("u1")`); err != nil {
		t.Fatalf("get: %v", err)
	}
	if strings.Contains(out.String(), "lifoStore") {
		t.Errorf("an older server's document was decorated: %q", out)
	}
}

// Owner decision 2026-10-12: the lookups that decide how a document or element
// is written (a push with a numeric priority, a field put with a data key, a
// field push with a fractional priority) never trust the session's cached
// declaration. A wrong cached answer there changes what is stored, with no
// refusal to notice, so each statement asks one fresh BUCKET_INFO.
