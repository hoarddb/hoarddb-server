package wire

import (
	"bytes"
	"context"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"
	"github.com/hoarddb/hoarddb-bson/bson/primitive"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/transport"
)

// readCacheGoldenDir holds the reply of every request of readCacheGoldenSequence, recorded from
// the read path before the document cache split Reader.load (read-cache build doc, S3). The
// files are rewritten only under -update (the package's golden flag, ondisk_level_test.go).
const readCacheGoldenDir = "testdata/readcache-golden"

// readCacheGoldenBucket is the bucket the sequence reads: scalars of three kinds, the datetime
// the bucket expires at, and three store fields so a body can show a store with elements, one
// popped to empty and one never written.
const readCacheGoldenBucket = "Golden"

// readCacheGoldenWorld is a single node serving the ring handler in process, with the golden
// bucket's documents written.
type readCacheGoldenWorld struct {
	env     *u66Env
	handler transport.RequestHandler
	// lease is the lease of the last claim a test made through the world.
	lease [16]byte
}

// newReadCacheGoldenWorld is the golden world with a document cache of cacheMB megabytes
// (0 builds none), its documents written.
func newReadCacheGoldenWorld(t *testing.T, cacheMB int) *readCacheGoldenWorld {
	t.Helper()
	world := newReadCacheWorld(t, cacheMB, readCacheGoldenBucket, ExpireSpec{BucketField: "ExpiresAt"},
		Field{Name: "Name", Type: "string"}, Field{Name: "Age", Type: "int"}, Field{Name: "ExpiresAt", Type: "datetime"},
		Field{Name: "Queue", Type: "fifoStore"}, Field{Name: "Stack", Type: "lifoStore"}, Field{Name: "Table", Type: "hashStore"})
	world.writeDocuments(t)
	return world
}

// newReadCacheWorld is a single node with a document cache of cacheMB megabytes (0 builds
// none), serving the ring handler in process, with one bucket and no documents.
func newReadCacheWorld(t *testing.T, cacheMB int, bucket string, expire ExpireSpec, fields ...Field) *readCacheGoldenWorld {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	node, err := OpenNode(ctx, vouchedTestConfig(t, NodeConfig{Dir: t.TempDir(), DocumentCacheMB: cacheMB}))
	if err != nil {
		t.Fatalf("opening the node: %v", err)
	}
	t.Cleanup(func() {
		if err := node.Close(); err != nil {
			t.Errorf("closing the node: %v", err)
		}
	})
	if _, err := node.CreateDatabase(ctx, u30iDB); err != nil {
		t.Fatal(err)
	}
	if _, err := node.CreateBucketExpiring(ctx, u30iDB, bucket, expire, fields...); err != nil {
		t.Fatal(err)
	}
	ref, err := node.bucket(ctx, u30iDB, bucket)
	if err != nil {
		t.Fatal(err)
	}
	handler, err := NewRingHandler(node, u66Next, u70AllowAll{})
	if err != nil {
		t.Fatal(err)
	}
	return &readCacheGoldenWorld{env: &u66Env{node: node, ref: ref}, handler: handler}
}

// later is an expiry far in the future; earlier one long past.
var (
	readCacheGoldenLater   = primitive.NewDateTimeFromTime(time.Date(2100, 1, 2, 3, 4, 5, 0, time.UTC))
	readCacheGoldenEarlier = primitive.NewDateTimeFromTime(time.Date(2001, 1, 2, 3, 4, 5, 0, time.UTC))
)

// writeDocuments writes the sequence's documents:
//
//	full     every scalar, two elements in Queue, one in Stack, Table never written
//	emptied  Name only, Queue pushed once and popped to empty
//	expired  expires in 2001
//	deleted  inserted, then deleted
func (w *readCacheGoldenWorld) writeDocuments(t *testing.T) {
	t.Helper()
	ctx := context.Background()
	node := w.env.node
	for _, doc := range []bson.D{
		{{Key: "_id_", Value: "full"}, {Key: "Name", Value: "Ada"}, {Key: "Age", Value: int32(36)}, {Key: "ExpiresAt", Value: readCacheGoldenLater}},
		{{Key: "_id_", Value: "emptied"}, {Key: "Name", Value: "Bo"}},
		{{Key: "_id_", Value: "expired"}, {Key: "Name", Value: "Cy"}, {Key: "Age", Value: int32(7)}, {Key: "ExpiresAt", Value: readCacheGoldenEarlier}},
		{{Key: "_id_", Value: "deleted"}, {Key: "Name", Value: "Di"}},
	} {
		if _, err := node.Insert(ctx, u30iDB, readCacheGoldenBucket, doc); err != nil {
			t.Fatalf("inserting %v: %v", doc, err)
		}
	}
	push := func(id, field, label string) {
		arg := u66Arg(t, func() ([]byte, error) { return encodeElementArg(u66Item(t, label)) })
		w.write(t, w.env.verb(t, id, field, cluster.VerbPush, arg))
	}
	push("full", "Queue", "one")
	push("full", "Queue", "two")
	push("full", "Stack", "only")
	push("emptied", "Queue", "gone")
	w.write(t, w.env.verb(t, "emptied", "Queue", cluster.VerbPop, nil))
	if err := node.Delete(ctx, u30iDB, readCacheGoldenBucket, "deleted"); err != nil {
		t.Fatalf("deleting: %v", err)
	}
}

// write sends one keyed write and fails unless it applied.
func (w *readCacheGoldenWorld) write(t *testing.T, req RingKeyedRequest) {
	t.Helper()
	payload, err := EncodeRingKeyed(req)
	if err != nil {
		t.Fatal(err)
	}
	frame, err := w.handler(context.Background(), transport.NewFrameWithID(transport.OpRingKeyed, u66ID(), payload))
	if err != nil {
		t.Fatal(err)
	}
	if reply := u66Reply(t, frame); reply.WriteOutcome != "applied" {
		t.Fatalf("the write answered %+v", reply)
	}
}

// goldenRead is a get of id, a get_fields when fields are named.
func (w *readCacheGoldenWorld) goldenRead(t *testing.T, id string, fields ...string) RingRead {
	t.Helper()
	read := *w.env.read(t, RingClassGet, id, "", 0).Read
	if len(fields) > 0 {
		read.Class, read.Fields = RingClassGetFields, fields
	}
	return read
}

// readCacheGoldenRequest is one request of the sequence: a keyed read or a get-many.
type readCacheGoldenRequest struct {
	name string
	op   transport.Opcode
	body func(t *testing.T, w *readCacheGoldenWorld) []byte
}

func keyedGolden(name, id string, fields ...string) readCacheGoldenRequest {
	return readCacheGoldenRequest{name: name, op: transport.OpRingKeyed, body: func(t *testing.T, w *readCacheGoldenWorld) []byte {
		read := w.goldenRead(t, id, fields...)
		payload, err := EncodeRingKeyed(RingKeyedRequest{Read: &read})
		if err != nil {
			t.Fatal(err)
		}
		return payload
	}}
}

func getManyGolden(name string, fields []string, ids ...string) readCacheGoldenRequest {
	return readCacheGoldenRequest{name: name, op: transport.OpRingGetMany, body: func(t *testing.T, w *readCacheGoldenWorld) []byte {
		reads := make([]RingRead, 0, len(ids))
		for _, id := range ids {
			reads = append(reads, w.goldenRead(t, id, fields...))
		}
		payload, err := EncodeRingGetMany(RingGetManyRequest{Reads: reads})
		if err != nil {
			t.Fatal(err)
		}
		return payload
	}}
}

// readCacheGoldenSequence is the fixed request sequence. Each read runs twice in a row in the
// test, so a later cached run compares a cold read and a warm one against the same file.
var readCacheGoldenSequence = []readCacheGoldenRequest{
	keyedGolden("get-full", "full"),
	keyedGolden("get-fields-full-name", "full", "Name"),
	keyedGolden("get-fields-full-age-name", "full", "Age", "Name"),
	keyedGolden("get-fields-full-expires", "full", "ExpiresAt"),
	keyedGolden("get-emptied", "emptied"),
	keyedGolden("get-fields-emptied-name", "emptied", "Name"),
	keyedGolden("get-expired", "expired"),
	keyedGolden("get-fields-expired-name", "expired", "Name"),
	keyedGolden("get-deleted", "deleted"),
	keyedGolden("get-absent", "absent"),
	getManyGolden("get-many-three", nil, "full", "emptied", "deleted"),
	getManyGolden("get-many-three-fields", []string{"Name", "Age"}, "full", "emptied", "expired"),
}

// goldenText is a reply frame as the golden file holds it: the opcode, then the payload in hex.
func goldenText(frame *transport.Frame) string {
	var text strings.Builder
	fmt.Fprintf(&text, "opcode %s\n", frame.Opcode)
	encoded := hex.EncodeToString(frame.Payload)
	for len(encoded) > 64 {
		text.WriteString(encoded[:64] + "\n")
		encoded = encoded[64:]
	}
	text.WriteString(encoded + "\n")
	return text.String()
}

// TestCacheOffRepliesAreByteIdentical: the reply of every read of the fixed sequence is the
// reply the read path gave before the document cache existed, byte for byte, read twice, with
// the cache off and with it on (the second pass of a cached run is all hits).
// The golden files were recorded from the unmodified read path (S3's first commit); they are
// never regenerated to make a later change pass.
func TestCacheOffRepliesAreByteIdentical(t *testing.T) {
	for _, run := range []struct {
		name    string
		cacheMB int
	}{{"cache off", 0}, {"cache on, warm", 8}} {
		t.Run(run.name, func(t *testing.T) {
			checkReadCacheGolden(t, newReadCacheGoldenWorld(t, run.cacheMB), run.cacheMB == 0)
		})
	}
}

// checkReadCacheGolden sends the sequence twice and compares every reply with its file, or
// rewrites the files under -update, from the cache-off run only: a file recorded from a
// cached reply would prove nothing.
func checkReadCacheGolden(t *testing.T, world *readCacheGoldenWorld, mayRecord bool) {
	t.Helper()
	for pass := range 2 {
		for _, req := range readCacheGoldenSequence {
			frame, err := world.handler(context.Background(), transport.NewFrameWithID(req.op, [16]byte{0x60, byte(pass)}, req.body(t, world)))
			if err != nil {
				t.Fatalf("%s: %v", req.name, err)
			}
			got := goldenText(frame)
			path := filepath.Join(readCacheGoldenDir, req.name+".golden")
			if *updateOnDiskGolden && mayRecord && pass == 0 {
				if err := os.MkdirAll(readCacheGoldenDir, 0o755); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(path, []byte(got), 0o644); err != nil {
					t.Fatal(err)
				}
				continue
			}
			want, err := os.ReadFile(path)
			if err != nil {
				t.Fatalf("%s: reading the golden reply: %v (record it with -update only from the read path before the cache)", req.name, err)
			}
			if !bytes.Equal([]byte(got), want) {
				t.Errorf("%s (pass %d): the reply differs from the one recorded before the cache:\ngot\n%s\nwant\n%s", req.name, pass+1, got, want)
			}
		}
	}
}
