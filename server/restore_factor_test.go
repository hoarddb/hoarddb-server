package server

import (
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/transport"
)

// The factor's three fields on the restore wire are read and written here by
// their wire names, through bson.M, rather than through the Go structs: the
// names are what a dump file and a raw client carry, and a test that compiles
// only once the struct fields exist cannot be run against the code it fixes.

// wireInt reads a BSON number field of m as an int, zero when absent.
func wireInt(t *testing.T, m bson.M, name string) int {
	t.Helper()
	switch number := m[name].(type) {
	case nil:
		return 0
	case int32:
		return int(number)
	case int64:
		return int(number)
	default:
		t.Fatalf("field %q is a %T (%v), want a number", name, number, number)
		return 0
	}
}

// asWire re-encodes v as the document it travels as.
func asWire(t *testing.T, v any) bson.M {
	t.Helper()
	encoded, err := bson.Marshal(v)
	if err != nil {
		t.Fatalf("encoding %T: %v", v, err)
	}
	var doc bson.M
	if err := bson.Unmarshal(encoded, &doc); err != nil {
		t.Fatalf("decoding %T: %v", v, err)
	}
	return doc
}

// restoreStartFromManifest is the start request the CLI builds from a
// metadata file that records factor (0: the file has no field), aimed at
// target.
func restoreStartFromManifest(t *testing.T, manifest *DumpBucketManifest, target string, factor int, raw []byte, drop, dryRun bool) bson.M {
	t.Helper()
	start := asWire(t, RestoreStartRequest{
		Database: manifest.Database, Bucket: target, FormatVersion: manifest.FormatVersion, StoreType: manifest.StoreType,
		Indexes: manifest.Indexes, IndexSpecs: manifest.IndexSpecs, Stores: manifest.Stores, Bytes: int64(len(raw)), Drop: drop, DryRun: dryRun,
	})
	if factor != 0 {
		start["replication_factor"] = factor
	}
	return start
}

// asWireFrame decodes an answer's payload.
func asWireFrame(t *testing.T, frame *transport.Frame) bson.M {
	t.Helper()
	var doc bson.M
	if err := bson.Unmarshal(frame.Payload, &doc); err != nil {
		t.Fatalf("decoding the %s answer: %v", frame.Opcode, err)
	}
	return doc
}

// TestStandaloneDumpRestoreKeepsTheFactorItCanGrant: a standalone server grants
// a declared factor of one and no more. A bucket that declared one dumps with
// it and restores declaring it; a dump that records three restores inheriting,
// and the answer names the factor that was not restored rather than failing
// the restore (BUG-0497).
func TestStandaloneDumpRestoreKeepsTheFactorItCanGrant(t *testing.T) {
	s := newTestServer(t)
	ctx := rootContext()
	createTestBucket(t, s, "app", "plain", BucketTypeHash)
	if _, msg := dumpDispatch(t, s, ctx, transport.OpCreateBucket, CreateBucketRequest{Database: "app", Name: "one", Type: BucketTypeHash, ReplicationFactor: 1}); msg != "" {
		t.Fatalf("creating a bucket at replication_factor 1 on a standalone server: %s", msg)
	}
	for _, name := range []string{"plain", "one"} {
		if _, err := s.Insert(InsertRequest{Database: "app", Bucket: name, Key: "a", Data: map[string]interface{}{"tag": "v"}}); err != nil {
			t.Fatalf("insert into %s: %v", name, err)
		}
	}

	plainManifest, _ := dumpBucketRaw(t, s, ctx, "app", "plain", 1)
	if got := wireInt(t, asWire(t, plainManifest), "replication_factor"); got != 0 {
		t.Fatalf("the dump of a bucket that declared no factor records %d, want no field", got)
	}
	manifest, raw := dumpBucketRaw(t, s, ctx, "app", "one", 1)
	if got := wireInt(t, asWire(t, manifest), "replication_factor"); got != 1 {
		t.Errorf("the dump of a bucket created at replication_factor 1 records %d, want 1", got)
	}

	restore := func(target string, factor int) bson.M {
		t.Helper()
		frame, msg := dumpDispatch(t, s, ctx, transport.OpRestoreStart, restoreStartFromManifest(t, manifest, target, factor, raw, false, false))
		if msg != "" {
			t.Fatalf("restore of %s at factor %d refused: %s", target, factor, msg)
		}
		answer := asWireFrame(t, frame)
		session, _ := answer["session_id"].(string)
		if _, msg := dumpDispatch(t, s, ctx, transport.OpRestoreChunk, RestoreChunkRequest{Database: "app", Bucket: target, SessionID: session, Data: raw}); msg != "" {
			t.Fatalf("restore chunk of %s: %s", target, msg)
		}
		if _, msg := dumpDispatch(t, s, ctx, transport.OpRestoreDone, RestoreDoneRequest{Database: "app", Bucket: target, SessionID: session, Documents: 1}); msg != "" {
			t.Fatalf("restore done of %s: %s", target, msg)
		}
		return answer
	}

	restore("one_restored", 1)
	if entry, _, err := s.readCatalogEntry("app", "one_restored"); err != nil || entry.ReplicationFactor != 1 {
		t.Fatalf("the restored bucket declares %d (%v), want the dump's 1", entry.ReplicationFactor, err)
	}

	answer := restore("three_restored", 3)
	if got := wireInt(t, answer, "factor_not_restored"); got != 3 {
		t.Fatalf("a standalone restore of a dump at 3 answered factor_not_restored %d, want 3: %v", got, answer)
	}
	if entry, _, err := s.readCatalogEntry("app", "three_restored"); err != nil || entry.ReplicationFactor != 0 {
		t.Fatalf("an ungrantable factor was stored as %d (%v); it must restore inheriting", entry.ReplicationFactor, err)
	}
	if message, _ := answer["message"].(string); message != "" && !strings.Contains(message, "replication_factor") {
		t.Fatalf("the answer's message %q does not concern the factor", message)
	}
}
