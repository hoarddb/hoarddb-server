package server

import (
	"errors"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"
	"github.com/hoarddb/hoarddb-bson/bson/bsontype"
	"github.com/hoarddb/hoarddb-bson/x/bsonx/bsoncore"

	"github.com/hoarddb/hoarddb-server/transport"
)

// Build step 7b: every boundary where bytes from outside this node's own
// store enter makes them a bson.Document through Validate, at that site's own
// depth limit. One test per boundary holds each (site, limit) row: the limit
// is written out here as a number, so a row whose number changes in the
// server turns its test red, in either direction. Each test also sends bytes
// the depth scan accepts and Validate refuses (a boolean byte that is neither
// 0 nor 1), which only a boundary that validates refuses before anything
// decodes them.

// badBooleanDocument is {flag: <boolean byte 2>}: framed correctly at every
// level, so the depth scan, which skips a boolean by its size, accepts it,
// and Validate refuses it for its value.
func badBooleanDocument() []byte {
	return bsoncore.BuildDocument(nil, append([]byte{byte(bsontype.Boolean)}, "flag\x00\x02"...))
}

// malformedWording is the part of the refusal of bytes that are not BSON.
const malformedWording = "is not well-formed BSON"

// frameRow is one opcode of the frame boundary and the depth its payload may
// reach.
type frameRow struct {
	op    transport.Opcode
	limit int
}

// TestFrameBoundaryLimits drives NewHandler with payloads nested exactly to
// each opcode's limit, which the boundary must pass, and one level past it,
// which it must refuse with the depth bound's refusal. The limit is the
// request's: 101 (a document's 100 levels inside the request envelope), and
// 102 for the two opcodes that carry their documents in a list.
func TestFrameBoundaryLimits(t *testing.T) {
	s := newTestServer(t)
	handler := NewHandler(s)
	handlerSend(t, handler, transport.OpCreateDB, CreateDatabaseRequest{Name: "app"})
	handlerSend(t, handler, transport.OpCreateBucket, CreateBucketRequest{Database: "app", Name: "docs", Type: BucketTypeHash})
	for _, row := range []frameRow{
		{transport.OpPut, 101},
		{transport.OpUpdate, 101},
		{transport.OpScan, 101},
		{transport.OpCreateBucket, 101},
		{transport.OpGossip, 101},
		{transport.OpBatchPut, 102},
		{transport.OpDeclareStoreFields, 102},
	} {
		t.Run(row.op.String(), func(t *testing.T) {
			for _, arrays := range []bool{false, true} {
				atLimit := readScanAnswer(t, sendOrderFrame(t, rootSession(), handler, row.op, nestedDocumentBytes(row.limit, arrays)))
				if atLimit.isScanRefusal() {
					t.Errorf("arrays=%t: a payload %d levels deep was refused for its depth: %s", arrays, row.limit, atLimit.message)
				}
				pastLimit := readScanAnswer(t, sendOrderFrame(t, rootSession(), handler, row.op, nestedDocumentBytes(row.limit+1, arrays)))
				if !pastLimit.isScanRefusal() {
					t.Errorf("arrays=%t: a payload %d levels deep was answered %s %q, want the depth bound's refusal",
						arrays, row.limit+1, pastLimit.opcode, pastLimit.message)
				}
			}
		})
	}

	t.Run("a value only Validate refuses", func(t *testing.T) {
		var answer scanAnswer
		reads := readsDuring(t, func() []byte {
			payload := wireRequest(wireString("database", "app"), wireString("bucket", "docs"), wireString("key", "k"),
				wireDocument("data", badBooleanDocument()))
			answer = readScanAnswer(t, sendOrderFrame(t, rootSession(), handler, transport.OpPut, payload))
			return payload
		})
		if !answer.refused || answer.code != int(transport.ErrInvalidArgument) || !strings.Contains(answer.message, malformedWording) {
			t.Errorf("a PUT holding a boolean byte of 2 was answered code %d %q, want INVALID_ARGUMENT %q",
				answer.code, answer.message, malformedWording)
		}
		if len(reads) > 0 {
			t.Errorf("bytes the boundary refuses were read by %v", reads)
		}
	})
}

// TestGetFastStaysExempt: GET_FAST's payload is a compact layout of its own,
// not BSON (server/authz.go:hasWireLayoutPayload), so the frame boundary does
// not validate it; read as BSON it would be refused as malformed.
func TestGetFastStaysExempt(t *testing.T) {
	s := newTestServer(t)
	handler := NewHandler(s)
	handlerSend(t, handler, transport.OpCreateDB, CreateDatabaseRequest{Name: "app"})
	handlerSend(t, handler, transport.OpCreateBucket, CreateBucketRequest{Database: "app", Name: "docs", Type: BucketTypeHash})
	answer := readScanAnswer(t, sendOrderFrame(t, rootSession(), handler, transport.OpGetFast, mustGetFastPayload(t, "app", "docs", "k")))
	if answer.refused && strings.Contains(answer.message, malformedWording) {
		t.Errorf("GET_FAST was refused as BSON: code %d %q", answer.code, answer.message)
	}
	if _, err := validateRequest(transport.OpGetFast, mustGetFastPayload(t, "app", "docs", "k")); err != nil {
		t.Errorf("validateRequest(GET_FAST) = %v, want the exemption", err)
	}
}

// restoreChunkAnswer starts a restore of bucket b of bucketType with stores
// declared and sends record as one chunk of section, returning the chunk's
// error.
func restoreChunkAnswer(t *testing.T, bucketType BucketType, stores []DumpStore, section string, record []byte) error {
	t.Helper()
	dest := newTestServer(t)
	started, err := dest.startRestore(rootContext(), RestoreStartRequest{
		Database: "app", Bucket: "b", FormatVersion: 3, StoreType: bucketType, Stores: stores, Bytes: 1,
	})
	if err != nil {
		t.Fatalf("starting the restore: %v", err)
	}
	_, err = dest.restoreChunk(rootContext(), RestoreChunkRequest{
		Database: "app", Bucket: "b", SessionID: started.SessionID, Data: record, Section: section,
	})
	return err
}

// TestRestoreBoundaryLimits holds the restore rows: a chunk's records at the
// limit of their kind (recordDepthLimit's recordDumped and recordDead rows,
// storeElementRecordDepthLimit's wider blob row for the stores section), an
// element record at its own engine's limit once the engine is known (101 for
// hash, 102 for blob), and a dumped document's own 100. A record is nested
// from bytes, so at the limit it may still be refused for its shape, but
// never for its depth.
func TestRestoreBoundaryLimits(t *testing.T) {
	elementFields := func(field string) [][]byte {
		return [][]byte{wireString("field", field), wireString("owner", "p1"), wireString("key", "e"),
			wireDocument("value", wireRequest())}
	}
	for _, row := range []struct {
		name       string
		bucketType BucketType
		section    string
		stores     []DumpStore
		limit      int
		// rootElements go into the record's root ahead of the nesting.
		rootElements [][]byte
	}{
		{name: "hash document", bucketType: BucketTypeHash, limit: 100},
		{name: "fifo document", bucketType: BucketTypeFIFO, limit: 100},
		{name: "heap document", bucketType: BucketTypeHeap, limit: 101},
		{name: "blob document", bucketType: BucketTypeBlob, limit: 101},
		{name: "fifo dead entry", bucketType: BucketTypeFIFO, section: dumpSectionDead, limit: 101},
		{name: "heap dead entry", bucketType: BucketTypeHeap, section: dumpSectionDead, limit: 102},
		{name: "undeclared store element", bucketType: BucketTypeHash, section: dumpSectionStores, limit: 102},
		{name: "hash store element", bucketType: BucketTypeHash, section: dumpSectionStores,
			stores: []DumpStore{{Name: "F", Engine: "hash"}}, limit: 101, rootElements: elementFields("F")},
		{name: "blob store element", bucketType: BucketTypeHash, section: dumpSectionStores,
			stores: []DumpStore{{Name: "F", Engine: "blob"}}, limit: 102, rootElements: elementFields("F")},
	} {
		t.Run(row.name, func(t *testing.T) {
			for _, arrays := range []bool{false, true} {
				if err := restoreChunkAnswer(t, row.bucketType, row.stores, row.section,
					nestedDocumentBytes(row.limit, arrays, row.rootElements...)); errors.Is(err, ErrDocumentTooDeep) {
					t.Errorf("arrays=%t: a record %d levels deep was refused for its depth: %v", arrays, row.limit, err)
				}
				if err := restoreChunkAnswer(t, row.bucketType, row.stores, row.section,
					nestedDocumentBytes(row.limit+1, arrays, row.rootElements...)); !errors.Is(err, ErrDocumentTooDeep) {
					t.Errorf("arrays=%t: a record %d levels deep = %v, want ErrDocumentTooDeep", arrays, row.limit+1, err)
				}
			}
		})
	}

	t.Run("dumped document", func(t *testing.T) {
		for _, arrays := range []bool{false, true} {
			if _, err := decodeRestoreDocument(nestedDocumentBytes(100, arrays)); err != nil {
				t.Errorf("arrays=%t: a dumped document 100 levels deep was refused: %v", arrays, err)
			}
			if _, err := decodeRestoreDocument(nestedDocumentBytes(101, arrays)); !errors.Is(err, ErrDocumentTooDeep) {
				t.Errorf("arrays=%t: a dumped document 101 levels deep = %v, want ErrDocumentTooDeep", arrays, err)
			}
		}
	})

	t.Run("a value only Validate refuses", func(t *testing.T) {
		record := wireRequest(wireString("_id_", "k"), wireDocument("data", badBooleanDocument()))
		if err := restoreChunkAnswer(t, BucketTypeHash, nil, "", record); !errors.Is(err, ErrMalformedPayload) {
			t.Errorf("a dumped record holding a boolean byte of 2 = %v, want ErrMalformedPayload", err)
		}
		if _, err := decodeRestoreDocument(badBooleanDocument()); !errors.Is(err, ErrMalformedPayload) {
			t.Errorf("a dumped document holding a boolean byte of 2 = %v, want ErrMalformedPayload", err)
		}
	})
}

// TestUpdateResultBoundaryLimit: the result of an update that can deepen a
// document (updateMayDeepen) is measured over its encoding at the stored
// document's own bound, 100, by updateGuard.check. A result past the
// library's encoding ceiling, which a rename into a long path can build, is
// still the depth bound's refusal and not a fault of the server.
func TestUpdateResultBoundaryLimit(t *testing.T) {
	guard := newUpdateGuard(UpdateRequest{Key: "k", Rename: map[string]string{"a": "b"}})
	if !guard.deepens {
		t.Fatal("a rename does not mark the update as one that can deepen its document")
	}
	stored := mustMarshalBSON(t, map[string]interface{}{"n": int32(1)})
	if err := guard.check("k", stored, deepClientDocument(100)); err != nil {
		t.Errorf("a result 100 levels deep was refused: %v", err)
	}
	for _, levels := range []int{101, bson.MaxNestingCeiling + 50} {
		err := guard.check("k", stored, deepClientDocument(levels))
		if !errors.Is(err, ErrDocumentTooDeep) || codeFor(err) != transport.ErrInvalidArgument {
			t.Errorf("a result %d levels deep = %v (code %d), want ErrDocumentTooDeep as INVALID_ARGUMENT", levels, err, codeFor(err))
		}
	}
}
