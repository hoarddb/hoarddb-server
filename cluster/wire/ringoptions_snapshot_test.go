package wire

import (
	"encoding/binary"
	"errors"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-bson/x/bsonx/bsoncore"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// snapshotTestID is a session id as dump_open hands it out.
var snapshotTestID = [16]byte{0x3f, 0x2a, 0x91, 0xc0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12}

// snapshotTrailer is a read options trailer built by hand from BSON elements, so a test can send
// what EncodeRingReadOptions would never write.
func snapshotTrailer(elements ...[]byte) []byte {
	doc := bsoncore.BuildDocument(nil, elements...)
	return append(binary.BigEndian.AppendUint16(nil, uint16(len(doc))), doc...)
}

// wantInvalidNaming fails unless err is INVALID_ARGUMENT and its text holds every part.
func wantInvalidNaming(t *testing.T, what string, err error, parts ...string) {
	t.Helper()
	if err == nil {
		t.Fatalf("%s was accepted", what)
	}
	var coded *cluster.Error
	if !errors.As(err, &coded) || coded.Code != cluster.CodeInvalidArgument {
		t.Fatalf("%s: the refusal %v is not INVALID_ARGUMENT", what, err)
	}
	for _, part := range parts {
		if !strings.Contains(err.Error(), part) {
			t.Fatalf("%s: the refusal %q does not say %q", what, err, part)
		}
	}
}

// TestReadOptionsSnapshotMemberStrict: [GUARD the snapshot member of the read options is exactly
// 16 bytes of binary subtype 0, after local and expand, absent when zero].
func TestReadOptionsSnapshotMemberStrict(t *testing.T) {
	want := RingReadOptions{Snapshot: snapshotTestID}
	if want.Empty() {
		t.Fatal("options naming a snapshot report Empty")
	}
	trailer, err := EncodeRingReadOptions(want)
	if err != nil {
		t.Fatalf("encoding %+v: %v", want, err)
	}
	got, used, err := DecodeRingReadOptions(trailer)
	if err != nil || used != len(trailer) || got.Snapshot != want.Snapshot {
		t.Fatalf("round trip: got %+v, %d of %d bytes, %v", got, used, len(trailer), err)
	}
	same := snapshotTrailer(bsoncore.AppendBinaryElement(nil, "snapshot", 0, snapshotTestID[:]))
	if string(same) != string(trailer) {
		t.Fatalf("the trailer is %x, want the one-member document %x", trailer, same)
	}

	list := RingListRequest{Database: "app", Bucket: "User", Options: want}
	raw, err := EncodeRingList(list)
	if err != nil {
		t.Fatalf("encoding a list with a snapshot: %v", err)
	}
	back, err := DecodeRingList(raw)
	if err != nil || back.Options.Snapshot != snapshotTestID {
		t.Fatalf("the list round trip gave %+v, %v", back.Options, err)
	}

	refused := map[string][]byte{
		"15 bytes":         snapshotTrailer(bsoncore.AppendBinaryElement(nil, "snapshot", 0, snapshotTestID[:15])),
		"17 bytes":         snapshotTrailer(bsoncore.AppendBinaryElement(nil, "snapshot", 0, append(snapshotTestID[:], 0))),
		"subtype 4":        snapshotTrailer(bsoncore.AppendBinaryElement(nil, "snapshot", 4, snapshotTestID[:])),
		"a string":         snapshotTrailer(bsoncore.AppendStringElement(nil, "snapshot", "3f2a91c0")),
		"present and zero": snapshotTrailer(bsoncore.AppendBinaryElement(nil, "snapshot", 0, make([]byte, 16))),
		"duplicated": snapshotTrailer(bsoncore.AppendBinaryElement(nil, "snapshot", 0, snapshotTestID[:]),
			bsoncore.AppendBinaryElement(nil, "snapshot", 0, snapshotTestID[:])),
	}
	for name, bad := range refused {
		_, _, err := DecodeRingReadOptions(bad)
		wantInvalidNaming(t, "a trailer whose snapshot is "+name, err, "snapshot")
	}

	// Out of order on the list request: snapshot is its last member, never before limit.
	limit := int32(5)
	ordered, err := EncodeRingList(RingListRequest{Database: "app", Bucket: "User", Limit: &limit, Options: want})
	if err != nil {
		t.Fatalf("encoding a limited list: %v", err)
	}
	outOfOrder := bsoncore.BuildDocument(nil,
		bsoncore.AppendStringElement(nil, "database", "app"),
		bsoncore.AppendStringElement(nil, "bucket", "User"),
		bsoncore.AppendBinaryElement(nil, "snapshot", 0, snapshotTestID[:]),
		bsoncore.AppendInt32Element(nil, "limit", limit))
	if _, err := DecodeRingList(ordered); err != nil {
		t.Fatalf("the ordered list was refused: %v", err)
	}
	if _, err := DecodeRingList(outOfOrder); err == nil {
		t.Fatal("a list whose snapshot comes before limit was accepted")
	}
	zeroList := bsoncore.BuildDocument(nil,
		bsoncore.AppendStringElement(nil, "database", "app"),
		bsoncore.AppendStringElement(nil, "bucket", "User"),
		bsoncore.AppendBinaryElement(nil, "snapshot", 0, make([]byte, 16)))
	_, err = DecodeRingList(zeroList)
	wantInvalidNaming(t, "a list whose snapshot is all zeros", err, "snapshot")
}

// TestSnapshotWithLocalOrExpandRefused: [GUARD: a read through a snapshot cannot also ask for
// local or expand, on the trailer, a keyed get and a list, encoding and decoding].
func TestSnapshotWithLocalOrExpandRefused(t *testing.T) {
	f8 := "cannot also ask for local or expand"
	for name, options := range map[string]RingReadOptions{
		"local":  {Local: true, Snapshot: snapshotTestID},
		"expand": {Expand: []RingExpandSpec{{Field: "Author"}}, Snapshot: snapshotTestID},
	} {
		_, err := EncodeRingReadOptions(options)
		wantInvalidNaming(t, "a trailer with snapshot and "+name, err, f8, "Drop local and expand, or drop the snapshot")
		read := RingRead{Class: RingClassGet, BucketID: 41, DeclVersion: 7, SchemaVersionSeen: 7, EncID: u65EncID, Options: options}
		_, err = EncodeRingKeyed(RingKeyedRequest{Prologue: u65Prologue(), Read: &read})
		wantInvalidNaming(t, "a get with snapshot and "+name, err, f8)
		_, err = EncodeRingList(RingListRequest{Database: "app", Bucket: "User", Options: options})
		wantInvalidNaming(t, "a list with snapshot and "+name, err, f8)
	}
	withLocal := snapshotTrailer(bsoncore.AppendBooleanElement(nil, "local", true),
		bsoncore.AppendBinaryElement(nil, "snapshot", 0, snapshotTestID[:]))
	_, _, err := DecodeRingReadOptions(withLocal)
	wantInvalidNaming(t, "a decoded trailer with snapshot and local", err, f8)
}

// TestSnapshotOnAnUnservedVerbRefused: [GUARD: only list, get, get_fields, store list and store
// count read through a snapshot; every other verb is refused naming itself].
func TestSnapshotOnAnUnservedVerbRefused(t *testing.T) {
	pinned := RingReadOptions{Snapshot: snapshotTestID}
	served := []RingRead{
		{Class: RingClassGet, BucketID: 41, DeclVersion: 7, SchemaVersionSeen: 7, EncID: u65EncID, Options: pinned},
		{Class: RingClassGetFields, BucketID: 41, DeclVersion: 7, SchemaVersionSeen: 7, EncID: u65EncID, Fields: []string{"Name"}, Options: pinned},
		{Class: RingClassStoreList, BucketID: 41, DeclVersion: 7, SchemaVersionSeen: 7, EncID: u65EncID, FieldID: 3, Limit: 10, Options: pinned},
		{Class: RingClassStoreCount, BucketID: 41, DeclVersion: 7, SchemaVersionSeen: 7, EncID: u65EncID, FieldID: 3, Options: pinned},
	}
	for _, read := range served {
		raw, err := EncodeRingKeyed(RingKeyedRequest{Prologue: u65Prologue(), Read: &read})
		if err != nil {
			t.Fatalf("class 0x%02x with a snapshot was refused: %v", read.Class, err)
		}
		back, err := DecodeRingKeyed(raw)
		if err != nil || back.Read == nil || back.Read.Options.Snapshot != snapshotTestID {
			t.Fatalf("class 0x%02x with a snapshot decoded as %+v, %v", read.Class, back.Read, err)
		}
	}

	trailer, err := EncodeRingReadOptions(pinned)
	if err != nil {
		t.Fatalf("encoding the trailer: %v", err)
	}
	unserved := map[string]RingRead{
		"peek":      {Class: RingClassPeek, BucketID: 41, DeclVersion: 7, SchemaVersionSeen: 7, EncID: u65EncID, FieldID: 3, Limit: 1},
		"lease_get": {Class: RingClassLeaseGet, BucketID: 41, DeclVersion: 7, SchemaVersionSeen: 7, EncID: u65EncID, FieldID: 3, Lease: [16]byte{1}},
		"store_get": {Class: RingClassStoreGet, BucketID: 41, DeclVersion: 7, SchemaVersionSeen: 7, EncID: u65EncID, FieldID: 3, Key: "k"},
	}
	for verb, read := range unserved {
		f9 := verb + " cannot read through a dump snapshot"
		plain, err := EncodeRingKeyed(RingKeyedRequest{Prologue: u65Prologue(), Read: &read})
		if err != nil {
			t.Fatalf("encoding a plain %s: %v", verb, err)
		}
		_, err = DecodeRingKeyed(append(plain, trailer...))
		wantInvalidNaming(t, "a decoded "+verb+" with a snapshot", err, f9, "Send it without the snapshot")
		read.Options = pinned
		_, err = EncodeRingKeyed(RingKeyedRequest{Prologue: u65Prologue(), Read: &read})
		wantInvalidNaming(t, "an encoded "+verb+" with a snapshot", err, f9)
	}

	getMany := RingGetManyRequest{Prologue: u65Prologue(), Reads: []RingRead{served[0]}}
	_, err = EncodeRingGetMany(getMany)
	wantInvalidNaming(t, "an encoded get_many with a snapshot", err, "get_many cannot read through a dump snapshot")
	plainGet := served[0]
	plainGet.Options = RingReadOptions{}
	plainMany, err := EncodeRingGetMany(RingGetManyRequest{Prologue: u65Prologue(), Reads: []RingRead{plainGet}})
	if err != nil {
		t.Fatalf("encoding a plain get_many: %v", err)
	}
	pinnedBody, err := encodeRingRead(served[0])
	if err != nil {
		t.Fatalf("encoding a pinned get body: %v", err)
	}
	pinnedMany := append(append(plainMany[:RingPrologueLen+1:RingPrologueLen+1], byte(len(pinnedBody)>>8), byte(len(pinnedBody))), pinnedBody...)
	_, err = DecodeRingGetMany(pinnedMany)
	wantInvalidNaming(t, "a decoded get_many with a snapshot", err, "get_many cannot read through a dump snapshot")

	count := bsoncore.BuildDocument(nil,
		bsoncore.AppendStringElement(nil, "database", "app"),
		bsoncore.AppendStringElement(nil, "bucket", "User"),
		bsoncore.AppendBinaryElement(nil, "snapshot", 0, snapshotTestID[:]))
	_, err = DecodeRingCount(count)
	wantInvalidNaming(t, "a count with a snapshot", err, "count cannot read through a dump snapshot", "only list, get, get_fields, store list and store count can")
}
