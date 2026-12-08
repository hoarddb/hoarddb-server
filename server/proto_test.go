package server

import (
	"slices"
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"
)

// TestCreateBucketRequestWireNameIsReplicationFactor pins the BSON key a
// per-bucket replication factor travels under.
//
// The BSON codec lowercases a Go field name when the struct carries no bson
// tag, so an untagged ReplicationFactor ships as "replicationfactor" — and a
// wire name, once a driver has seen it, is permanent. This tree already carries
// that scar: server/write_path.go:frameMeta accepts both "writeconcern" and
// "write_concern" because the tag was left off the first time.
//
// Ported from a4d11c5 as is.
func TestCreateBucketRequestWireNameIsReplicationFactor(t *testing.T) {
	encoded, err := bson.Marshal(CreateBucketRequest{
		Database:          "app",
		Name:              "events",
		Type:              BucketTypeHash,
		ReplicationFactor: 3,
	})
	if err != nil {
		t.Fatalf("marshalling CreateBucketRequest: %v", err)
	}

	var decoded bson.M
	if err := bson.Unmarshal(encoded, &decoded); err != nil {
		t.Fatalf("unmarshalling the encoded request: %v", err)
	}

	factor, present := decoded["replication_factor"]
	if !present {
		keys := make([]string, 0, len(decoded))
		for key := range decoded {
			keys = append(keys, key)
		}
		t.Fatalf("no %q key on the wire; the document carries %v", "replication_factor", keys)
	}
	if asInt, ok := factor.(int32); !ok || asInt != 3 {
		t.Fatalf("replication_factor on the wire = %v (%T), want int32(3)", factor, factor)
	}
	if _, wrong := decoded["replicationfactor"]; wrong {
		t.Fatal("the untagged wire name replicationfactor is present; the bson tag is missing")
	}
}

// TestCreateBucketRequestOmitsAnAbsentReplicationFactor keeps the frame a
// client that says nothing about replication sends byte-identical to the one it
// sent before this field existed. "Absent" is the value that means inherit, and
// it must not become a zero on the wire that an older or a stricter reader can
// mistake for "zero copies".
//
// Ported from a4d11c5 as is.
func TestCreateBucketRequestOmitsAnAbsentReplicationFactor(t *testing.T) {
	encoded, err := bson.Marshal(CreateBucketRequest{
		Database: "app",
		Name:     "events",
		Type:     BucketTypeHash,
	})
	if err != nil {
		t.Fatalf("marshalling CreateBucketRequest: %v", err)
	}

	var decoded bson.M
	if err := bson.Unmarshal(encoded, &decoded); err != nil {
		t.Fatalf("unmarshalling the encoded request: %v", err)
	}
	for key := range decoded {
		if key == "replication_factor" || key == "replicationfactor" {
			t.Fatalf("an unset replication factor was written to the wire as %q; the omitempty is missing", key)
		}
	}
}

// TestBucketInfoWireNamesAreReplicationFactorAndInherited pins the keys a
// listing row carries the factor under; an untagged field would travel as
// "replicationfactor".
func TestBucketInfoWireNamesAreReplicationFactorAndInherited(t *testing.T) {
	encoded, err := bson.Marshal(BucketInfo{Name: "u", Type: BucketTypeHash, ReplicationFactor: 1, Inherited: true})
	if err != nil {
		t.Fatalf("marshalling BucketInfo: %v", err)
	}
	raw := bson.Raw(encoded)
	if factor, ok := raw.Lookup("replication_factor").Int32OK(); !ok || factor != 1 {
		t.Fatalf("replication_factor on the wire = %v (present %v), want int32 1; the row is %v", factor, ok, raw)
	}
	if inherited, ok := raw.Lookup("inherited").BooleanOK(); !ok || !inherited {
		t.Fatalf("inherited on the wire = %v (present %v), want true; the row is %v", inherited, ok, raw)
	}
}

// encodedKeys returns the top-level keys of a value as BSON encodes it, in
// order.
func encodedKeys(t *testing.T, value any) []string {
	t.Helper()
	encoded, err := bson.Marshal(value)
	if err != nil {
		t.Fatalf("marshalling %T: %v", value, err)
	}
	elements, err := bson.Raw(encoded).Elements()
	if err != nil {
		t.Fatalf("reading the elements of %T: %v", value, err)
	}
	keys := make([]string, 0, len(elements))
	for _, element := range elements {
		keys = append(keys, element.Key())
	}
	return keys
}

// TestTheStreamHandshakeWireNames pins the BSON name of every field of the two
// structs the stream handshake's build (spec §19.3.3, §20.4; build doc step
// 4.2) touched that a ring node still encodes: two nodes of different builds
// must agree on them, and an untagged field would travel under its lowercased
// Go name. Each row sets every field, so a missing tag shows as a wrong key.
func TestTheStreamHandshakeWireNames(t *testing.T) {
	cases := []struct {
		name  string
		value any
		want  []string
	}{
		{"ReplEntry in a term (dispatch 9)", ReplEntry{Seq: 1, Op: 1, Bucket: "b", Key: []byte{1}, Payload: []byte{1}, OwnerOutcome: 1, Term: 2},
			[]string{"seq", "op", "bucket", "key", "payload", "owner_outcome", "term"}},
		{"PlacementToCopy", PlacementToCopy{Database: "d", Bucket: "b", Node: "n"}, []string{"database", "bucket", "node"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := encodedKeys(t, tc.value); !slices.Equal(got, tc.want) {
				t.Fatalf("%s travels as %v, want %v", tc.name, got, tc.want)
			}
		})
	}
}
