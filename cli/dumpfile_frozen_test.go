package cli

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"
)

// frozenMember is one member of a released record kind as the 1.1.0 release wrote it: its
// position among the type's fields, its BSON name, whether it is left out when empty, and
// its Go type.
type frozenMember struct {
	index     int
	name      string
	omitempty bool
	goType    string
}

// frozenV1Members is the member set of the seven kinds of format version 1 and of the two
// nested types they carry, as v1.1.0 released them. It is a literal on purpose: a member
// added to a released kind, even with omitempty, changes what a 1.1 reader accepts (spec
// 3.1, F-1), and the fix is a new kind, never an edit here.
var frozenV1Members = map[string][]frozenMember{
	"dumpHeader": {
		{0, "t", false, "string"}, {1, "v", false, "int32"}, {2, "created", false, "time.Time"},
		{3, "tool", false, "string"}, {4, "user", false, "string"}, {5, "scope", false, "string"},
		{6, "consistency", false, "string"},
	},
	"dumpDB": {
		{0, "t", false, "string"}, {1, "name", false, "string"}, {2, "rf", false, "int32"},
		{3, "storage", false, "string"},
	},
	"dumpBucket": {
		{0, "t", false, "string"}, {1, "db", false, "string"}, {2, "name", false, "string"},
		{3, "fields", false, "[]cli.dumpField"}, {4, "expire_field", true, "string"},
		{5, "aggregates", false, "[]cli.dumpAggregate"}, {6, "unsupported", false, "[]string"},
	},
	"dumpDoc": {
		{0, "t", false, "string"}, {1, "db", false, "string"}, {2, "b", false, "string"},
		{3, "id", false, "string"}, {4, "f", false, "bson.Raw"},
	},
	"dumpElems": {
		{0, "t", false, "string"}, {1, "db", false, "string"}, {2, "b", false, "string"},
		{3, "id", false, "string"}, {4, "field", false, "string"}, {5, "kind", false, "string"},
		{6, "seq", false, "int32"}, {7, "els", false, "[]bson.Raw"}, {8, "keys", true, "[]string"},
		{9, "prios", true, "[]int64"},
	},
	"dumpSummaryRecord": {
		{0, "t", false, "string"}, {1, "records", false, "int64"}, {2, "databases", false, "int64"},
		{3, "buckets", false, "int64"}, {4, "entities", false, "int64"}, {5, "elements", false, "int64"},
	},
	"dumpFooter": {
		{0, "t", false, "string"}, {1, "bytes", false, "int64"}, {2, "sha256", false, "[]uint8"},
	},
	"dumpField": {
		{0, "name", false, "string"}, {1, "type", false, "string"}, {2, "of", true, "string"},
		{3, "expire_path", true, "string"},
	},
	"dumpAggregate": {
		{0, "store", false, "string"}, {1, "kind", false, "string"}, {2, "field", true, "string"},
		{3, "by", true, "string"},
	},
}

// recordMembers reads the members of a record type the way the BSON encoder sees them: every
// exported field, with the name and flags of its tag. An unexported field carries no member
// (the index work's dumpBucket.indexed is one), so it is skipped.
func recordMembers(t *testing.T, recordType reflect.Type) []frozenMember {
	t.Helper()
	var members []frozenMember
	for index := range recordType.NumField() {
		field := recordType.Field(index)
		if !field.IsExported() {
			continue
		}
		tag, tagged := field.Tag.Lookup("bson")
		if !tagged {
			t.Errorf("%s.%s is exported with no bson tag, so it is a member named by the encoder's default; a released kind's members are tagged", recordType.Name(), field.Name)
			continue
		}
		name, flags, _ := strings.Cut(tag, ",")
		members = append(members, frozenMember{
			index:     index,
			name:      name,
			omitempty: strings.Contains(","+flags+",", ",omitempty,"),
			goType:    field.Type.String(),
		})
	}
	return members
}

// TestV1RecordKindsAreFrozen is T3 of the ring dump-complete spec: the seven kinds
// of format version 1 and the nested dumpField and dumpAggregate keep the members v1.1.0
// released, by name, omitempty flag, position and Go type, and a golden of each kind written
// by the format 1 writer decodes and re-encodes to the same bytes. Goldens alone cannot see a
// member added with omitempty, because an absent member re-encodes equal; the reflection can.
func TestV1RecordKindsAreFrozen(t *testing.T) {
	types := map[string]reflect.Type{
		"dumpHeader":        reflect.TypeFor[dumpHeader](),
		"dumpDB":            reflect.TypeFor[dumpDB](),
		"dumpBucket":        reflect.TypeFor[dumpBucket](),
		"dumpDoc":           reflect.TypeFor[dumpDoc](),
		"dumpElems":         reflect.TypeFor[dumpElems](),
		"dumpSummaryRecord": reflect.TypeFor[dumpSummaryRecord](),
		"dumpFooter":        reflect.TypeFor[dumpFooter](),
		"dumpField":         reflect.TypeFor[dumpField](),
		"dumpAggregate":     reflect.TypeFor[dumpAggregate](),
	}
	for name, want := range frozenV1Members {
		got := recordMembers(t, types[name])
		if !reflect.DeepEqual(got, want) {
			t.Errorf("%s's members changed from the ones v1.1.0 released: a released kind never changes; put new information in a new kind (the ring dump-complete spec section 3.1, F-1 and F-2)\n got: %+v\nwant: %+v", name, got, want)
		}
	}

	for _, kind := range []string{dumpKindHeader, dumpKindDB, dumpKindBucket, dumpKindDoc, dumpKindElems, dumpKindSummary, dumpKindFooter} {
		golden, err := os.ReadFile(filepath.Join("testdata", "dump-v1-kinds", kind+".bson"))
		if err != nil {
			t.Fatalf("reading the %s golden: %v", kind, err)
		}
		record, err := decodeRecord(bson.Raw(golden))
		if err != nil {
			t.Errorf("the %s golden the format 1 writer made does not decode: %v", kind, err)
			continue
		}
		again, err := bson.Marshal(record)
		if err != nil {
			t.Fatalf("re-encoding the %s golden: %v", kind, err)
		}
		if !bytes.Equal(again, golden) {
			t.Errorf("the %s golden re-encodes to other bytes (%d, want %d): a 1.1 reader would call such a record damaged", kind, len(again), len(golden))
		}
		if since := dumpKindSince(kind); since != dumpFormatVersion {
			t.Errorf("the kinds table says %s was added by version %d, want %d", kind, since, dumpFormatVersion)
		}
	}
}

// TestANewerFileGetsTheVersionSentence is T4: a file of a version above this build's,
// holding a db record with a member this build does not know and a kind it does not know,
// gets the version sentence and never the damaged one (spec 3.1, F-3). Both oddities are in
// the file, or the test would pass for the wrong reason: the 1.1.0 reader calls such a file
// damaged because it decides the version after the strict decode.
func TestANewerFileGetsTheVersionSentence(t *testing.T) {
	header := dumpTestHeader()
	header.V = dumpReadableFormatVersion + 1
	records := []any{
		header,
		bson.D{{Key: "t", Value: dumpKindDB}, {Key: "name", Value: "app"}, {Key: "rf", Value: int32(1)},
			{Key: "storage", Value: "disk"}, {Key: "placement", Value: "spread"}},
		bson.D{{Key: "t", Value: "hologram"}, {Key: "n", Value: int64(1)}},
	}
	path := writeVerifyTestDumpWithSummary(t, records, &dumpSummaryRecord{T: dumpKindSummary, Records: 3, Databases: 1})

	_, err := verifyDump(path)
	if !errors.Is(err, errDumpNewerVersion) {
		t.Fatalf("a version %d file with a new member and a new kind gave %v, want the version sentence", header.V, err)
	}
	want := "This dump is format version 3 and this version of hoarddb reads version 2. Use the hoarddb that wrote it, or take a new dump with this version."
	if err.Error() != want {
		t.Fatalf("the refusal printed %q, want %q", err, want)
	}
}
