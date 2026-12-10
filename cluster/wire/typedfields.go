package wire

import (
	"encoding/binary"
	"fmt"
	"math"

	"github.com/hoarddb/hoarddb-bson/bson/bsontype"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
)

// A scalar field's declared type word is checked against the value on the write's door: the
// ring handler every client reaches (ringCheckDocument and writeUpdate) and the in-process
// Node API (documentOp). The owner and the replicas apply what the door passed, as they do for
// an undeclared field name, which is also refused at the door; the catalog and the wire are
// unchanged. The rules are typed-fields-spec 3.1, 3.3 and 4.1 to 4.3, less what this build does
// not record: no 'required', no parameterized object or array, and no per-bucket mode.

// maxExactDouble is 2^53, the largest magnitude below which every integer is a double exactly.
const maxExactDouble = int64(1) << 53

// scalarValueRefusal is the check of one value (a type byte then the BSON bytes, already
// validated) against a declared word. It returns what the value is, in words, and whether the
// declaration takes it. Null is accepted by every word: a declared field is optional.
func scalarValueRefusal(declared string, typed []byte) (received string, accepted bool) {
	kind := bsontype.Type(typed[0])
	received = receivedWord(kind, typed)
	if kind == bsontype.Null || declared == "any" {
		return received, true
	}
	switch declared {
	case "string":
		accepted = kind == bsontype.String
	case "int":
		accepted = kind == bsontype.Int32 || kind == bsontype.Int64
	case "int32":
		accepted = kind == bsontype.Int32 || (kind == bsontype.Int64 && fitsInt32(integerOf(typed)))
		if kind == bsontype.Int64 && !accepted {
			received = "a 64-bit integer outside int32's range (-2147483648 to 2147483647)"
		}
	case "double":
		accepted = kind == bsontype.Double || kind == bsontype.Int32 || (kind == bsontype.Int64 && exactInDouble(integerOf(typed)))
		if kind == bsontype.Int64 && !accepted {
			received = "a 64-bit integer larger than 2^53 in magnitude, which a double cannot hold exactly"
		}
	case "decimal":
		accepted = kind == bsontype.Decimal128
	case "number":
		accepted = kind == bsontype.Int32 || kind == bsontype.Int64 || kind == bsontype.Double || kind == bsontype.Decimal128
	case "bool":
		accepted = kind == bsontype.Boolean
	case "datetime":
		accepted = kind == bsontype.DateTime
	case "bsontimestamp":
		accepted = kind == bsontype.Timestamp
	case "binary":
		accepted = kind == bsontype.Binary
	case "uuid":
		accepted = isUUIDBinary(typed)
	case "objectid":
		accepted = kind == bsontype.ObjectID
	case "object":
		accepted = kind == bsontype.EmbeddedDocument
	case "array":
		accepted = kind == bsontype.Array
	case "regex":
		accepted = kind == bsontype.Regex
	case "null":
		accepted = false
	default:
		// A word this build does not know is not a mismatch: create refuses unknown words, so
		// none reaches a write.
		accepted = true
	}
	if kind == bsontype.Double && (declared == "int" || declared == "int32") {
		received = "a double (a number written with a decimal point or exponent)"
	}
	return received, accepted
}

// integerOf reads the value of an Int64 typed value.
func integerOf(typed []byte) int64 { return int64(binary.LittleEndian.Uint64(typed[1:9])) }

func fitsInt32(value int64) bool { return value >= math.MinInt32 && value <= math.MaxInt32 }

func exactInDouble(value int64) bool { return value >= -maxExactDouble && value <= maxExactDouble }

// isUUIDBinary reports binary subtype 4 with exactly 16 bytes of data.
func isUUIDBinary(typed []byte) bool {
	return bsontype.Type(typed[0]) == bsontype.Binary && binary.LittleEndian.Uint32(typed[1:5]) == 16 && typed[5] == 0x04
}

// receivedWord names a value's BSON type in the words of typed-fields-spec 6.2. A value is
// never echoed, only its type.
func receivedWord(kind bsontype.Type, typed []byte) string {
	switch kind {
	case bsontype.String:
		return "a string"
	case bsontype.Double:
		return "a double"
	case bsontype.Int32:
		return "a 32-bit integer"
	case bsontype.Int64:
		return "a 64-bit integer"
	case bsontype.Decimal128:
		return "a 128-bit decimal"
	case bsontype.Boolean:
		return "a boolean"
	case bsontype.DateTime:
		return "a datetime"
	case bsontype.Timestamp:
		return "a BSON timestamp"
	case bsontype.Binary:
		if isUUIDBinary(typed) {
			return "a UUID"
		}
		return fmt.Sprintf("binary data (subtype 0x%02x)", typed[5])
	case bsontype.ObjectID:
		return "an object id"
	case bsontype.EmbeddedDocument:
		return "a document"
	case bsontype.Array:
		return "an array"
	case bsontype.Regex:
		return "a regular expression"
	case bsontype.Null:
		return "null"
	default:
		return fmt.Sprintf("a deprecated BSON type (0x%02x)", byte(kind))
	}
}

// scalarExamples is a value each declared word takes, written as the CLI takes it.
var scalarExamples = map[string]string{
	"string": `"text"`, "int32": "36", "int": "36", "double": "9.5", "decimal": `{$numberDecimal: "9.99"}`, "number": "36",
	"bool": "true", "datetime": `{$date: "2026-10-03T12:00:00Z"}`, "bsontimestamp": "{$timestamp: {t: 1759492800, i: 1}}",
	"binary": `{$binary: {base64: "AQID", subType: "00"}}`, "uuid": `{$uuid: "0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5b"}`,
	"objectid": `{$oid: "66fe1a2b3c4d5e6f70819203"}`, "object": `{city: "Tirana"}`, "array": `["a", "b"]`,
	"regex": `{$regularExpression: {pattern: "^a", options: "i"}}`, "null": "null",
}

// scalarRefusal refuses a value that the scalar field entry does not take: FIELD_TYPE, naming
// the field, the declared word and what was sent, then the two fixes. A store field is not a
// scalar and is checked by its own verbs. typed is valid BSON: the caller validated it, or the
// BSON library encoded it. changing is an update: the document exists and is left as it was.
func (b bucketRef) scalarRefusal(entry machine.FieldEntry, typed []byte, changing bool) error {
	if isStoreType(entry.Type) || entry.ID == b.expireField() {
		// The bucket's expire field is checked by the owner's apply (expiry.go), whose text says
		// what a wrong value would do to the document's expiry and how to make it permanent.
		return nil
	}
	received, accepted := scalarValueRefusal(entry.Type, typed)
	if accepted {
		return nil
	}
	subject, outcome := "document's", "written"
	if changing {
		subject, outcome = "update's", "changed"
	}
	return &cluster.Error{Code: cluster.CodeFieldType, Message: fmt.Sprintf(
		"Field %q in bucket %q (database %q) is declared %s, but this %s %s is %s, so the document was not %s. "+
			"Send %s as %s, for example {%s: %s}; or declare a field that takes any value: 'alter bucket %s in %s { add <NewField> any }'",
		entry.Name, b.name, b.db, entry.Type, subject, entry.Name, received, outcome,
		entry.Name, entry.Type, entry.Name, scalarExamples[entry.Type], b.name, b.db)}
}

// expireField is the id of the bucket's expire datetime field in force: the pending expiry
// table when its version is the one this bucketRef resolved, otherwise the declaration's own.
func (b bucketRef) expireField() uint16 {
	pending := b.entry.Decl.Pending
	if pending != nil && pending.Version == b.version && pending.Expire != nil {
		return pending.Expire.BucketField
	}
	return b.entry.Decl.Expire.BucketField
}

// scalarRefusals checks the operations of an update that write a whole value into a field:
// set, min and max. inc and mul take a number whatever the field's word, and push and add to
// set write an element, which the declaration does not describe in this build.
func (b bucketRef) scalarRefusals(fields []cluster.FieldOp) error {
	for _, field := range fields {
		if field.OpCode != cluster.UpdateSet && field.OpCode != cluster.UpdateMin && field.OpCode != cluster.UpdateMax {
			continue
		}
		entry, ok := entryByID(b.table, field.FieldID)
		if !ok || len(field.Value) == 0 || ringCheckTypedValue(field.Value) != nil {
			continue
		}
		if err := b.scalarRefusal(entry, field.Value, true); err != nil {
			return err
		}
	}
	return nil
}
