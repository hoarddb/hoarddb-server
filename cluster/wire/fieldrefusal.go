package wire

import (
	"strconv"

	"github.com/hoarddb/hoarddb-bson/bson/bsontype"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
)

// fieldNotDeclared builds the FIELD_TYPE refusal for a field a bucket does not declare,
// or declares as a store when a scalar is expected. db and bucket are the real names.
// value is the written value as the wire stores it (type byte then BSON bytes) when one is
// known; nil leaves the template's <type> placeholder.
func fieldNotDeclared(db, bucket string, table machine.FieldTable, field string, value []byte) *cluster.Error {
	args := map[string]string{
		"field": field, "db": db, "bucket": bucket, "declared": declaredScalars(table),
	}
	if entry, ok := entryNamed(table, field); ok && isStoreType(entry.Type) {
		args["verb"], args["storetask"] = storeVerbWord(entry.Type)
		return &cluster.Error{Code: cluster.CodeFieldType, Message: cluster.CodeFieldType.Text(cluster.CondFieldIsStore, args)}
	}
	if word := scalarTypeWord(value); word != "" {
		args["type"] = word
	}
	return &cluster.Error{Code: cluster.CodeFieldType, Message: cluster.CodeFieldType.Text(cluster.CondFieldNotDeclared, args)}
}

// storeVerbWord returns the verb and what it does for a declared store type in the store
// refusal. Only verbs the CLI grammar has for that type are named: pop for the two queues,
// list for the stores list reads, and count for a blobStore (its only store verb here).
func storeVerbWord(declared string) (verb, task string) {
	switch declared {
	case "fifoStore":
		return "pop", "to take its next element (a queue)"
	case "lifoStore":
		return "pop", "to take its next element (a stack)"
	case "heapStore", "hashStore", "btreeStore":
		return "list", "to read its elements"
	case "blobStore":
		return "count", "to count its elements (a blobStore's only store verb in this build)"
	default:
		return "count", "to count its elements"
	}
}

// fieldIDNotDeclared is fieldNotDeclared for a field id. A live table entry names the field,
// even when it is a store the caller did not expect (fieldNotDeclared picks the store text);
// an id with no live entry uses the unnamed-id clause and quotes no alter bucket line. read
// picks the text that names the request rather than the write (BUG-1190).
func fieldIDNotDeclared(db, bucket string, table machine.FieldTable, id uint16, value []byte, read bool) *cluster.Error {
	if entry, ok := entryByID(table, id); ok {
		return fieldNotDeclared(db, bucket, table, entry.Name, value)
	}
	field := "unknown"
	if id != 0 {
		field = strconv.FormatUint(uint64(id), 10)
	}
	condition := cluster.CondFieldNotDeclaredUnnamed
	if read {
		condition = cluster.CondFieldNotDeclaredUnnamedRead
	}
	return &cluster.Error{Code: cluster.CodeFieldType, Message: cluster.CodeFieldType.Text(condition, map[string]string{
		"field": field, "db": db, "bucket": bucket, "declared": declaredScalars(table),
	})}
}

// scalarTypeWord is the narrowest declarable hoardDB scalar type word that takes the BSON
// type of value, or "" when no value is known. A deprecated BSON type maps to "any", the one
// word that takes it.
func scalarTypeWord(value []byte) string {
	if len(value) == 0 {
		return ""
	}
	switch bsontype.Type(value[0]) {
	case bsontype.String:
		return "string"
	case bsontype.Int32:
		return "int32"
	case bsontype.Int64:
		return "int"
	case bsontype.Double:
		return "double"
	case bsontype.Decimal128:
		return "decimal"
	case bsontype.Boolean:
		return "bool"
	case bsontype.DateTime:
		return "datetime"
	case bsontype.Timestamp:
		return "bsontimestamp"
	case bsontype.Binary:
		if len(value) >= 6 && isUUIDBinary(value) {
			return "uuid"
		}
		return "binary"
	case bsontype.ObjectID:
		return "objectid"
	case bsontype.EmbeddedDocument:
		return "object"
	case bsontype.Array:
		return "array"
	case bsontype.Regex:
		return "regex"
	case bsontype.Null:
		return "null"
	default:
		return "any"
	}
}
