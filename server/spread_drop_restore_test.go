package server

import (
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/transport"
)

// Tests of step 4 where dump, restore and the drop meet (spread MVP note,
// section 4 and test 14): the printed sequence of build step 12b, restore into
// a spread collection, and restore --drop of one.

// TestDeclareOfStoreFieldsOnASpreadCollection: a declare of a store field the
// collection has is the identity a whole bucket answers; a new one is refused
// with the sequence that adds it, named for the bucket, and ALTER_BUCKET with
// the one for the factor.
func TestDeclareAndAlterRefusalsOfASpreadCollection(t *testing.T) {
	n := newSpreadNode(t, map[string]interface{}{"stores": []interface{}{map[string]interface{}{"name": "Purchases", "engine": "fifoStore"}}})
	same := n.send(transport.OpDeclareStoreFields, DeclareStoreFieldsRequest{Database: "app", Name: "User",
		Stores: []map[string]interface{}{{"name": "Purchases", "engine": "fifoStore"}}})
	if same.Opcode == transport.OpError || !strings.Contains(string(same.Payload), "already declares") {
		t.Fatalf("declaring a store field the collection has answered %s %q, want the identity", same.Opcode, same.Payload)
	}
	other := n.send(transport.OpDeclareStoreFields, DeclareStoreFieldsRequest{Database: "app", Name: "User",
		Stores: []map[string]interface{}{{"name": "Purchases", "engine": "lifoStore"}}})
	if other.Opcode != transport.OpError {
		t.Fatalf("declaring a field with another engine answered %s %q, want a refusal", other.Opcode, other.Payload)
	}
	wantDeclare := `The store fields of spread bucket "User" (database "app") are set when it is created, so declaring new ones is refused ` +
		`(declaring fields it already has is accepted, which is what a restore of its own dump does). ` +
		`To add a store field: dump --out ./dump-User app User, then drop bucket User in app, then create bucket User in app { placement: spread, <the old store fields and the new one> }, then restore --dir ./dump-User`
	fresh := n.send(transport.OpDeclareStoreFields, DeclareStoreFieldsRequest{Database: "app", Name: "User",
		Stores: []map[string]interface{}{{"name": "Wishes", "engine": "hashStore"}}})
	requireRefusedWith(t, "declaring a new store field", fresh, wantDeclare)
	wantAlter := `The replication factor of spread bucket "User" (database "app") is set when it is created, so 'alter bucket' is refused. ` +
		`To change it: dump --out ./dump-User app User, then drop bucket User in app, then create bucket User in app { placement: spread, replication_factor: <N> } with the bucket's other fields, then restore --dir ./dump-User`
	requireRefusedWith(t, "alter bucket", n.send(transport.OpAlterBucket, AlterBucketRequest{Database: "app", Name: "User", ReplicationFactor: 1}), wantAlter)
	for _, text := range []string{wantDeclare, wantAlter} {
		if strings.Contains(text, unitSeparator) {
			t.Fatal("a refusal names a part")
		}
	}
}
