package wire

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
	"github.com/hoarddb/hoarddb-server/store"
)

// TestFieldNotDeclaredRefusalSitesFillNames: every site that builds the field-not-declared
// refusal prints the database and bucket names, never a '#' field id, lists the declared
// scalars, and fills the alter-bucket type when a written value's BSON type names one
// declarable scalar word; only a site with no value leaves <type> (BUG-1189).
// [BREAK: print numeric database or bucket ids, '#<id>' for a field, or leave <type> when a value is known]
func TestFieldNotDeclaredRefusalSitesFillNames(t *testing.T) {
	topo := &fakeTopology{committed: testEpoch, self: "n1", members: 3, dbRow: DatabaseInfo{Name: "app"}}
	table := machine.FieldTable{
		Entries: []machine.FieldEntry{
			{ID: 2, Type: "string", Name: "Name"},
			{ID: 3, Type: "int", Name: "Age"},
			{ID: 4, Type: "fifoStore", Name: "Purchases"},
		},
		Retired: []machine.RetiredID{{ID: 7}},
	}
	schema := &fakeSchema{name: "users", decl: machine.Declaration{BucketID: testBucket, Fields: table}}
	ref := bucketRef{dbID: testDB, db: "app", name: "users", table: table}
	typedText := typedValue(t, "Ada")
	encID, err := store.EncodeComponent("doc")
	if err != nil {
		t.Fatal(err)
	}
	documentOp := func(fieldID uint16, value []byte) cluster.Op {
		return cluster.Op{Class: cluster.OpInsert, EncID: encID, IDValue: stringValue("doc"),
			Fields: []cluster.FieldOp{{FieldID: fieldID, Value: value}}}
	}
	filter, err := bson.Marshal(bson.D{{Key: "Nope", Value: "Ada"}})
	if err != nil {
		t.Fatal(err)
	}
	storeFilter, err := bson.Marshal(bson.D{{Key: "Purchases", Value: "Ada"}})
	if err != nil {
		t.Fatal(err)
	}
	scanner := NewSlotScanner(SlotScannerConfig{Topology: topo, Schema: schema})
	server := &ringServer{}
	ctx := context.Background()
	rows := []struct {
		name       string
		run        func(*testing.T) error
		field      string
		alter      string
		unnamed    bool
		noDeclared bool
		altNames   []string
	}{
		{"ringserve fieldOf unnamed id", func(*testing.T) error {
			_, err := server.fieldOf(ref, nil, 9, "count", true)
			return err
		}, "field id 9", "", true, false, nil},
		{"ringserve fieldOf scalar field", func(*testing.T) error {
			_, err := server.fieldOf(ref, nil, 2, "count", true)
			return err
		}, `field "Name"`, "alter bucket users { add Name <type> }", false, false, nil},
		{"ringserve ringCheckDocument undeclared id", func(*testing.T) error {
			return ringCheckDocument(ref, documentOp(9, typedText), func(uint16) string { return "" })
		}, "field id 9", "", true, false, nil},
		{"ringserve ringCheckDocument store field", func(*testing.T) error {
			return ringCheckDocument(ref, documentOp(4, typedText), func(uint16) string { return "" })
		}, `field "Purchases"`, "", false, false, nil}, // a declared store: no alter line (see unset_store_field_test.go)
		{"ringserve writeUpdate undeclared id", func(*testing.T) error {
			sent := cluster.Op{Class: cluster.OpUpdate, EncID: encID, Fields: []cluster.FieldOp{{FieldID: 9, OpCode: cluster.UpdateSet, Value: typedText}}}
			op := ref.template()
			_, err := server.writeUpdate(ctx, ref, op, sent, writeOptions{})
			return err
		}, "field id 9", "", true, false, nil},
		{"ringserve writeUpdate store field", func(*testing.T) error {
			sent := cluster.Op{Class: cluster.OpUpdate, EncID: encID, Fields: []cluster.FieldOp{{FieldID: 4, OpCode: cluster.UpdateSet, Value: typedText}}}
			op := ref.template()
			_, err := server.writeUpdate(ctx, ref, op, sent, writeOptions{})
			return err
		}, `field "Purchases"`, "", false, false, nil}, // a declared store: no alter line (see unset_store_field_test.go)
		{"ringserve ringCheckGuard unnamed id", func(*testing.T) error {
			sent := cluster.Op{Class: cluster.OpUpdate, Guard: []cluster.GuardTerm{{FieldID: 9, Value: typedText}}}
			return ringCheckGuard(ref, sent)
		}, "field id 9", "", true, false, nil},
		{"ringserve ringCheckGuard store field", func(*testing.T) error {
			sent := cluster.Op{Class: cluster.OpUpdate, Guard: []cluster.GuardTerm{{FieldID: 4, Value: typedText}}}
			return ringCheckGuard(ref, sent)
		}, `field "Purchases"`, "", false, false, nil}, // a declared store: no alter line (see unset_store_field_test.go)
		{"slotscan plan undeclared filter field", func(*testing.T) error {
			_, err := scanner.plan(testDB, testBucket, filter, cluster.SlotMask{}, nil)
			return err
		}, `field "Nope"`, "alter bucket users { add Nope string }", false, false, nil},
		{"slotscan plan store filter field", func(*testing.T) error {
			_, err := scanner.plan(testDB, testBucket, storeFilter, cluster.SlotMask{}, nil)
			return err
		}, `field "Purchases"`, "", false, false, nil},
		{"node documentFieldOps undeclared name", func(*testing.T) error {
			_, _, err := ref.documentFieldOps(bson.D{{Key: "Nope", Value: "Ada"}}, true)
			return err
		}, `field "Nope"`, "alter bucket users { add Nope string }", false, false, nil},
		{"node storeField undeclared name", func(*testing.T) error {
			_, err := ref.storeField("Nope")
			return err
		}, `field "Nope"`, "alter bucket users { add Nope <type> }", false, false, nil},
		{"node updateOps unset", func(*testing.T) error {
			_, err := ref.updateOps(UpdateRequest{Unset: []string{"Nope"}})
			return err
		}, `field "Nope"`, "alter bucket users { add Nope <type> }", false, false, nil},
		{"node renameOps source", func(*testing.T) error {
			_, err := ref.renameOps(bson.D{{Key: "Nope", Value: "Name"}})
			return err
		}, `field "Nope"`, "alter bucket users { add Nope <type> }", false, false, nil},
		{"projection undeclared name", func(*testing.T) error {
			_, err := ref.projection([]string{"Nope"})
			return err
		}, `field "Nope"`, "", false, false, nil},
		{"typedfields scalar type refusal", func(*testing.T) error {
			entry, _ := entryNamed(table, "Age")
			return ref.scalarRefusal(entry, typedValue(t, "Ada"), false)
		}, `Field "Age"`, "alter bucket users in app { add <NewField> any }", false, true, []string{`bucket "users"`, `database "app"`}},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			err := row.run(t)
			if err == nil {
				t.Fatal("the field was accepted, want a FIELD_TYPE refusal")
			}
			var coded *cluster.Error
			if !errors.As(err, &coded) || coded.Code != cluster.CodeFieldType {
				t.Fatalf("got %v, want FIELD_TYPE", err)
			}
			text := coded.Message
			if strings.Contains(text, "#") {
				t.Errorf("refusal says %q, want no '#'", text)
			}
			if numeric := fmt.Sprintf("%d.%d", testDB, testBucket); strings.Contains(text, numeric) {
				t.Errorf("refusal says %q, want names instead of %s", text, numeric)
			}
			if row.altNames == nil {
				if !strings.Contains(text, "app.users") {
					t.Errorf("refusal says %q, want app.users", text)
				}
			} else {
				for _, want := range row.altNames {
					if !strings.Contains(text, want) {
						t.Errorf("refusal says %q, want %q", text, want)
					}
				}
			}
			if !row.noDeclared {
				if !strings.Contains(text, "Name, Age") {
					t.Errorf("refusal says %q, want the declared list Name, Age", text)
				}
				if strings.Contains(text, "Name, Age, Purchases") {
					t.Errorf("refusal says %q, want the store field left out of the declared list", text)
				}
			}
			if !strings.Contains(text, row.field) {
				t.Errorf("refusal says %q, want %q", text, row.field)
			}
			if row.alter != "" {
				if !strings.Contains(text, row.alter) {
					t.Errorf("refusal says %q, want the alter line %q", text, row.alter)
				}
				if strings.Contains(row.alter, "<type>") {
					if !strings.Contains(text, "<type>") {
						t.Errorf("refusal says %q, want <type> where no value is known", text)
					}
				} else if !strings.Contains(row.alter, "<NewField>") && strings.Contains(text, "<type>") {
					t.Errorf("refusal says %q, want a concrete type instead of <type>", text)
				}
			}
			if row.unnamed && strings.Contains(text, "alter bucket") {
				t.Errorf("refusal says %q, want no alter bucket line for an id with no name", text)
			}
		})
	}
}
