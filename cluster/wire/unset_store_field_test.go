package wire

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/cluster"
)

func storeFieldRefusal(t *testing.T, err error, field string) string {
	t.Helper()
	if err == nil {
		t.Fatalf("writing %s was accepted, want FIELD_TYPE", field)
	}
	var coded *cluster.Error
	if !errors.As(err, &coded) || coded.Code != cluster.CodeFieldType {
		t.Fatalf("writing %s: %v, want FIELD_TYPE", field, err)
	}
	return coded.Message
}

func requireFieldIsStoreText(t *testing.T, message, field string) {
	t.Helper()
	if !strings.Contains(message, "is a store") {
		t.Errorf("refusal %q does not say field %s is a store", message, field)
	}
	for _, banned := range []string{"is not declared", "alter bucket", "[key]"} {
		if strings.Contains(message, banned) {
			t.Errorf("refusal %q says %q about declared store field %s", message, banned, field)
		}
	}
}

// TestByNameStoreFieldRefusalsNameTheStore: every by-name caller (update set, unset, rename,
// insert, list filter, ring list and ring count filter) refused a field the bucket declares as
// a store with the store text, not the undeclared one that offers an alter bucket add.
func TestByNameStoreFieldRefusalsNameTheStore(t *testing.T) {
	env := u66Start(t)
	c := env.login(t)
	ctx := context.Background()
	filter := func(t *testing.T) []byte {
		t.Helper()
		raw, err := bson.Marshal(bson.D{{Key: "Queue", Value: "x"}})
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}
	rows := []struct {
		name, field string
		run         func(t *testing.T) error
	}{
		{"update set by name", "Queue", func(t *testing.T) error {
			_, err := env.node.Update(ctx, UpdateRequest{Database: u30iDB, Bucket: "Box", ID: "b1", Set: bson.D{{Key: "Queue", Value: "x"}}})
			return err
		}},
		{"update unset by name", "Queue", func(t *testing.T) error {
			_, err := env.node.Update(ctx, UpdateRequest{Database: u30iDB, Bucket: "Box", ID: "b1", Unset: []string{"Queue"}})
			return err
		}},
		{"update rename source by name", "Queue", func(t *testing.T) error {
			_, err := env.node.Update(ctx, UpdateRequest{Database: u30iDB, Bucket: "Box", ID: "b1", Rename: bson.D{{Key: "Queue", Value: "Name"}}})
			return err
		}},
		{"insert field by name", "Queue", func(t *testing.T) error {
			_, err := env.node.Insert(ctx, u30iDB, "Box", bson.D{{Key: "_id_", Value: "b2"}, {Key: "Queue", Value: "x"}})
			return err
		}},
		{"list filter by name", "Queue", func(t *testing.T) error {
			_, err := env.node.List(ctx, u30iDB, "Box", bson.D{{Key: "Queue", Value: "x"}}, 10)
			return err
		}},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			message := storeFieldRefusal(t, row.run(t), row.field)
			requireFieldIsStoreText(t, message, row.field)
		})
	}
	t.Run("ring list filter by name", func(t *testing.T) {
		refusal := u66Refusal(t, c.list(t, RingListRequest{Database: u30iDB, Bucket: "Box", Filter: filter(t)}), cluster.CodeFieldType)
		requireFieldIsStoreText(t, refusal.Message, "Queue")
	})
	t.Run("ring count filter by name", func(t *testing.T) {
		refusal := u66Refusal(t, c.count(t, RingCountRequest{Database: u30iDB, Bucket: "Box", Filter: filter(t)}), cluster.CodeFieldType)
		requireFieldIsStoreText(t, refusal.Message, "Queue")
	})
}

// TestStoreFieldNotDeclaredGetsTheAlterFix: a name the bucket never declares keeps the old text
// that offers the alter bucket add line.
func TestStoreFieldNotDeclaredGetsTheAlterFix(t *testing.T) {
	env := u66Start(t)
	_, err := env.node.Update(context.Background(), UpdateRequest{Database: u30iDB, Bucket: "Box", ID: "b1", Set: bson.D{{Key: "Nope", Value: "x"}}})
	message := storeFieldRefusal(t, err, "Nope")
	for _, want := range []string{`field "Nope" is not declared`, "alter bucket Box { add Nope string }"} {
		if !strings.Contains(message, want) {
			t.Errorf("refusal %q lacks %q", message, want)
		}
	}
}

// TestStoreFieldRefusalNamesAStatementItsTypeHas: the store text quotes the key and names one
// statement that exists for the field's store type, and pop() only for the two queues.
func TestStoreFieldRefusalNamesAStatementItsTypeHas(t *testing.T) {
	env := u66Start(t)
	ctx := context.Background()
	rows := []struct {
		field, verb string
	}{
		{"Queue", "pop"}, {"Stack", "pop"},
		{"Ranked", "list"}, {"Table", "list"}, {"Tree", "list"},
		{"Files", "count"},
	}
	for _, row := range rows {
		t.Run(row.field, func(t *testing.T) {
			_, err := env.node.Update(ctx, UpdateRequest{Database: u30iDB, Bucket: "Box", ID: "b1", Set: bson.D{{Key: row.field, Value: "x"}}})
			message := storeFieldRefusal(t, err, row.field)
			requireFieldIsStoreText(t, message, row.field)
			want := fmt.Sprintf(`db.Box["<id>"].%s.%s()`, row.field, row.verb)
			if !strings.Contains(message, want) {
				t.Errorf("refusal %q lacks %q", message, want)
			}
			for _, other := range []string{"pop()", "list()", "count()"} {
				if other != row.verb+"()" && strings.Contains(message, other) {
					t.Errorf("refusal %q names %s for a %s field", message, other, row.field)
				}
			}
			if !strings.Contains(message, "name one of the scalar fields") {
				t.Errorf("refusal %q does not offer the scalar fields", message)
			}
		})
	}
}

// TestUnsetOfADeclaredStoreFieldNamesTheRealSituation: an unset of a store field the bucket
// declares must not say the field is "not declared" or tell the caller to add it; the field
// exists, and the fix is the store verb for that store.
func TestUnsetOfADeclaredStoreFieldNamesTheRealSituation(t *testing.T) {
	env := u66Start(t)
	c := env.login(t)
	queueID := env.fieldID(t, "Queue")
	refusal := u66Refusal(t, c.keyed(env.update(t, "b1", cluster.FieldOp{FieldID: queueID, OpCode: cluster.UpdateUnset})), cluster.CodeFieldType)
	t.Logf("refusal text: %s", refusal.Message)
	for _, bad := range []string{"is not declared", "{ add Queue"} {
		if strings.Contains(refusal.Message, bad) {
			t.Errorf("refusal %q says %q about a field the bucket declares", refusal.Message, bad)
		}
	}
	if !strings.Contains(refusal.Message, "Queue") || !strings.Contains(refusal.Message, "store") {
		t.Errorf("refusal %q does not name the Queue store field", refusal.Message)
	}
}
