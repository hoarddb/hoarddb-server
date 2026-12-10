package server

import (
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"
)

// TestUserReplyNamesTheLoginGeneration: the user reply row shows the counter as login_generation,
// the name of the record's field, and carries no "epoch" (which is the membership epoch elsewhere).
func TestUserReplyNamesTheLoginGeneration(t *testing.T) {
	encoded, err := bson.Marshal(UserInfo{Username: "ada"})
	if err != nil {
		t.Fatal(err)
	}
	var row bson.M
	if err := bson.Unmarshal(encoded, &row); err != nil {
		t.Fatal(err)
	}
	if _, has := row["epoch"]; has {
		t.Errorf("the user reply still carries an epoch key: %v", row)
	}
	if _, has := row["login_generation"]; !has {
		t.Errorf("the user reply carries no login_generation key: %v", row)
	}
}
