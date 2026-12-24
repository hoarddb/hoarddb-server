package wire

import (
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/namepolicy"
)

// TestAuditFix03AStarIsNotADatabaseName: "*" means every database in a grant, so no database
// may take it, and the refusal names another way to write the command.
func TestAuditFix03AStarIsNotADatabaseName(t *testing.T) {
	if namepolicy.CheckDatabase("*", nil) == nil {
		t.Fatal(`CheckDatabase accepted the name "*"`)
	}
	err := databaseNameRefusal("*", nil)
	if err == nil {
		t.Fatal(`databaseNameRefusal accepted the name "*"`)
	}
	for _, want := range []string{`cannot be named "*"`, "create database app"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("refusal %q lacks %q", err, want)
		}
	}
}
