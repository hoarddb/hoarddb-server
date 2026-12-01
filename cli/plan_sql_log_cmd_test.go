package cli

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// sqlTestGeneralLog writes a MySQL general log whose statements are the given
// texts, each on connection 8, and returns its path.
func sqlTestGeneralLog(t *testing.T, statements ...string) string {
	t.Helper()
	var log strings.Builder
	log.WriteString("Time                 Id Command    Argument\n")
	for position, text := range statements {
		fmt.Fprintf(&log, "2026-11-23T10:00:%02d.000000Z\t    8 Query\t%s\n", position%60, text)
	}
	path := filepath.Join(t.TempDir(), "general.log")
	if err := os.WriteFile(path, []byte(log.String()), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// TestPlanSQLWithLogSavedModelReplansIdentically: --save-model writes the model the
// producer built, with the trace and what the log held, and planning that file
// prints the same plan.
func TestPlanSQLWithLogSavedModelReplansIdentically(t *testing.T) {
	var statements []string
	for range 30 {
		statements = append(statements, "SELECT * FROM comments WHERE post_id = 4412 ORDER BY created_at ASC LIMIT 20")
	}
	statements = append(statements, "SELECT * FROM posts WHERE id = 7731", "SET NAMES utf8mb4")
	log := sqlTestGeneralLog(t, statements...)
	saved := filepath.Join(t.TempDir(), "app.model.json")
	code, direct, stderr := planSQLRun(t, sqlFixtureDir+"blog.mysql.sql", "--log", log, "--no-input", "--out", "-", "--save-model", saved)
	if code != ExitOK {
		t.Fatalf("exit %d\n%s", code, stderr)
	}
	if strings.Contains(direct, "not decided") {
		t.Errorf("a plan with a log still has no verdict:\n%s", direct)
	}
	for _, want := range []string{"note: query log (MySQL general log): 31 statements read", "capture window: 2026-11-23 10:00:00 to 2026-11-23 10:00:31", "trace: "} {
		if !strings.Contains(direct, want) {
			t.Errorf("the plan lacks %q:\n%s", want, direct)
		}
	}
	code, replanned, stderr := planSQLRun(t, saved, "--no-input", "--out", "-")
	if code != ExitOK {
		t.Fatalf("replan: exit %d\n%s", code, stderr)
	}
	if replanned != direct {
		t.Errorf("the saved model prints another plan:\n%s\n--- versus ---\n%s", replanned, direct)
	}
}
