package cli

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/ringclient"
)

// planFirstRunDump writes a small blog as JSON Lines: users and posts with
// snake_case fields, and comments that name a post and an author.
func planFirstRunDump(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	var users, posts, comments strings.Builder
	for index := range 30 {
		fmt.Fprintf(&users, `{"_id":"u%02d","name":"Person %02d","signup_date":"2026-01-01T00:00:00Z"}`+"\n", index, index)
	}
	for index := range 60 {
		fmt.Fprintf(&posts, `{"_id":"p%02d","author_id":"u%02d","title":"Post %02d"}`+"\n", index, index%30, index)
	}
	for index := range 400 {
		fmt.Fprintf(&comments, `{"_id":"c%03d","post_id":"p%02d","author_id":"u%02d","ts":"2026-02-01T00:%02d:00Z","body":"text"}`+"\n", index, index%60, index%30, index%60)
	}
	for name, content := range map[string]string{"users.jsonl": users.String(), "posts.jsonl": posts.String(), "comments.jsonl": comments.String()} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

// TestPlanPrintedStatementsAndIngestCommandsRunVerbatim is the first-run path of
// the user page: the plan's statements, then the ingest commands its Next section
// prints, run against a real server, must succeed as printed and build no bucket
// the plan did not suggest. A kind folded into a store field has no ingest target,
// and the plan says so instead of printing a command that cannot work.
func TestPlanPrintedStatementsAndIngestCommandsRunVerbatim(t *testing.T) {
	dir := planFirstRunDump(t)
	code, plan, stderr := runPlanForTest(t, "", false, filepath.Join(dir, "users.jsonl"), filepath.Join(dir, "posts.jsonl"), filepath.Join(dir, "comments.jsonl"), "--no-input", "--out", "-")
	if code != ExitOK {
		t.Fatalf("plan: exit %d\n%s", code, stderr)
	}
	address, client := newRingTestHost(t)
	session := NewRingSession(NewRingAPI(client))
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	for _, statement := range []string{"create database app", "use app"} {
		if _, err := session.Execute(ctx, statement); err != nil {
			t.Fatalf("%s: %v", statement, err)
		}
	}
	created := map[string]bool{}
	for _, statement := range planPrimaryStatements(plan) {
		if _, err := session.Execute(ctx, statement); err != nil {
			t.Fatalf("the plan's own statement fails: %s\n%v", statement, err)
		}
		created[strings.Fields(statement)[2]] = true
	}
	ingests := regexp.MustCompile("`(hoarddb ingest [^`]+)`").FindAllStringSubmatch(plan, -1)
	if len(ingests) == 0 {
		t.Fatalf("the plan prints no ingest command:\n%s", plan)
	}
	for _, match := range ingests {
		args := strings.Fields(strings.TrimPrefix(match[1], "hoarddb ingest "))
		if code, _, errText := ingestOnHost(t, address, args...); code != ExitOK {
			t.Fatalf("the printed command fails: %s\nexit %d\n%s", match[1], code, errText)
		}
	}
	page, err := client.ShowBuckets(ctx, "app", ringclientPage())
	if err != nil {
		t.Fatal(err)
	}
	for _, bucket := range page.Buckets {
		if !created[bucket.Name] {
			t.Errorf("bucket %q exists but the plan did not suggest it", bucket.Name)
		}
	}
	if !strings.Contains(plan, "no ingest target") {
		t.Errorf("the folded kind is not explained:\n%s", plan)
	}
}

// planPrimaryStatements returns the create statements of the HQL section whose
// heading is a plain bucket name: the statements the plan suggests, not its
// alternatives.
func planPrimaryStatements(plan string) []string {
	var statements []string
	blocks := regexp.MustCompile("(?m)^### ([^\n]+)\n\n```text\n((?:[^`])*)```").FindAllStringSubmatch(plan[strings.Index(plan, "## 7. HQL"):], -1)
	for _, block := range blocks {
		if strings.Contains(block[1], "(") {
			continue
		}
		for _, line := range strings.Split(block[2], "\n") {
			if strings.HasPrefix(line, "create bucket") {
				statements = append(statements, line)
			}
		}
	}
	return statements
}

func ringclientPage() ringclient.PageRequest { return ringclient.PageRequest{} }
