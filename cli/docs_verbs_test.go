package cli

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/internal/repofile"
)

// This file is the gate for the defect class that produced seven defects in one
// session: a document — the help, or a page of the user docs — showing a verb
// the CLI refuses. A developer copies what the documentation shows, gets a
// refusal, and has no reason to doubt the documentation.
//
// The existing claims gate (website/scripts/claims-check.sh, Leg 2) covers the
// plain bucket form only. Its pattern is
// `db\.[A-Za-z_][A-Za-z0-9_.]*\.[a-z_]+\(`, which matches `db.Users.find(` and
// none of the 112 store-field forms in the user docs, because those carry a
// bracketed document key; and its verb list is grepped from cli/handlers.go,
// while the store-field verbs live in cli/declare.go. Every defect this file
// guards was a store-field form. So the store-field half is checked here, in
// the package that owns the parser and the dispatch.
//
// The verdict is deliberately narrow: a documented form fails only when the CLI
// refuses it as a *verb* — "unknown bucket method", "is not a field-store
// verb", or a parse error. "No such bucket", "no such document" and
// "not supported by the engine" are data and feature answers, not
// documentation defects, and treating them as failures would make the gate
// unusable. A form the documentation shows being refused is checked too, but
// only that the refusal is the documented kind.

// The strings this gate once matched on are gone: every
// them: every "the CLI has no such verb here" refusal is a *UsageError —
// usagef — and so is a refusal of a verb's argument, which is the same defect
// seen from the other side. The typed check catches both, and catches a new one
// without editing this file. The strings are kept only in
// TestTheGateWouldCatchAKnownRefusal's error report.

// ringModePages are the user pages written for the ring, which is what a plain hoarddb session runs. The earlier
// engine's documented-verb walk skips them and the ring walk below reads them.
var ringModePages = map[string]bool{
	"getting-started.md": true, "data-types.md": true,
	"howto.md": true, "cluster-add-a-node.md": true, "howto-agent-memory.md": true, "howto-chat.md": true, "howto-ledger.md": true, "howto-social.md": true, "howto-video.md": true,
	// Rewritten for ring mode on 2026-11-19; their runnable examples are executed by
	// TestStoreTypesPageExamplesRun and TestRingPageExamplesRun.
	"store-types.md": true, "indexes.md": true, "large-files.md": true, "replication.md": true,
	"limitations.md": true, "user-management.md": true, "plan.md": true, "limits.md": true,
	// Ring statement `db.users["ada"].get()` on the ingest page, flagged by the verb walk
	// as the old-engine grammar: the page is ring mode, so it is listed here.
	"ingest.md": true,
	// The five-minute path: ring statements at the prompt, run end to end against a fresh server.
	"quickstart.md": true,
	// Shrunk to the statement families the ring runs, one runnable example each.
	"hql-spec.md": true,
}

// TestRingDocumentedStatementsParse is the ring-mode half of the documented-verb gate: every
// statement a ring-mode page shows at a prompt must parse with the ring grammar, so a page
// cannot teach a statement that help and Tab completion do not know.
func TestRingDocumentedStatementsParse(t *testing.T) {
	anchor, err := repofile.Find("docs/user/configuration.md")
	if err != nil {
		t.Fatalf("locating the user pages: %v", err)
	}
	prompt := regexp.MustCompile(`^\[h\]oardDB(?: \[[^\]]+\])?> (.+)$`)
	var parsed int
	for page := range ringModePages {
		body, readErr := os.ReadFile(filepath.Join(filepath.Dir(anchor), page))
		if readErr != nil {
			t.Fatalf("reading %s: %v", page, readErr)
		}
		lines := strings.Split(string(body), "\n")
		for i, line := range lines {
			m := prompt.FindStringSubmatch(line)
			if m == nil {
				continue
			}
			// A statement the page shows being refused as a parse error is a documented
			// refusal, and the next line is that refusal.
			if i+1 < len(lines) && strings.HasPrefix(lines[i+1], "CLI error: PARSE_ERROR") {
				continue
			}
			parsed++
			if _, parseErr := Parse(m[1], "app"); parseErr != nil {
				t.Errorf("%s shows %q, which the ring grammar does not parse: %v", page, m[1], parseErr)
			}
		}
	}
	if parsed < 20 {
		t.Fatalf("parsed only %d prompt lines: the scan stopped matching", parsed)
	}
}

// storeFieldCall is a `db.<bucket>["<key>"].<Field>.<verb>` call: the bucket key is bracketed, so
// the call is a store field's and not a bucket-level verb.
var storeFieldCall = regexp.MustCompile(`^db\.[A-Za-z_]\w*\[[^\]]+\]\.[A-Za-z_]\w*\.[A-Za-z_]\w*$`)

// documentArgument is the document a page line gives a store-field verb, and the call it belongs
// to. A line is skipped when it is not a store-field call on its own (a table row, a comment), when
// its arguments are a synopsis (`...`), or when it wraps onto the next line, because neither can be
// read as one statement.
func documentArgument(line string) (call, document string, ok bool) {
	line = strings.TrimSpace(line)
	if !strings.HasPrefix(line, "db.") {
		return "", "", false
	}
	if comment := strings.Index(line, "--"); comment >= 0 {
		line = strings.TrimSpace(line[:comment])
	}
	line = strings.TrimSpace(strings.TrimSuffix(line, ";"))
	open := strings.Index(line, "(")
	if open < 0 || !strings.HasSuffix(line, ")") {
		return "", "", false
	}
	call = line[:open]
	if !storeFieldCall.MatchString(call) {
		return "", "", false
	}
	body := line[open+1 : len(line)-1]
	if strings.Contains(body, "...") {
		return "", "", false
	}
	args, err := splitTopLevel(body)
	if err != nil || len(args) == 0 {
		return "", "", false
	}
	// A queue verb takes the document alone; put takes the key and then the document.
	return line, args[len(args)-1], true
}

// TestTheCaseStudyPassesDocumentsNotBareWords pins BUG-0714: the property-sage case study's "Each
// copy is an extra write" block showed `push(expense)`, a variable name from the application, which
// the CLI refuses with "could not read document expense". The page was archived out of the live
// user docs and only the private repository keeps it, so ringModePages cannot carry it: that walk
// reads the live pages and only `[h]oardDB>` prompt lines, of which the page has none. This reads
// the archived page and asks the CLI's own document reader about the document every store-field
// call on it passes.
func TestTheCaseStudyPassesDocumentsNotBareWords(t *testing.T) {
	body := repofile.ReadPrivate(t, "docs/user/completed/case-study-property-sage.md")
	calls := 0
	for _, line := range strings.Split(string(body), "\n") {
		call, document, ok := documentArgument(line)
		if !ok {
			continue
		}
		calls++
		document = strings.ReplaceAll(document, "<expenseID>", "e-1")
		if _, err := parseDocument(document); err != nil {
			t.Errorf("the archived case study shows %s: %v", call, err)
		}
	}
	if calls < 3 {
		t.Fatalf("found %d store-field calls on the page: the scan stopped matching", calls)
	}
}
