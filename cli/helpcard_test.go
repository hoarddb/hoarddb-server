package cli

import (
	"bytes"
	"encoding/json"
	"os"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/version"
)

// The machine-readable help card: `hoarddb help --json` prints one JSON document,
// walked from ringForms and ringVerbs, so a tool (the site's /llms.txt) can list
// every statement the grammar accepts without reading Go. The tests below are the
// card's contract: its header, its ids, its completeness in both directions, its
// order, and a golden of the whole document.

const helpCardGoldenPath = "testdata/help-card.json"

// helpCardDoc is the document's schema. It is declared here rather than taken from
// the implementation on purpose: a test that read the struct it is checking could
// not see a field renamed under it.
type helpCardDoc struct {
	Tool       string              `json:"tool"`
	Version    string              `json:"version"`
	Schema     int                 `json:"schema"`
	Statements []helpCardStatement `json:"statements"`
}

type helpCardStatement struct {
	ID            string               `json:"id"`
	Verb          string               `json:"verb"`
	Group         string               `json:"group"`
	Syntax        string               `json:"syntax"`
	Arguments     []helpCardArgument   `json:"arguments"`
	Examples      []string             `json:"examples"`
	NeedsDatabase bool                 `json:"needs_database"`
	Unavailable   *helpCardUnavailable `json:"unavailable"`
	UnavailableOn []string             `json:"unavailable_on"`
}

type helpCardArgument struct {
	Name     string   `json:"name"`
	Kind     string   `json:"kind"`
	Show     string   `json:"show"`
	Optional bool     `json:"optional"`
	Choices  []string `json:"choices"`
}

type helpCardUnavailable struct {
	Reason string `json:"reason"`
}

// runHelpJSON runs `hoarddb help --json` the way main does. The verb writes to the
// process's own streams, as the other verbs do.
func runHelpJSON(t *testing.T) (code int, stdout, stderr string) {
	t.Helper()
	return captureProcessStreams(t, func() int {
		return RunMain(Invocation{
			Args:   []string{"help", "--json"},
			Stdin:  strings.NewReader(""),
			Stdout: os.Stdout, Stderr: os.Stderr,
			Getenv: func(string) string { return "" },
		})
	})
}

// decodeHelpCard reads the one document the command printed.
func decodeHelpCard(t *testing.T, text string) helpCardDoc {
	t.Helper()
	var doc helpCardDoc
	if err := json.Unmarshal([]byte(text), &doc); err != nil {
		t.Fatalf("help --json did not print one JSON document: %v\nfirst 300 bytes: %.300s", err, text)
	}
	return doc
}

// helpStatementID is the stable id the card must give a statement. The two tables
// need the prefix because list, count and get are a form and a store verb both.
func helpStatementID(table, verb string) string {
	return table + "." + strings.ReplaceAll(verb, " ", "-")
}

// TestHelpJSONIsOneDocument: the command exists, exits 0 and prints the header.
func TestHelpJSONIsOneDocument(t *testing.T) {
	code, stdout, stderr := runHelpJSON(t)
	if code != ExitOK {
		t.Fatalf("hoarddb help --json: exit %d, want %d\nstdout: %s\nstderr: %s", code, ExitOK, stdout, stderr)
	}
	doc := decodeHelpCard(t, stdout)
	if doc.Tool != "hoarddb" {
		t.Errorf("header tool = %q, want %q", doc.Tool, "hoarddb")
	}
	if doc.Schema != 1 {
		t.Errorf("header schema = %d, want 1", doc.Schema)
	}
	if doc.Version != version.Version {
		t.Errorf("header version = %q, want the CLI's own build version %q", doc.Version, version.Version)
	}
	if got, want := len(doc.Statements), len(ringForms)+len(ringVerbs); got != want {
		t.Errorf("the card holds %d statements, want %d (every form and every store verb)", got, want)
	}
}

// TestHelpJSONNamesEveryStatementAndNothingElse is the completeness gate, in both
// directions: a statement the grammar accepts with no entry fails, and an entry
// that names no statement fails.
func TestHelpJSONNamesEveryStatementAndNothingElse(t *testing.T) {
	_, stdout, _ := runHelpJSON(t)
	doc := decodeHelpCard(t, stdout)

	type wanted struct{ syntax string }
	accepts := map[string]wanted{}
	for _, form := range ringForms {
		accepts[helpStatementID("form", form.Verb)] = wanted{form.Syntax()}
	}
	for _, verb := range ringVerbs {
		accepts[helpStatementID("store", verb.Name)] = wanted{ringStoreSyntax(verb)}
	}

	listed := map[string]bool{}
	for _, statement := range doc.Statements {
		if listed[statement.ID] {
			t.Errorf("%q is listed twice; an id identifies one statement", statement.ID)
		}
		listed[statement.ID] = true
		want, ok := accepts[statement.ID]
		if !ok {
			t.Errorf("the card lists %q, which names no form and no store verb; the grammar accepts: %s",
				statement.ID, strings.Join(sortedKeys(accepts), ", "))
			continue
		}
		if statement.Syntax != want.syntax {
			t.Errorf("%s: syntax %q, want the grammar's %q", statement.ID, statement.Syntax, want.syntax)
		}
	}
	for _, id := range sortedKeys(accepts) {
		if !listed[id] {
			t.Errorf("the grammar accepts %q and the card has no entry for it", id)
		}
	}
}

// TestHelpJSONIsSortedAndStable: two runs print the same bytes and the ids ascend,
// so a reader (or a diff) can rely on the order.
func TestHelpJSONIsSortedAndStable(t *testing.T) {
	_, first, _ := runHelpJSON(t)
	_, second, _ := runHelpJSON(t)
	if first != second {
		t.Fatalf("two runs printed different documents:\nfirst: %.300s\nsecond: %.300s", first, second)
	}
	doc := decodeHelpCard(t, first)
	previous := ""
	for _, statement := range doc.Statements {
		if statement.ID <= previous {
			t.Errorf("statements are not sorted by id: %q comes after %q", statement.ID, previous)
		}
		previous = statement.ID
	}
}

// TestHelpJSONKeepsTheGrammarFacts: group, examples, arguments and needs_database
// come from the tables, not from a second list.
func TestHelpJSONKeepsTheGrammarFacts(t *testing.T) {
	_, stdout, _ := runHelpJSON(t)
	doc := decodeHelpCard(t, stdout)
	byID := map[string]helpCardStatement{}
	for _, statement := range doc.Statements {
		byID[statement.ID] = statement
	}

	for _, form := range ringForms {
		id := helpStatementID("form", form.Verb)
		statement, ok := byID[id]
		if !ok {
			continue // the completeness test already named it
		}
		if statement.Verb != form.Verb {
			t.Errorf("%s: verb %q, want %q", id, statement.Verb, form.Verb)
		}
		if statement.Group != form.Group {
			t.Errorf("%s: group %q, want %q", id, statement.Group, form.Group)
		}
		if statement.NeedsDatabase != form.NeedsDB {
			t.Errorf("%s: needs_database %v, want %v", id, statement.NeedsDatabase, form.NeedsDB)
		}
		if len(statement.Examples) != len(form.Examples) {
			t.Errorf("%s: %d examples, want the help's %d", id, len(statement.Examples), len(form.Examples))
			continue
		}
		for i, example := range form.Examples {
			if statement.Examples[i] != example.Text {
				t.Errorf("%s: example %d is %q, want %q", id, i, statement.Examples[i], example.Text)
			}
		}
		want := wantHelpArguments(form.Pattern)
		if len(statement.Arguments) != len(want) {
			t.Errorf("%s: %d arguments, want the pattern's %d: %v", id, len(statement.Arguments), len(want), want)
			continue
		}
		for i, argument := range want {
			got := statement.Arguments[i]
			if got.Name != argument.Name || got.Show != argument.Show || got.Optional != argument.Optional {
				t.Errorf("%s: argument %d is %+v, want name %q show %q optional %v",
					id, i, got, argument.Name, argument.Show, argument.Optional)
			}
			if got.Kind == "" {
				t.Errorf("%s: argument %q has no kind", id, got.Name)
			}
			if strings.Join(got.Choices, ",") != strings.Join(argument.Choices, ",") {
				t.Errorf("%s: argument %q choices %v, want the grammar's %v", id, got.Name, got.Choices, argument.Choices)
			}
		}
	}

	for _, verb := range ringVerbs {
		id := helpStatementID("store", verb.Name)
		statement, ok := byID[id]
		if !ok {
			continue
		}
		if statement.Verb != verb.Name || statement.Group != "Store" || !statement.NeedsDatabase {
			t.Errorf("%s: verb %q group %q needs_database %v, want %q, Store and true",
				id, statement.Verb, statement.Group, statement.NeedsDatabase, verb.Name)
		}
		if len(statement.Examples) == 0 || statement.Examples[0] != verb.Example {
			t.Errorf("%s: examples %v, want the verb's own %q", id, statement.Examples, verb.Example)
		}
	}
}

// TestHelpJSONMarksTheUnavailableForms: a form the grammar marks unavailable says
// so, with the reason the help page gives, and no other statement does.
func TestHelpJSONMarksTheUnavailableForms(t *testing.T) {
	_, stdout, _ := runHelpJSON(t)
	doc := decodeHelpCard(t, stdout)

	unavailable := map[string]bool{}
	for _, form := range ringForms {
		if form.Unavailable {
			unavailable[helpStatementID("form", form.Verb)] = true
		}
	}
	seen := map[string]bool{}
	for _, statement := range doc.Statements {
		if statement.Unavailable == nil {
			if unavailable[statement.ID] {
				t.Errorf("%s: the grammar marks it unavailable and the card does not", statement.ID)
			}
			continue
		}
		seen[statement.ID] = true
		if !unavailable[statement.ID] {
			t.Errorf("%s: marked unavailable, but no form the grammar lists is", statement.ID)
		}
		if statement.Unavailable.Reason == "" {
			t.Errorf("%s: unavailable with no reason", statement.ID)
		}
	}
	for id := range unavailable {
		if !seen[id] {
			t.Errorf("%s: unavailable in the grammar, present in no card as unavailable", id)
		}
	}
}

// TestHelpJSONMarksTheStorePairingsTheWireRefuses: a store verb the ring wire
// cannot carry for some store types names those store words in the card, read
// from the verb table's own NotYet cell, so a store type the table gains cannot
// be missing from the card and a hand-written list cannot drift from it.
func TestHelpJSONMarksTheStorePairingsTheWireRefuses(t *testing.T) {
	_, stdout, _ := runHelpJSON(t)
	doc := decodeHelpCard(t, stdout)
	byID := map[string]helpCardStatement{}
	for _, statement := range doc.Statements {
		byID[statement.ID] = statement
	}

	for _, verb := range ringVerbs {
		statement, ok := byID[helpStatementID("store", verb.Name)]
		if !ok {
			continue // the completeness test already named it
		}
		if got, want := strings.Join(statement.UnavailableOn, ","), strings.Join(verb.NotYet, ","); got != want {
			t.Errorf("%s: unavailable_on is %v, want the verb table's NotYet %v",
				statement.ID, statement.UnavailableOn, verb.NotYet)
		}
	}

	// A form stands for no store type, so the field has no meaning on one and an
	// entry there would name a store the form never runs against.
	for _, statement := range doc.Statements {
		if len(statement.UnavailableOn) > 0 && !strings.HasPrefix(statement.ID, "store.") {
			t.Errorf("%s: unavailable_on is %v, and a form runs on no store type",
				statement.ID, statement.UnavailableOn)
		}
	}
}

// TestHelpJSONReportsAFailedWrite: a card that cannot be written is a failure
// with the fix on stderr, not a silent success. A closed pipe or a full disk is
// something the operator fixes by changing where the output goes, so the exit
// code says the command failed and the sentence says what to do.
func TestHelpJSONReportsAFailedWrite(t *testing.T) {
	var stderr bytes.Buffer
	code := runHelp([]string{"--json"}, failingWriter{}, &stderr)
	if code == ExitOK {
		t.Fatalf("help --json exited %d although the card could not be written", ExitOK)
	}
	if code == ExitUsage {
		t.Errorf("help --json exited %d (usage) for an output failure; the flags were right and the command has to be run again", ExitUsage)
	}
	if got := stderr.String(); !strings.Contains(got, "help:") || !strings.Contains(got, "help.json") {
		t.Errorf("stderr is %q, want the failure and the command to fix it ('help.json')", got)
	}
}

// TestHelpJSONMatchesTheGolden pins the whole document. A rewrite is deliberate:
// HOARDDB_UPDATE_GOLDENS=1, the same switch the REPL goldens use, and the diff of
// testdata/help-card.json shows every change to it.
func TestHelpJSONMatchesTheGolden(t *testing.T) {
	_, stdout, _ := runHelpJSON(t)
	// The build's version differs between builds and goldens; the same substitution
	// the REPL goldens make keeps the document itself compared byte for byte.
	got := strings.ReplaceAll(stdout, `"version": "`+version.Version+`"`, `"version": "<VERSION>"`)

	path := helpCardGoldenPath
	if os.Getenv(goldenUpdateEnv) == "1" {
		if err := os.WriteFile(path, []byte(got), 0o644); err != nil {
			t.Fatalf("rewriting %s: %v", path, err)
		}
	}
	want, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading the golden %s: %v (rewrite it with %s=1 go test -run %s ./cli/)",
			path, err, goldenUpdateEnv, t.Name())
	}
	if got != string(want) {
		t.Errorf("help --json does not match %s.\nfirst difference:\n%s",
			path, firstDifference(string(want), got))
	}
}

// TestHelpVerbPrintsTheQuickStart: `hoarddb help` with no flag is the page a REPL
// 'help' prints, so the two cannot drift.
func TestHelpVerbPrintsTheQuickStart(t *testing.T) {
	code, stdout, stderr := captureProcessStreams(t, func() int {
		return RunMain(Invocation{Args: []string{"help"}, Stdin: strings.NewReader(""),
			Stdout: os.Stdout, Stderr: os.Stderr, Getenv: func(string) string { return "" }})
	})
	if code != ExitOK {
		t.Fatalf("hoarddb help: exit %d, want %d\nstderr: %s", code, ExitOK, stderr)
	}
	if stdout != Help() {
		t.Errorf("hoarddb help printed %d bytes; the REPL's 'help' prints %d", len(stdout), len(Help()))
	}
}

// wantHelpArguments is the card's argument list, read from a form's pattern: one
// entry per typed argument and per flag, in the order the parser matches them, and
// optional when the pattern puts it inside brackets.
func wantHelpArguments(pattern []ringElem) []helpCardArgument {
	var out []helpCardArgument
	var walk func(elems []ringElem, optional bool)
	walk = func(elems []ringElem, optional bool) {
		for _, element := range elems {
			switch element.kind {
			case elemArg:
				out = append(out, helpCardArgument{Name: element.name, Show: element.show,
					Optional: optional, Choices: element.choices})
			case elemFlag:
				out = append(out, helpCardArgument{Name: element.name, Show: element.text, Optional: optional})
			case elemOpt:
				walk(element.opt, true)
			}
		}
	}
	walk(pattern, false)
	return out
}
