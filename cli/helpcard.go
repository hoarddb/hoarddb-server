package cli

import (
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"slices"
	"strings"

	"github.com/hoarddb/hoarddb-server/version"
)

// The machine-readable help card: `hoarddb help --json` prints one JSON document
// describing every statement the ring grammar accepts. It is walked from ringForms
// and ringVerbs, exactly as 'help' is, so a statement cannot be in one and not the
// other; website/scripts/prepare-ai.py reads it to generate the site's /llms.txt.

// helpCardSchema is the shape's version. It changes only when a reader of the
// document has to change with it.
const helpCardSchema = 1

// helpUnavailableReason is what a statement the ring wire cannot run says about
// itself. It is the sentence 'help <word>' prints (ringhelppages.go:helpForms), so
// the card and the page cannot word the same fact differently.
const helpUnavailableReason = "Not available yet."

// helpCard is the document: a header, then every statement, sorted by id.
type helpCard struct {
	Tool       string          `json:"tool"`
	Version    string          `json:"version"`
	Schema     int             `json:"schema"`
	Statements []helpStatement `json:"statements"`
}

// helpStatement is one row of the grammar: a form, or one store verb.
type helpStatement struct {
	// ID is stable across releases: the table's name, then the verb with its
	// spaces turned into hyphens ('form.create-bucket', 'store.push').
	ID string `json:"id"`
	// Verb is the statement's verb as typed, which is the row's name in its table.
	Verb string `json:"verb"`
	// Group is the heading 'help all' lists it under; store verbs are 'Store'.
	Group string `json:"group"`
	// Syntax is the line 'help' prints, rendered from the same pattern the parser matches.
	Syntax string `json:"syntax"`
	// Arguments are the pattern's typed arguments in the order the parser reads
	// them; an argument inside an option is optional.
	Arguments []helpArgument `json:"arguments"`
	// Examples are the help page's runnable statements, the headline first.
	Examples []string `json:"examples"`
	// NeedsDatabase is true when the statement runs against a database the line
	// may leave out because 'use <db>' selected one.
	NeedsDatabase bool `json:"needs_database"`
	// Unavailable is set only for a form that parses but the ring wire cannot run.
	Unavailable *helpUnavailable `json:"unavailable,omitempty"`
	// UnavailableOn names the store types the ring wire cannot carry this verb
	// for, read from the verb table's NotYet cell, so the card marks exactly the
	// pairings ringUnwiredStoreVerb refuses. It is empty for a form, which runs
	// against a database and never against one store type.
	UnavailableOn []string `json:"unavailable_on,omitempty"`
}

// helpArgument is one thing the statement takes: a typed argument, or a flag.
type helpArgument struct {
	// Name is the grammar's name for it, which is the key its value is read under.
	Name string `json:"name"`
	// Kind is how its tokens are read. Flags are the kind 'flag'.
	Kind string `json:"kind"`
	// Show is how the syntax line prints it.
	Show string `json:"show"`
	// Optional is true when the pattern puts it inside brackets.
	Optional bool `json:"optional"`
	// Choices is the fixed word set of a choice argument, empty for every other kind.
	Choices []string `json:"choices,omitempty"`
}

// helpUnavailable is why a statement the grammar lists cannot run.
type helpUnavailable struct {
	Reason string `json:"reason"`
}

// helpArgKindNames names each argument kind for a reader of the card. The words are
// the kinds' own (ringArgKind, ringgrammar.go), so a reader can map one back to the
// parser; a kind with no name here reaches the card as an empty string, which
// TestHelpJSONKeepsTheGrammarFacts refuses.
var helpArgKindNames = map[ringArgKind]string{
	kNewName:         "new_name",
	kDatabase:        "database",
	kBucket:          "bucket",
	kStoreField:      "store_field",
	kNewNode:         "new_node",
	kMember:          "member",
	kInt:             "integer",
	kSlot:            "slot",
	kHex:             "hex",
	kQuotedID:        "quoted_id",
	kAnyID:           "document_id",
	kAddr:            "address",
	kChoice:          "choice",
	kFields:          "field_declarations",
	kChanges:         "field_changes",
	kDatabaseOptions: "database_options",
	kDoc:             "document",
	kValues:          "values",
	kTopic:           "topic",
	kUser:            "user",
	kRoleSpec:        "role",
	kRoles:           "roles",
	kKeyID:           "key_id",
}

// helpCardID is a statement's id: the table it comes from, then its verb with the
// spaces turned into hyphens. list, count and get are a form and a store verb both,
// which is why the table is part of the id.
func helpCardID(table, verb string) string {
	return table + "." + strings.ReplaceAll(verb, " ", "-")
}

// helpCardDocument builds the document. Every field is read from the grammar tables;
// the only thing this file supplies is the wording of the ids and the kind names.
//
// It is unexported while nothing outside this package reads it: `hoarddb help --json`
// is the surface, and a tool takes the JSON, so there is no second caller to keep
// in step with the document's shape.
func helpCardDocument() helpCard {
	card := helpCard{
		Tool:       "hoarddb",
		Version:    version.Version,
		Schema:     helpCardSchema,
		Statements: make([]helpStatement, 0, len(ringForms)+len(ringVerbs)),
	}
	for _, form := range ringForms {
		statement := helpStatement{
			ID:            helpCardID("form", form.Verb),
			Verb:          form.Verb,
			Group:         form.Group,
			Syntax:        form.Syntax(),
			Arguments:     helpArgumentsOf(form.Pattern),
			Examples:      make([]string, len(form.Examples)),
			NeedsDatabase: form.NeedsDB,
		}
		for i, example := range form.Examples {
			statement.Examples[i] = example.Text
		}
		if form.Unavailable {
			statement.Unavailable = &helpUnavailable{Reason: helpUnavailableReason}
		}
		card.Statements = append(card.Statements, statement)
	}
	for _, verb := range ringVerbs {
		// A store verb is typed after a document and a store field, so it always
		// runs against a database; its own table has no NeedsDB to read.
		card.Statements = append(card.Statements, helpStatement{
			ID:            helpCardID("store", verb.Name),
			Verb:          verb.Name,
			Group:         "Store",
			Syntax:        ringStoreSyntax(verb),
			Arguments:     helpArgumentsOf(nil),
			Examples:      []string{verb.Example},
			NeedsDatabase: true,
			UnavailableOn: verb.NotYet,
		})
	}
	slices.SortFunc(card.Statements, func(a, b helpStatement) int { return strings.Compare(a.ID, b.ID) })
	return card
}

// helpArgumentsOf walks a pattern and lists its typed arguments and flags in order.
func helpArgumentsOf(pattern []ringElem) []helpArgument {
	arguments := make([]helpArgument, 0, len(pattern))
	var walk func(elems []ringElem, optional bool)
	walk = func(elems []ringElem, optional bool) {
		for _, element := range elems {
			switch element.kind {
			case elemArg:
				arguments = append(arguments, helpArgument{Name: element.name,
					Kind: helpArgKindNames[element.arg], Show: element.show,
					Optional: optional, Choices: element.choices})
			case elemFlag:
				arguments = append(arguments, helpArgument{Name: element.name,
					Kind: "flag", Show: element.text, Optional: optional})
			case elemOpt:
				walk(element.opt, true)
			}
		}
	}
	walk(pattern, false)
	return arguments
}

// helpCardJSON renders the card as the one document the command prints, indented
// two spaces and sorted, so two builds differ only where the grammar does. HTML
// escaping is off: a syntax line holds <name> and {…}, and \u003cname\u003e is
// unreadable in the card a person opens.
func helpCardJSON() ([]byte, error) {
	var document bytes.Buffer
	encoder := json.NewEncoder(&document)
	encoder.SetEscapeHTML(false)
	encoder.SetIndent("", "  ")
	if err := encoder.Encode(helpCardDocument()); err != nil {
		return nil, fmt.Errorf("rendering the help card: %w", err)
	}
	return document.Bytes(), nil
}

// helpUsageText is `hoarddb help -h`, written like the other verbs' usage.
const helpUsageText = `Usage: hoarddb help [--json]

Prints the Quick Start: the statements of a first session, in the order a session
types them. The same page a REPL 'help' prints.

--json prints the machine-readable card instead: one JSON document holding every
statement the CLI accepts, with its syntax, its typed arguments, the choices a
choice argument takes, its examples and its group. Tools read it to list the
commands; it is the source of the website's /llms.txt.

Examples:
  hoarddb help
  hoarddb help --json > help.json
  hoarddb help --json | python3 -m json.tool | less
  echo 'help create bucket' | hoarddb -insecure    one statement, with its examples

Flags:
`

// helpCommandVerb implements 'hoarddb help'.
func helpCommandVerb(inv Invocation, args []string) int { return runHelp(args, inv.Stdout, inv.Stderr) }

// runHelp is helpCommandVerb with its streams passed in, as the other verbs do, so
// the card can be checked without a process.
func runHelp(args []string, stdout, stderr io.Writer) int {
	var usage strings.Builder
	fs := flag.NewFlagSet("hoarddb help", flag.ContinueOnError)
	fs.SetOutput(&usage)
	asJSON := fs.Bool("json", false, "print the machine-readable card (one JSON document) and exit")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			_, _ = io.WriteString(stdout, helpUsageText)
			fs.SetOutput(stdout)
			printFlagDefaults(fs)
			return ExitOK
		}
		_, _ = fmt.Fprintf(stderr, "help: %s. Run 'hoarddb help --help' for the flags and examples.\n", firstLine(usage.String(), err))
		return ExitUsage
	}
	if fs.NArg() > 0 {
		_, _ = fmt.Fprintf(stderr, "help takes no argument, and %q is not a flag. Run 'hoarddb help' for the Quick Start "+
			"and 'hoarddb help --json' for the machine-readable card; one statement's own page is 'help %s' inside a session.\n",
			fs.Arg(0), fs.Arg(0))
		return ExitUsage
	}
	if *asJSON {
		document, err := helpCardJSON()
		if err != nil {
			_, _ = fmt.Fprintf(stderr, "help: %s. Run 'hoarddb help' for the Quick Start, which needs no encoding.\n", err)
			return ExitRefused
		}
		if _, err := stdout.Write(document); err != nil {
			// The command's whole output is this one document, so a closed pipe or
			// a full disk is the command failing. Nothing reached a server, and a
			// client-side failure is ExitRefused everywhere else in this binary
			// (ringexec.go:ringFailure); running it again is safe either way,
			// because help writes nothing.
			_, _ = fmt.Fprintf(stderr, "help: cannot write the card: %v. Write it to a file you can write instead: 'hoarddb help --json > help.json'.\n", err)
			return ExitRefused
		}
		return ExitOK
	}
	_, _ = io.WriteString(stdout, Help())
	return ExitOK
}
