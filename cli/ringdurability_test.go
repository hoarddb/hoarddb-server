package cli

import (
	"errors"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/internal/repofile"
)

// TestDurabilityOptionParsesAndCompletes is T21a: the durability option of create database and
// alter database parses (R8's texts for a word that is no mode and for an unknown key), completion
// offers it, the ring help page and the user's HQL spec list it.
// Against: an option that is an unknown key, a completion list without the word.
func TestDurabilityOptionParsesAndCompletes(t *testing.T) {
	st, err := Parse("create database app { replication_factor: 1, durability: buffered }", "")
	if err != nil {
		t.Fatalf("a buffered create does not parse: %v", err)
	}
	if mode, ok := st.Arg("durability"); !ok || mode.Text != "buffered" {
		t.Errorf("durability parsed to %+v", st.Args)
	}
	for _, line := range []string{"create database app { durability: durable }", "alter database app { durability: durable }"} {
		if _, err := Parse(line, ""); err != nil {
			t.Errorf("Parse(%q): %v", line, err)
		}
	}
	refused := map[string]string{
		"create database app { durability: lazy }":                          `durability "lazy" is not a mode. Use durability: durable or durability: buffered`,
		"create database app { size: 3 }":                                   `database option "size" is not one of replication_factor, storage, durability. Write { replication_factor: <n>, storage: disk }`,
		"create database app { durability: durable, durability: buffered }": `database option "durability" is given twice. Give each once`,
	}
	for line, want := range refused {
		if _, err := Parse(line, ""); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("Parse(%q) error = %v, want text %q", line, err, want)
		}
	}

	offered := false
	for _, word := range Completions("create database app { ", "") {
		offered = offered || word == "durability"
	}
	if !offered {
		t.Error("completion after the opening brace does not offer durability")
	}
	help, err := HelpFor("create database")
	if err != nil || !strings.Contains(help, "durability") {
		t.Errorf("the help page of create database does not list durability: %v", err)
	}
	spec := repofile.Read(t, "docs/user/hql-spec.md")
	if !strings.Contains(string(spec), "durability: buffered") {
		t.Errorf("docs/user/hql-spec.md does not list durability: buffered (%v)", err)
	}
}

// TestDurabilityStatementsPrint is T21b: the create, alter and describe lines of a buffered
// database, run through the stub API, and the refusals a statement can make before it is sent.
// Against: statements that are refused as not sent, a buffered create sent as a durable one, an
// alter that sends a replication factor, and a describe with no durability row.
func TestDurabilityStatementsPrint(t *testing.T) {
	session, fake := u52Session()
	printed, err := u52Run(session, "create database app { replication_factor: 1, durability: buffered }")
	if err != nil {
		t.Fatal(err)
	}
	u52Want(t, printed,
		"OK  created database app (replication factor 1, durability: buffered)",
		"Writes are answered before they reach disk: a crash can lose up to about 1 s of them. When the load is done run 'alter database app { durability: durable }'",
		"Next: use app",
		"Then: create bucket <name> { Name string, Purchases fifoStore }   (declare every field)")
	if fake.durabilities["app"] != "buffered" {
		t.Fatalf("durabilities = %v, want app buffered", fake.durabilities)
	}

	printed, err = u52Run(session, "describe database app")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(printed, "Durability") || !strings.Contains(printed, "buffered (a crash can lose up to about 1 s of answered writes)") {
		t.Fatalf("describe of a buffered database:\n%s", printed)
	}

	printed, err = u52Run(session, "alter database app { durability: durable }")
	if err != nil {
		t.Fatal(err)
	}
	u52Want(t, printed, "OK  database app is durable: writes answered while it was buffered are on disk on 3 nodes, and every later write is on disk before it is answered")
	printed, err = u52Run(session, "describe database app")
	if err != nil || !strings.Contains(printed, "durable") || strings.Contains(printed, "buffered") {
		t.Fatalf("describe of a durable database: %v\n%s", err, printed)
	}

	for statement, want := range map[string][]string{
		"alter database app { durability: buffered }":                       {`Database "app" keeps every acknowledged write durable`, "create database <name> { replication_factor: 1, durability: buffered }"},
		"alter database app { replication_factor: 2, durability: durable }": {`this alter sets both replication_factor and durability`, "alter database app { durability: durable }"},
	} {
		before := len(fake.calls)
		_, err := u52Run(session, statement)
		var failed *RingError
		if !errors.As(err, &failed) || failed.Exit != ExitRefused {
			t.Fatalf("%s: %v, want a refusal", statement, err)
		}
		for _, text := range want {
			if !strings.Contains(failed.Message, text) {
				t.Errorf("%s: refusal %q lacks %q", statement, failed.Message, text)
			}
		}
		if len(fake.calls) != before {
			t.Errorf("%s: the API was called: %v", statement, fake.calls[before:])
		}
	}
}

// TestDescribeNeverClaimsDurableForAWordItDoesNotKnow is F7: an empty word is durable, the two
// known words print their lines, and any other word is printed as the server sent it.
// Against: a describe that prints durable for a mode this build has never heard of.
func TestDescribeNeverClaimsDurableForAWordItDoesNotKnow(t *testing.T) {
	session, fake := u52Session()
	if _, err := u52Run(session, "create database app"); err != nil {
		t.Fatal(err)
	}
	fake.durabilities["app"] = "lazy"
	printed, err := u52Run(session, "describe database app")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(printed, "Durability:         lazy") || strings.Contains(printed, "durable") {
		t.Fatalf("describe of an unknown mode:\n%s", printed)
	}
}

// TestBufferedCreatePrintsWhatTheServerAnswered is F8: the create line states the durability the
// server returned, and the warning about answered writes is printed only for a buffered answer.
// Against: a line that says buffered whatever the server did.
func TestBufferedCreatePrintsWhatTheServerAnswered(t *testing.T) {
	session, fake := u52Session()
	fake.createBufferedAnswers = "durable"
	printed, err := u52Run(session, "create database app { replication_factor: 1, durability: buffered }")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(printed, "(replication factor 1, durability: durable)") || strings.Contains(printed, "Writes are answered before") {
		t.Fatalf("a create the server answered durable:\n%s", printed)
	}
}
