package cli

import (
	"reflect"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/server"
	"github.com/hoarddb/hoarddb-server/transport"
)

// TestCLIDeclarationUsesServerValidator is spec T-11, the CLI half: the CLI
// refuses what the server refuses, with the server's words, before sending,
// because it calls the server's validator.
func TestCLIDeclarationUsesServerValidator(t *testing.T) {
	names := []string{"badger", "segments", "blobs", "indexes", "type", "indices", "acknowledge", "replication_factor", "_id_", "$where", "Comments"}
	for _, name := range names {
		cmd, err := ParseCommand("create bucket Post { " + name + " fifoStore }")
		if err != nil {
			t.Fatalf("parsing the create for %q: %v", name, err)
		}
		_, cliErr := parseBucketSchema(cmd, "app")
		serverErr := server.ValidateStoreDeclarations(server.StoreValidation{Database: "app", Bucket: "Post", BucketType: server.BucketTypeHash,
			Added: []server.StoreDeclaration{{Name: name, Engine: "fifoStore"}}})
		switch {
		case serverErr == nil && cliErr != nil:
			t.Errorf("the CLI refuses %q, which the server accepts: %v", name, cliErr)
		case serverErr != nil && (cliErr == nil || cliErr.Error() != serverErr.Error()):
			t.Errorf("the server refuses %q with %q; the CLI answers %v", name, serverErr, cliErr)
		}
	}
}

func TestDeclarationGrammar(t *testing.T) {
	cases := []struct {
		body     string
		options  map[string]interface{}
		stores   []server.StoreDeclaration
		scalars  []string
		uniques  []string
		removals []string
	}{
		{body: `{ type: hash, indices: ["Email"] }`, options: map[string]interface{}{"type": "hash", "indices": []interface{}{"Email"}}},
		{body: `{ type fifo }`, options: map[string]interface{}{"type": "fifo"}},
		{body: `{ Comments fifoStore, Photos blobStore }`, options: map[string]interface{}{},
			stores: []server.StoreDeclaration{{Name: "Comments", Engine: "fifoStore"}, {Name: "Photos", Engine: "blobStore"}}},
		{body: `{ Comments fifoStore { Author string, Flags fifoStore } }`, options: map[string]interface{}{},
			stores: []server.StoreDeclaration{{Name: "Comments", Engine: "fifoStore", Fields: []server.StoreDeclaration{{Name: "Flags", Engine: "fifoStore"}}}}},
		{body: `{ _id_ uuid auto, Caption string, Email string unique, Comments fifoStore, type: btree }`, options: map[string]interface{}{"type": "btree"},
			stores: []server.StoreDeclaration{{Name: "Comments", Engine: "fifoStore"}}, scalars: []string{"_id_ uuid auto", "Caption string"}, uniques: []string{"Email"}},
		{body: `{ Comments drop, Tags: null }`, options: map[string]interface{}{}, removals: []string{"Comments drop", "Tags: null"}},
	}
	for _, c := range cases {
		got, err := parseDeclarationBody(c.body)
		if err != nil {
			t.Errorf("%s: %v", c.body, err)
			continue
		}
		if !reflect.DeepEqual(got.options, c.options) || !reflect.DeepEqual(got.stores, c.stores) ||
			!reflect.DeepEqual(got.scalars, c.scalars) || !reflect.DeepEqual(got.uniques, c.uniques) || !reflect.DeepEqual(got.removals, c.removals) {
			t.Errorf("%s parsed as options %v, stores %+v, scalars %q, uniques %q, removals %q; want %v, %+v, %q, %q, %q",
				c.body, got.options, got.stores, got.scalars, got.uniques, got.removals, c.options, c.stores, c.scalars, c.uniques, c.removals)
		}
	}
	for _, garbage := range []string{`{ Comments fifostuff }`, `{ Comments }`, `{ Caption string { x fifoStore } }`} {
		if _, err := parseDeclarationBody(garbage); err == nil || !strings.Contains(err.Error(), `"`) {
			t.Errorf("%s parsed without an error quoting the entry: %v", garbage, err)
		}
	}
	// `type` is an option keyword, never a field name: a store named type
	// is refused by the validator the create path calls.
	cmd, _ := ParseCommand("create bucket Post { type fifoStore }")
	if _, err := parseBucketSchema(cmd, "app"); err == nil || !strings.Contains(err.Error(), `"type" is reserved`) {
		t.Fatalf("a store field named type = %v; want the reserved-name refusal", err)
	}
}

func TestFieldAddressGrammar(t *testing.T) {
	cmd, err := ParseCommand(`db.Post["p1"].Comments.push({Author: "ada"})`)
	if err != nil || cmd.Bucket != "Post" || cmd.DocKey != "p1" || cmd.Field != "Comments" || cmd.Method != "push" || cmd.Path != nil || len(cmd.Args) != 1 {
		t.Fatalf("the L2 address parsed as %+v, %v", cmd, err)
	}
	cmd, err = ParseCommand(`db.Post["p1"].Comments[3].Flags.pop()`)
	if err != nil || cmd.DocKey != "p1" || cmd.Field != "Flags" || !reflect.DeepEqual(cmd.Path, []interface{}{"Comments", int64(3)}) || cmd.Method != "pop" {
		t.Fatalf("the L3 address parsed as %+v, %v", cmd, err)
	}
	cmd, err = ParseCommand(`db.Post['p 1'].Tags.put("go", {w: 1})`)
	if err != nil || cmd.DocKey != "p 1" || cmd.Field != "Tags" || cmd.Method != "put" || len(cmd.Args) != 2 {
		t.Fatalf("a single-quoted key parsed as %+v, %v", cmd, err)
	}
	// A dotted name with no bracket keeps its meaning: one flat bucket.
	cmd, err = ParseCommand(`db.Post.Comments.push({Author: "ada"})`)
	if err != nil || cmd.Bucket != "Post.Comments" || cmd.DocKey != "" || cmd.Method != "push" {
		t.Fatalf("the flat dotted bucket parsed as %+v, %v", cmd, err)
	}
	for _, bad := range []string{`db.Post[p1].Comments.push({})`, `db.Post["p1"]Comments.push({})`, `db.Post["p1"].Comments`} {
		if _, err := ParseCommand(bad); err == nil {
			t.Errorf("%s parsed without an error", bad)
		}
	}
}

// TestHelpNeverAdvertisesARefusedSpelling is the fifth instance of one class:
// the help printed `db.<bucket>.peek(N)` in three places while the bucket verb
// refused that exact argument out loud. A developer copying the help got an
// error; a developer who had been refused once had no reason to doubt the
// help. The two must agree.
//
// Each verb the help names is checked against the refusal it produces, so a
// future verb cannot be documented and unimplemented in the same breath.
func TestHelpNeverAdvertisesARefusedSpelling(t *testing.T) {
	for _, topic := range []string{"", "fifo", "lifo", "fields"} {
		var out strings.Builder
		h := &CommandHandler{terminal: &out}
		if topic == "" {
			h.handleHelp()
		} else {
			requireHelpTopic(t, h, topic)
		}
		text := out.String()
		for _, line := range strings.Split(text, "\n") {
			// Only a line that offers peek(N) as a command counts. A line
			// that says there is no peek(N) is the help telling the truth.
			if !strings.Contains(line, "db.<") || !strings.Contains(line, ".peek(N)") {
				continue
			}
			t.Errorf("help %q advertises %q, which the CLI refuses: %s",
				topic, "peek(N)", strings.TrimSpace(line))
		}
	}
}

// TestHelpDocumentsTheBucketWayToTakeN is the seam behind this one: list() is a
// store-field verb, so a developer who read `db.Post["p1"].Comments.list({limit:
// N})` reasonably tried `db.<bucket>.list({limit: N})` and was refused with
// "unknown bucket method". The bucket's equivalent is find({}, {limit: N}),
// which works on every bucket type except blob — and which the help did not
// print anywhere: only the {skip} page was documented.
func TestHelpDocumentsTheBucketWayToTakeN(t *testing.T) {
	var out strings.Builder
	NewCommandHandler(&out, false).handleHelp()
	help := out.String()

	if !strings.Contains(help, "find({}, {limit: N})") {
		t.Errorf("the help never shows find({}, {limit: N}), the bucket way to take N:\n%s", help)
	}
	// And the two must be distinguished, or the next reader repeats the trip.
	if !strings.Contains(help, "list({limit: N})") {
		t.Error("the help does not name list({limit: N}) to contrast it with")
	}

	cmd, err := ParseCommand("db.Users.find({}, {limit: 10})")
	if err != nil {
		t.Fatalf("find({}, {limit: 10}) does not parse: %v", err)
	}
	if cmd.Method != "find" || len(cmd.Args) != 2 {
		t.Fatalf("find({}, {limit: 10}) parsed as method=%q args=%v, want find with the filter and the options", cmd.Method, cmd.Args)
	}
}

// TestHelpDocumentsTheNestedStoreForm is the sixth instance of one class: the
// main help documented only db.<bucket>.<verb>, so the store form — the whole
// idea of the database — appeared only under `help fields`, which a developer
// has to already know about. A bucket can carry a store per document, and the
// main help did not say so.
//
// The examples in the new section are parsed here rather than trusted. Every
// `db.<bucket>["<key>"].<field>.<verb>` line the help prints must parse to a
// real store-field verb: that is the check that would have caught this help
// lying, and the next one.
func TestHelpDocumentsTheNestedStoreForm(t *testing.T) {
	var out strings.Builder
	NewCommandHandler(&out, false).handleHelp()
	help := out.String()

	// The shape, and one example of it.
	if !strings.Contains(help, `db.<bucket>["<key>"].<field>`) {
		t.Errorf("the main help never shows the store-field shape db.<bucket>[\"<key>\"].<field>.<verb>():\n%s", help)
	}

	// Every nested example the help prints must parse, and must address a
	// store field — a plain bucket verb in this shape would parse and mean
	// something else, which is exactly how help text misleads.
	checked := 0
	for _, line := range strings.Split(help, "\n") {
		line = strings.TrimSpace(line)
		// A transcript line carries the prompt; the example is what follows it.
		if _, after, hadPrompt := strings.Cut(line, "> "); hadPrompt {
			line = strings.TrimSpace(after)
		}
		if !strings.HasPrefix(line, "db.Post[") {
			continue
		}
		example, _, _ := strings.Cut(line, "  ") // cut the trailing comment
		example = strings.TrimSpace(example)
		if example == "" || strings.ContainsAny(example, "<>") {
			continue // the shape placeholder itself, not a runnable example
		}
		cmd, err := ParseCommand(example)
		if err != nil {
			t.Errorf("the help prints %q, which does not parse: %v", example, err)
			continue
		}
		if cmd.DocKey == "" || cmd.Field == "" {
			t.Errorf("the help prints %q, which does not address a store field (DocKey=%q Field=%q)",
				example, cmd.DocKey, cmd.Field)
			continue
		}
		checked++
	}
	if checked == 0 {
		t.Error("the help's store-field section has no runnable example to check")
	}
}

// TestFieldVerbsSendNoBucketStatsFrames: BUG-0520. A field put whose element
// has a data key, and a field push with a fractional priority, look up the
// field's engine. They asked BUCKET_STATS, which counts every element of every
// store; for a top-level field the engine is in BUCKET_INFO, which counts none.
func TestFieldVerbsSendNoBucketStatsFrames(t *testing.T) {
	stub, c, _ := newDeclarationStub(t, declarationScript(declaredBucket{
		bucketType: server.BucketTypeHash,
		stores: []server.StoreStats{
			{Name: "Photos", Engine: "blob", Elements: 60000},
			{Name: "Jobs", Engine: "heap", Elements: 60000},
			{Name: "Notes", Engine: "fifo", Elements: 60000},
		},
	}))
	statements := []struct {
		statement string
		wantError bool
	}{
		{`db.Users["u1"].Photos.put("a", {data: "x"})`, false},
		{`db.Users["u1"].Notes.put("a", {data: "x"})`, false},
		{`db.Users["u1"].Jobs.push({priority: 1.5, n: 1})`, true},
		{`db.Users["u1"].Notes.push({priority: 1.5, n: 1})`, false},
	}
	for range 5 {
		for _, row := range statements {
			err := c.handle(row.statement)
			if (err != nil) != row.wantError {
				t.Fatalf("%s returned %v, want an error: %v", row.statement, err, row.wantError)
			}
		}
	}
	if got := stub.sent(transport.OpBucketStats); got != 0 {
		t.Errorf("20 field statements sent %d BUCKET_STATS frames, want 0", got)
	}
	// Each of the four statements looks the engine up once per round, fresh:
	// 5 rounds x 4 lookups.
	if got := stub.sent(transport.OpBucketInfo); got != 20 {
		t.Errorf("20 field statements sent %d BUCKET_INFO frames, want 20: one fresh answer per lookup", got)
	}
}
