package cli

import (
	"bytes"
	"encoding/json"
	"io"
	"math/rand"
	"os"
	"slices"
	"strings"
	"testing"
)

// planFor runs the whole pure pipeline over one model with no answers.
func planFor(t *testing.T, model *PlanModel, answers planAnswers) Plan {
	t.Helper()
	th := DefaultPlanThresholds()
	signals := detectAll(model, th)
	kinds := placeKinds(model, signals, answers)
	return buildPlan(model, signals, kinds, buildScorecard(model, signals, th), th)
}

func checkGolden(t *testing.T, path string, got []byte) {
	t.Helper()
	if os.Getenv("PLAN_UPDATE_GOLDEN") != "" {
		if err := os.WriteFile(path, got, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	want, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read golden: %v (set PLAN_UPDATE_GOLDEN=1 to write it)", err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("output differs from %s; rerun with PLAN_UPDATE_GOLDEN=1 and read the diff.\ngot:\n%s", path, got)
	}
}

// TestPlanBlogExampleMatchesGolden: the blog plan, as the user page quotes it.
func TestPlanBlogExampleMatchesGolden(t *testing.T) {
	plan := planFor(t, blogWithTrace(t, true), nil)
	checkGolden(t, "testdata/plan/blog.plan.golden", []byte(renderMarkdown(plan)))
	data, err := renderJSON(plan)
	if err != nil {
		t.Fatal(err)
	}
	checkGolden(t, "testdata/plan/blog.plan.json.golden", data)
}

// TestPlanNextStepPrintsACommandRingIngestAccepts: a developer pastes the command the
// plan closes with, so it must pass the argument parser ring ingest itself uses.
func TestPlanNextStepPrintsACommandRingIngestAccepts(t *testing.T) {
	plan := planFor(t, blogWithTrace(t, true), nil)
	text := renderMarkdown(plan)
	_, next, found := strings.Cut(text, "## Next\n")
	if !found {
		t.Fatalf("the plan has no Next list:\n%s", text)
	}
	var command string
	for _, line := range strings.Split(next, "\n") {
		if strings.HasPrefix(line, "   - `hoarddb ingest ") {
			command = strings.Trim(strings.TrimPrefix(line, "   - "), "`")
			break
		}
	}
	if command == "" {
		t.Fatalf("the Next list prints no ingest command:\n%s", next)
	}
	arguments, _ := strings.CutPrefix(command, "hoarddb ingest ")
	parsed, err := parseRingIngestArgs(splitCommand(arguments), ringIngestEnv{stdout: io.Discard, stderr: io.Discard})
	if err != nil {
		t.Fatalf("%q is not a command ring ingest accepts: %v", command, err)
	}
	if want := plan.Database + "."; !strings.HasPrefix(parsed.into, want) {
		t.Fatalf("%q parsed --into as %q, want a bucket of %s", command, parsed.into, plan.Database)
	}
}

// TestPlanNamesTheDatabaseItPlanned: the closing commands must name the database
// the model planned, not a hardcoded app, or a --from reader creates a second
// database and a model file's reader loads into the wrong one.
func TestPlanNamesTheDatabaseItPlanned(t *testing.T) {
	plan := planFor(t, loadBlogModel(t), nil)
	if plan.Database != "blog" {
		t.Fatalf("plan database %q, want blog from the model's app", plan.Database)
	}
	text := renderMarkdown(plan)
	for _, want := range []string{"`create database blog`", "`use blog`", "--into blog.User`"} {
		if !strings.Contains(text, want) {
			t.Errorf("the plan does not print %q:\n%s", want, text)
		}
	}
	if strings.Contains(text, "create database app") || strings.Contains(text, "--into app.") {
		t.Fatalf("the plan still names app:\n%s", text)
	}
	if encoded := mustJSON(t, plan); !strings.Contains(encoded, `"database": "blog"`) {
		t.Fatalf("the JSON does not name the database it planned:\n%s", encoded)
	}

	nameless := loadBlogModel(t)
	nameless.App = ""
	if got := planFor(t, nameless, nil).Database; got != "app" {
		t.Fatalf("a model with no app plans into %q, want app", got)
	}
}

// TestPlanRenamesADigitLeadingKindOnce: a kind name that starts with a digit gets
// one bucket name in the heading, the create statement and the ingest line, and
// the rename is marked the way a renamed field is, or the load command targets a
// bucket nothing creates.
func TestPlanRenamesADigitLeadingKindOnce(t *testing.T) {
	model := &PlanModel{Version: PlanModelVersion, Source: "hand", Kinds: []ModelKind{{
		Name:   "2024events",
		Files:  []string{"2024events.bson"},
		Fields: []ModelField{{Name: "_id", Type: "string"}, {Name: "name", Type: "string"}},
	}}}
	plan := planFor(t, model, nil)
	if len(plan.Kinds) != 1 || len(plan.HQL) != 1 {
		t.Fatalf("kinds %d, statements %d; want one of each", len(plan.Kinds), len(plan.HQL))
	}
	bucket := plan.Kinds[0].Name
	if !strings.HasPrefix(bucket, "F") {
		t.Fatalf("bucket %q is not the safe name of 2024events", bucket)
	}
	statement := plan.HQL[0]
	if want := "create bucket " + bucket + " { name string }"; statement.Text != want {
		t.Errorf("statement %q, want %q", statement.Text, want)
	}
	text := renderMarkdown(plan)
	if !strings.Contains(text, "### "+bucket+" (from 2024events") {
		t.Errorf("the heading does not name %s:\n%s", bucket, text)
	}
	if !strings.Contains(text, "--into app."+bucket+"`") {
		t.Errorf("the load line does not target %s:\n%s", bucket, text)
	}
	marked := slices.ContainsFunc(statement.Marks, func(mark string) bool {
		return strings.Contains(mark, `bucket name "2024events" is declared as `+bucket)
	})
	if !marked {
		t.Fatalf("the rename is not marked: %v", statement.Marks)
	}
}

// TestPlanJSONCarriesTheLoadCommands: the user page sells --json to an agent, so the
// plan's ingest commands must be in it; without them the agent cannot do step 3.
func TestPlanJSONCarriesTheLoadCommands(t *testing.T) {
	plan := planFor(t, blogWithTrace(t, true), nil)
	var doc struct {
		Database string   `json:"database"`
		Load     []string `json:"load"`
	}
	if err := json.Unmarshal([]byte(mustJSON(t, plan)), &doc); err != nil {
		t.Fatalf("the plan's JSON does not decode: %v", err)
	}
	if doc.Database != plan.Database {
		t.Errorf("JSON database %q, want %q", doc.Database, plan.Database)
	}
	if len(doc.Load) == 0 || !slices.Equal(doc.Load, plan.Load) {
		t.Fatalf("JSON load %q, want the plan's %q", doc.Load, plan.Load)
	}
	for _, line := range doc.Load {
		if strings.HasPrefix(line, "`hoarddb ingest ") && !strings.Contains(line, "--into "+plan.Database+".") {
			t.Errorf("load line %q does not target %s", line, plan.Database)
		}
	}
}

// planBacktickedSpans returns the text between pairs of backticks on each line of a
// rendered plan: that is where the plan quotes an HQL read or a command to run.
func planBacktickedSpans(text string) []string {
	var spans []string
	for _, line := range strings.Split(text, "\n") {
		for rest := line; ; {
			open := strings.IndexByte(rest, '`')
			if open < 0 {
				break
			}
			closeAt := strings.IndexByte(rest[open+1:], '`')
			if closeAt < 0 {
				break
			}
			spans = append(spans, rest[open+1:open+1+closeAt])
			rest = rest[open+1+closeAt+1:]
		}
	}
	return spans
}

// planReductionRead turns a reduction's printed read into a statement: the
// placeholders become names a shell could hold, and the cost note the row prints
// after two spaces is not part of the read.
func planReductionRead(printed string) string {
	start := strings.Index(printed, "db.")
	if start < 0 {
		return ""
	}
	read := printed[start:]
	if note := strings.Index(read, "  ("); note >= 0 {
		read = read[:note]
	}
	return strings.NewReplacer("<id>", "ada", "<key>", "grace", "<Bucket>", "User", "<Field>", "Purchases").Replace(read)
}

// TestPlanPrintedCommandsParse: not only the create statements but every command
// the plan prints runs in the ring grammar. The Next list, the load lines and the
// reduction reads are collected from the rendered plan and parsed, and an ingest
// line is parsed by the argument parser ring ingest itself uses.
func TestPlanPrintedCommandsParse(t *testing.T) {
	digit := &PlanModel{Version: PlanModelVersion, Source: "hand", Kinds: []ModelKind{{
		Name:   "2024events",
		Files:  []string{"2024events.bson"},
		Fields: []ModelField{{Name: "_id", Type: "string"}, {Name: "name", Type: "string"}},
	}}}
	joined := blogWithTrace(t, true)
	joined.Trace = append(joined.Trace, TraceLine{Ordinal: 9, Op: "join", Coll: "comments", Join: &TraceJoin{To: "posts", On: "post_id", Kind: "pk"}})
	plans := map[string]string{
		"blog":       renderMarkdown(planFor(t, blogWithTrace(t, true), nil)),
		"digit kind": renderMarkdown(planFor(t, digit, nil)),
		"join":       renderMarkdown(planFor(t, joined, nil)),
	}
	for _, fixture := range sqlLogFixtures {
		plans["sql "+fixture.name] = fixture.plan(t)
	}
	for name, text := range plans {
		var shell, ingest, reads int
		for _, span := range planBacktickedSpans(text) {
			switch {
			case strings.HasPrefix(span, "hoarddb ingest "):
				ingest++
				arguments, _ := strings.CutPrefix(span, "hoarddb ingest ")
				if _, err := parseRingIngestArgs(splitCommand(arguments), ringIngestEnv{stdout: io.Discard, stderr: io.Discard}); err != nil {
					t.Errorf("%s: %q is not a command ring ingest accepts: %v", name, span, err)
				}
			case strings.HasPrefix(span, "create database "), strings.HasPrefix(span, "use "):
				shell++
				if _, err := Parse(span, ""); err != nil {
					t.Errorf("%s: %q did not parse: %v", name, span, err)
				}
			case strings.Contains(span, "db."):
				read := planReductionRead(span)
				if read == "" {
					continue
				}
				reads++
				if _, err := Parse(read, "app"); err != nil {
					t.Errorf("%s: reduction read %q did not parse: %v", name, read, err)
				}
			}
		}
		if shell < 2 || ingest == 0 {
			t.Errorf("%s: found %d database commands and %d ingest commands; the plan prints both", name, shell, ingest)
		}
		if name == "blog" && reads == 0 {
			t.Errorf("blog: no reduction read was found, so nothing checked them")
		}
	}
}

// TestPlanStatementsParse: every statement parses with the ring parser and names
// only type words.
func TestPlanStatementsParse(t *testing.T) {
	allowed := map[string]bool{}
	for _, word := range ringTypeWords() {
		allowed[word] = true
	}
	models := map[string]*PlanModel{"blog": blogWithTrace(t, true), "blog-no-trace": loadBlogModel(t)}
	for _, schema := range []string{"blog.mysql.sql", "crm.postgres.sql", "queue.mysql.sql", "reporting.postgres.sql"} {
		model, _, err := planModelFromSQL(sqlFixtureDir+schema, planOptions{maxBuckets: defaultMaxBuckets})
		if err != nil {
			t.Fatalf("%s: %v", schema, err)
		}
		models["sql "+schema] = model
	}
	for name, model := range models {
		for _, statement := range planFor(t, model, nil).HQL {
			parsed, err := Parse(statement.Text, "app")
			if err != nil {
				t.Fatalf("%s: %q did not parse: %v", name, statement.Text, err)
			}
			if parsed.Verb != "create bucket" {
				t.Fatalf("%s: %q parsed as %q", name, statement.Text, parsed.Verb)
			}
			fields, _ := parsed.Arg("fields")
			for _, field := range fields.Fields {
				if !allowed[field.Type] {
					t.Fatalf("%s: field %s has type %q outside the type words", name, field.Name, field.Type)
				}
			}
		}
	}
}

// TestPlanCostTableUsesRule11Constants: the cost table prints the measured
// per-bucket constants.
func TestPlanCostTableUsesRule11Constants(t *testing.T) {
	model := blogWithTrace(t, false)
	th := DefaultPlanThresholds()
	signals := detectAll(model, th)
	kinds := placeKinds(model, signals, nil)
	costs := planCosts(model, signals, kinds, th)
	want := int64(costs[0].Buckets*436 + costs[0].StoreFields*26)
	if costs[0].DeclBytes != want {
		t.Fatalf("declaration bytes %d, want buckets*436 + store fields*26 = %d", costs[0].DeclBytes, want)
	}
	th.BucketDeclBytes = 1000
	if changed := planCosts(model, signals, kinds, th); changed[0].DeclBytes != int64(costs[0].Buckets*1000+costs[0].StoreFields*26) {
		t.Fatalf("a changed constant did not change the table: %d", changed[0].DeclBytes)
	}
}

// TestPlanNoInputLeavesChoicesOpen: with no input the plan leaves its choices
// open.
func TestPlanNoInputLeavesChoicesOpen(t *testing.T) {
	text := renderMarkdown(planFor(t, blogWithTrace(t, true), nil))
	if !strings.Contains(text, "open; this section has more than one statement for `Comment`") {
		t.Fatalf("the open-choices line is missing:\n%s", text)
	}
	if !strings.Contains(text, "create bucket Comment {") {
		t.Fatalf("the bucket alternative is not printed:\n%s", text)
	}
}

// TestPlanIsDeterministic: shuffling the model's kinds changes no byte.
func TestPlanIsDeterministic(t *testing.T) {
	first := planFor(t, blogWithTrace(t, true), nil)
	wantMD, wantJSON := renderMarkdown(first), mustJSON(t, first)
	for seed := int64(1); seed <= 5; seed++ {
		model := blogWithTrace(t, true)
		rand.New(rand.NewSource(seed)).Shuffle(len(model.Kinds), func(i, j int) { model.Kinds[i], model.Kinds[j] = model.Kinds[j], model.Kinds[i] })
		plan := planFor(t, model, nil)
		if renderMarkdown(plan) != wantMD || mustJSON(t, plan) != wantJSON {
			t.Fatalf("seed %d: output changed with kind order", seed)
		}
	}
}

func mustJSON(t *testing.T, plan Plan) string {
	t.Helper()
	data, err := renderJSON(plan)
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

// TestScorecardPrintsNoAsPlainlyAsYes: one heading level and one format for every verdict.
func TestScorecardPrintsNoAsPlainlyAsYes(t *testing.T) {
	heading := func(verdict string) string {
		plan := Plan{Scorecard: PlanScorecard{Verdict: verdict}}
		for _, line := range strings.Split(renderMarkdown(plan), "\n") {
			if strings.HasPrefix(line, "### Verdict: ") {
				return strings.Replace(line, verdict, "%s", 1)
			}
		}
		return ""
	}
	yes, no := heading("yes"), heading(verdictNo)
	if yes == "" || yes != no {
		t.Fatalf("verdict lines differ: %q and %q", yes, no)
	}
	if !slices.Contains(planCostClasses, "seek") {
		t.Fatal("cost classes lost")
	}
}

// TestPlanVerdictStatesItsLimits: every verdict is followed by what decided it
// and what the tool cannot see.
func TestPlanVerdictStatesItsLimits(t *testing.T) {
	text := renderMarkdown(planFor(t, blogWithTrace(t, true), nil))
	for _, want := range []string{"Confidence and limits", "how often each read runs", "change the design the trace describes"} {
		if !strings.Contains(text, want) {
			t.Errorf("the plan lacks %q", want)
		}
	}
	if !strings.Contains(renderGuide(), "Revise the DESIGN") || strings.Contains(renderGuide(), "until the scorecard has no") {
		t.Error("the guide must say revise the design, not the model")
	}
}

// TestPlanNamesExpandAndTotalsAsBuilt keeps the plan from calling the built expand read and
// the maintained total "not available yet" or by an internal feature label, and requires the
// primary-key join row to name the statement a developer would use.
func TestPlanNamesExpandAndTotalsAsBuilt(t *testing.T) {
	joined := blogWithTrace(t, true)
	joined.Trace = append(joined.Trace,
		TraceLine{Ordinal: 9, Op: "join", Coll: "users", Join: &TraceJoin{To: "posts", On: "favorite_post", Kind: "pk"}},
		TraceLine{Ordinal: 10, Op: "join", Coll: "posts", Join: &TraceJoin{To: "comments", On: "post_id", Kind: "aggregate"}})
	plans := map[string]string{"joined blog": renderMarkdown(planFor(t, joined, nil))}
	for _, fixture := range sqlLogFixtures {
		plans["sql "+fixture.name] = fixture.plan(t)
	}
	for name, text := range plans {
		for _, label := range []string{"F6", "F2 ", "F2)"} {
			if strings.Contains(text, label) {
				t.Errorf("%s: the plan prints the internal label %q", name, label)
			}
		}
		for _, line := range strings.Split(text, "\n") {
			if strings.Contains(line, "not available yet") && strings.Contains(line, "keyed batch") {
				t.Errorf("%s: expand is built, but the plan says it is not available: %s", name, line)
			}
		}
	}
	text := plans["joined blog"]
	for _, want := range []string{"favorite_post string of Post", "expand: {favorite_post: true}", "with (sum "} {
		if !strings.Contains(text, want) {
			t.Errorf("the plan does not name %q for the primary-key join and the aggregate:\n%s", want, text)
		}
	}
}

// TestPlanExpandReadNamesARealPath checks the primary-key join's read for each kind of source:
// a bucket, a hash or btree store field of an owner, and a source the plan cannot place as
// either. Each printed read must parse, and none may be the invented db.<table> form.
func TestPlanExpandReadNamesARealPath(t *testing.T) {
	kinds := []PlanKind{
		{Name: "Post", Sources: []string{"posts"}, StoreFields: []PlanStoreField{
			{Name: "Tags", Store: "hashStore", Source: "post_tags"},
			{Name: "Log", Store: "fifoStore", Source: "post_log"}}},
		{Name: "Tag", Sources: []string{"tags"}},
		{Name: "Comment", Sources: []string{"comments"}},
	}
	cases := []struct{ coll, want string }{
		{"comments", `db.Comment.list({expand: {post_id: true}})`},
		{"post_tags", `db.Post["<id>"].Tags.list({expand: "Tag"})`},
		{"post_log", `keep the id; db.<Bucket>["<id>"].<Field>.list({expand: true})`},
		{"unplaced", `keep the id; db.<Bucket>["<id>"].<Field>.list({expand: true})`},
	}
	for _, tc := range cases {
		got := planExpandReplacement(kinds, TraceLine{Coll: tc.coll, Join: &TraceJoin{To: "tags", On: "post_id", Kind: "pk"}})
		if !strings.HasPrefix(got, tc.want) {
			t.Errorf("%s: read %q, want it to start with %q", tc.coll, got, tc.want)
		}
		if strings.Contains(got, "db.post_") || strings.Contains(got, "db.unplaced") {
			t.Errorf("%s: the read names a table that is not a bucket: %q", tc.coll, got)
		}
		if read := planReductionRead(got); read != "" {
			if _, err := Parse(read, "app"); err != nil {
				t.Errorf("%s: %q did not parse: %v", tc.coll, read, err)
			}
		}
	}
}

// TestPlanNonKeyJoinIsNotExpanded: expand reads the document an id points at, so a join on a
// non-key column has no expand; the plan puts it under "will not port" and prints no read.
func TestPlanNonKeyJoinIsNotExpanded(t *testing.T) {
	model := blogWithTrace(t, true)
	model.Trace = append(model.Trace, TraceLine{Ordinal: 9, Op: "join", Coll: "posts", Join: &TraceJoin{To: "tags", On: "slug", Kind: "nonkey"}})
	text := renderMarkdown(planFor(t, model, nil))
	if !strings.Contains(text, "join posts to tags on slug (join on a non-key column") {
		t.Errorf("the non-key join is not listed under will not port:\n%s", text)
	}
	if strings.Contains(text, "expand: {slug") {
		t.Errorf("the plan offers expand for a non-key join:\n%s", text)
	}
}
