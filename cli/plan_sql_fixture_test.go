package cli

import (
	"bytes"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// sqlLogFixture is an application: its schema dump and a captured query log
// in one of the formats (spec section 10).
type sqlLogFixture struct {
	name, schema, log string
}

var sqlLogFixtures = []sqlLogFixture{
	{"blog", "blog.mysql.sql", "blog.mysql.general.log"},
	{"crm", "crm.postgres.sql", "crm.postgres.pgss.csv"},
	{"queue", "queue.mysql.sql", "queue.mysql.slow.log"},
	{"reporting", "reporting.postgres.sql", "reporting.postgres.log"},
}

func (fixture sqlLogFixture) args(extra ...string) []string {
	return append([]string{sqlFixtureDir + fixture.schema, "--log", sqlFixtureDir + fixture.log, "--no-input"}, extra...)
}

func (fixture sqlLogFixture) plan(t *testing.T) string {
	t.Helper()
	code, plan, stderr := planSQLRun(t, fixture.args("--out", "-")...)
	if code != ExitOK {
		t.Fatalf("%s: exit %d\n%s", fixture.name, code, stderr)
	}
	return plan
}

func (fixture sqlLogFixture) checkGoldens(t *testing.T) {
	t.Helper()
	checkGolden(t, sqlFixtureDir+fixture.name+".log.plan.golden", []byte(fixture.plan(t)))
	_, jsonPlan, _ := planSQLRun(t, fixture.args("--json")...)
	checkGolden(t, sqlFixtureDir+fixture.name+".log.plan.json.golden", []byte(jsonPlan))
}

func (fixture sqlLogFixture) mustContain(t *testing.T, plan string, wants ...string) {
	t.Helper()
	for _, want := range wants {
		if !strings.Contains(plan, want) {
			t.Errorf("%s: the plan lacks %q", fixture.name, want)
		}
	}
}

// TestPlanSQLBlogMatchesGolden: the blog reads its comments newest-last under
// one post (T2, a fifoStore), reads posts by author across owners (T6) and
// every rule passes.
func TestPlanSQLBlogMatchesGolden(t *testing.T) {
	fixture := sqlLogFixtures[0]
	fixture.checkGoldens(t)
	fixture.mustContain(t, fixture.plan(t), "- Comments is a store field (fifoStore; grade: trace), from comments", "[T6] trace line 3 reads posts by author_id", "### Verdict: yes",
		"post_tags is a link table of posts and tags")
}

// TestPlanSQLCRMMatchesGolden: the contact search is one family with optional
// filters and a client sort, the account read goes through a grant table with
// no container, and activities are the contact's own newest-first list.
func TestPlanSQLCRMMatchesGolden(t *testing.T) {
	fixture := sqlLogFixtures[1]
	fixture.checkGoldens(t)
	fixture.mustContain(t, fixture.plan(t), "### Verdict: only with redesign of dynamic filters, client sorting, permissions in the query",
		"Activities is a store field (lifoStore", "no sessions: rule 5 not decided", "account_grants (principal group_id, permission column perm, per-object grant with no container pinned)",
		"statement shapes on contacts vary in which columns they filter on")
}

// TestPlanSQLQueueMatchesGolden: the claim is a take, the guarded status update
// keeps the job-plus-event transaction off rule 5.
func TestPlanSQLQueueMatchesGolden(t *testing.T) {
	fixture := sqlLogFixtures[2]
	fixture.checkGoldens(t)
	fixture.mustContain(t, fixture.plan(t), "### Verdict: yes", "| 5 | atomic multi-entity writes | P | none found |", "[R-transactions] atomic group tx1 spans 2 kinds: job_events, jobs")
}

// TestPlanSQLReportingIsNotAFit: run-time GROUP BY joins and transactions across
// orders, lines and stock are most of the executions, so rules 3 and 5 fail and
// half or more of the workload cannot be served (Q2).
func TestPlanSQLReportingIsNotAFit(t *testing.T) {
	fixture := sqlLogFixtures[3]
	fixture.checkGoldens(t)
	fixture.mustContain(t, fixture.plan(t), "### Verdict: not a good candidate for hoardDB", "% of statement executions in the log have no hoardDB read that serves them",
		"| 3 | non-reducible joins | F |", "| 5 | atomic multi-entity writes | F |")
}

// TestPlanSQLDigestExport: the MySQL digest table export is a fifth input; it
// has counts and no sessions, so rule 5 is not decided.
func TestPlanSQLDigestExport(t *testing.T) {
	code, plan, stderr := planSQLRun(t, sqlFixtureDir+"blog.mysql.sql", "--log", sqlFixtureDir+"blog.mysql.digest.tsv", "--no-input", "--out", "-")
	if code != ExitOK {
		t.Fatalf("exit %d\n%s", code, stderr)
	}
	for _, want := range []string{"query log (MySQL digest export): 166 statements read", "no sessions: rule 5 not decided", "- Comments is a store field (fifoStore"} {
		if !strings.Contains(plan, want) {
			t.Errorf("the plan lacks %q:\n%s", want, plan)
		}
	}
}

// TestPlanSQLRuleEvidenceHasNoRepeats: a line that fails a rule twice, as a
// family with a substring match and optional filters does, is named once.
func TestPlanSQLRuleEvidenceHasNoRepeats(t *testing.T) {
	model := &PlanModel{Version: 1, Source: "sql", Log: &ModelLog{}, Kinds: []ModelKind{{Name: "contacts", Fields: []ModelField{{Name: "_id", Type: "int", PresentPermille: 1000}}}},
		Trace: []TraceLine{{Ordinal: 1, Op: "list", Coll: "contacts", Substring: true,
			Filters: []TraceFilter{{Field: "a", Optional: true}, {Field: "b", Optional: true}, {Field: "c", Optional: true}}}}}
	card := buildScorecard(model, nil, DefaultPlanThresholds())
	if got := card.Rules[0].Evidence; len(got) != 1 || got[0] != 1 {
		t.Errorf("rule 1 evidence %v, want [1]", got)
	}
}

// TestPlanSQLLogWritesNoLiteral is the canary test of section 8: the blog log is
// seeded with names, ids and addresses in its literals, and none of them reaches
// any output, with or without --json, in a saved model, saved answers or stderr.
func TestPlanSQLLogWritesNoLiteral(t *testing.T) {
	for _, fixture := range append(slices.Clone(sqlLogFixtures), sqlLogFixture{"blog digest", "blog.mysql.sql", "blog.mysql.digest.tsv"}) {
		t.Run(fixture.name, func(t *testing.T) {
			logText, err := os.ReadFile(sqlFixtureDir + fixture.log)
			if err != nil {
				t.Fatal(err)
			}
			planted := 0
			for _, canary := range sqlCanaries {
				if bytes.Contains(logText, []byte(canary)) {
					planted++
				}
			}
			if planted < 1 || fixture.name == "blog" && planted < 5 {
				t.Fatalf("the log plants only %d canaries: the test would prove little", planted)
			}
			dir := t.TempDir()
			planFile, modelFile, answersFile := filepath.Join(dir, "plan.md"), filepath.Join(dir, "m.json"), filepath.Join(dir, "a.jsonl")
			outputs := map[string]string{}
			_, outputs["stdout"], outputs["stderr"] = planSQLRun(t, fixture.args("--out", planFile, "--save-model", modelFile, "--save-answers", answersFile)...)
			_, outputs["json"], _ = planSQLRun(t, fixture.args("--json")...)
			_, outputs["stdout plan"], _ = planSQLRun(t, fixture.args("--out", "-")...)
			for label, path := range map[string]string{"plan file": planFile, "model file": modelFile, "answers file": answersFile} {
				content, err := os.ReadFile(path)
				if err != nil {
					t.Fatalf("%s: %v", label, err)
				}
				outputs[label] = string(content)
			}
			for label, text := range outputs {
				if text == "" && label != "stdout" && label != "answers file" {
					t.Errorf("%s is empty: the test would prove nothing", label)
				}
				if canary := canaryIn(text, dir); canary != "" {
					t.Errorf("%s carries the planted string %q", label, canary)
				}
			}
		})
	}
}

// TestPlanSQLLogWritesNoLiteralWhenTheTempPathCarriesAPlantedNumber is BUG-1114: the
// canary checks above scan stderr, and stderr names the paths the test chose
// ("wrote the model to <path>"). t.TempDir() picks a random number, so one run
// in a few hundred has 7731, 4412 or 9921 in its path and the check fails on a
// run that leaked nothing. Here the temp path spells 9921 every time; only the
// path carries it, which canaryIn ignores.
func TestPlanSQLLogWritesNoLiteralWhenTheTempPathCarriesAPlantedNumber(t *testing.T) {
	base := filepath.Join(t.TempDir(), "9921")
	if err := os.MkdirAll(base, 0o700); err != nil {
		t.Fatal(err)
	}
	dir, err := os.MkdirTemp(base, "plan")
	if err != nil {
		t.Fatal(err)
	}
	planFile, modelFile, answersFile := filepath.Join(dir, "plan.md"), filepath.Join(dir, "m.json"), filepath.Join(dir, "a.jsonl")
	fixture := sqlLogFixture{"blog", "blog.mysql.sql", "blog.mysql.general.log"}
	_, stdout, stderr := planSQLRun(t, fixture.args("--out", planFile, "--save-model", modelFile, "--save-answers", answersFile)...)
	if !strings.Contains(stderr, dir) {
		t.Fatalf("stderr %q does not name the temp dir %q, so the test would prove nothing", stderr, dir)
	}
	outputs := map[string]string{"stdout": stdout, "stderr": stderr}
	for label, path := range map[string]string{"plan file": planFile, "model file": modelFile, "answers file": answersFile} {
		content, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("%s: %v", label, err)
		}
		outputs[label] = string(content)
	}
	for label, text := range outputs {
		if canary := canaryIn(text, dir); canary != "" {
			t.Errorf("%s carries the planted string %q", label, canary)
		}
	}
	// The check must still catch a literal that is not the chosen path, or
	// ignoring the path would have turned it into a check that sees nothing.
	if canary := canaryIn("author Neil", dir); canary != "Neil" {
		t.Errorf("a planted string outside the chosen path was not caught: got %q", canary)
	}
}

// TestPlanSQLLogIsDeterministic: the same schema and log give the same bytes every run.
func TestPlanSQLLogIsDeterministic(t *testing.T) {
	for _, fixture := range sqlLogFixtures {
		_, first, _ := planSQLRun(t, fixture.args("--json")...)
		if !strings.HasPrefix(first, "{") {
			t.Fatalf("%s: no JSON plan: %s", fixture.name, first)
		}
		for range 5 {
			if _, again, _ := planSQLRun(t, fixture.args("--json")...); again != first {
				t.Fatalf("%s: two runs gave different JSON", fixture.name)
			}
		}
	}
}

// TestPlanSQLLogNeverConnects: reading a log opens no socket, calls no ring
// source and leaves no descriptor open.
func TestPlanSQLLogNeverConnects(t *testing.T) {
	for _, fixture := range sqlLogFixtures {
		before := openDescriptors(t)
		var stdout, stderr bytes.Buffer
		env := planEnv{stdout: &stdout, stderr: &stderr, database: neverCalledSource{t: t}}
		if code := runPlan(fixture.args("--out", "-"), env); code != ExitOK {
			t.Fatalf("%s: exit %d: %s", fixture.name, code, stderr.String())
		}
		if after := openDescriptors(t); after > before {
			t.Fatalf("%s: a log run left %d descriptors open", fixture.name, after-before)
		}
	}
}

// TestPlanSQLSavedLogModelReplansIdentically: planning the model saved from a
// log prints the plan the log itself printed, for every fixture.
func TestPlanSQLSavedLogModelReplansIdentically(t *testing.T) {
	for _, fixture := range sqlLogFixtures {
		modelFile := filepath.Join(t.TempDir(), "app.model.json")
		_, direct, _ := planSQLRun(t, fixture.args("--save-model", modelFile, "--out", "-")...)
		_, replanned, stderr := planSQLRun(t, modelFile, "--no-input", "--out", "-")
		if direct != replanned || !strings.Contains(direct, "## 4b. Source map") {
			t.Errorf("%s: planning the saved model gave a different plan (stderr %q)", fixture.name, stderr)
		}
	}
}

// TestPlanSQLSavedModelWithHandTraceHasAVerdict: the documented loop is to save
// the model of a schema, add a trace by hand and plan the file; that has reads
// to count, so it has a verdict, while the bare schema model has none.
func TestPlanSQLSavedModelWithHandTraceHasAVerdict(t *testing.T) {
	model := filepath.Join(t.TempDir(), "app.model.json")
	if code, _, stderr := planSQLRun(t, sqlFixtureDir+"blog.mysql.sql", "--save-model", model, "--out", "-"); code != ExitOK {
		t.Fatalf("exit %d\n%s", code, stderr)
	}
	_, bare, _ := planSQLRun(t, model, "--no-input", "--out", "-")
	if !strings.Contains(bare, "### Verdict: not decided") {
		t.Fatalf("a saved schema model with no trace must have no verdict")
	}
	trace := filepath.Join(t.TempDir(), "t.jsonl")
	if err := os.WriteFile(trace, []byte(`{"op":"get","coll":"posts","by":["_id"]}`+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	code, plan, stderr := planSQLRun(t, model, "--trace", trace, "--no-input", "--out", "-")
	if code != ExitOK || !strings.Contains(plan, "### Verdict: yes") {
		t.Errorf("exit %d: a hand-written trace on a saved SQL model must decide a verdict:\n%s%s", code, plan, stderr)
	}
}
