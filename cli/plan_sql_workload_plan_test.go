package cli

import (
	"encoding/json"
	"strings"
	"testing"
)

// sqlPlanOf runs the statements through the whole producer and the core, as
// hoarddb plan does with a log, and returns the plan.
func sqlPlanOf(t *testing.T, statements ...sqlTraceCase) Plan {
	t.Helper()
	_, model := sqlTraceOf(t, statements...)
	th := DefaultPlanThresholds()
	signals := detectAll(model, th)
	kinds := placeKinds(model, signals, nil)
	return buildPlan(model, signals, kinds, buildScorecard(model, signals, th), th)
}

const (
	sqlKeyRead    = "select * from posts where id = ?"
	sqlNonKeyJoin = "select * from posts p join comments c on c.post_id = p.id where p.author_id = ?"
)

// TestPlanSQLWorkloadShareAndNotAFit: the plan says what share of executions
// each kind of read has, and when half or more cannot be served the verdict is
// not a good candidate (Q2), where weight decides for the one time.
func TestPlanSQLWorkloadShareAndNotAFit(t *testing.T) {
	plan := sqlPlanOf(t, sqlTraceCase{text: sqlKeyRead, count: 40}, sqlTraceCase{text: sqlNonKeyJoin, count: 60})
	if plan.Scorecard.Verdict != verdictNo {
		t.Errorf("verdict %q, want %q", plan.Scorecard.Verdict, verdictNo)
	}
	if want := "60 % of statement executions in the log have no hoardDB read that serves them"; plan.Scorecard.Reason != want {
		t.Errorf("reason %q, want %q", plan.Scorecard.Reason, want)
	}
	if strings.Contains(plan.Scorecard.DecidedBy, "No rule found") || !strings.Contains(plan.Scorecard.DecidedBy, "60 % of statement executions") {
		t.Errorf("decided_by %q does not say what decided the verdict", plan.Scorecard.DecidedBy)
	}
	if rendered := renderMarkdown(plan); strings.Contains(rendered, "No rule found a trace line") {
		t.Errorf("the Markdown says no rule found a line beside a not-a-fit verdict")
	}
	if jsonPlan, _ := renderJSON(plan); !strings.Contains(string(jsonPlan), `"decided_by": "`+plan.Scorecard.DecidedBy) {
		t.Errorf("--json decided_by differs from the verdict's reason")
	}
	workload := plan.Workload
	if workload == nil || workload.Seek != 40 || workload.WillNotPort != 60 || workload.Understood != 100 {
		t.Fatalf("workload %+v, want 40 seeks and 60 that will not port", workload)
	}
	if !strings.Contains(workload.Text, "40 % are seeks or keyed batches") || !strings.Contains(workload.Text, "60 % will not port") {
		t.Errorf("workload text %q", workload.Text)
	}

	plan = sqlPlanOf(t, sqlTraceCase{text: sqlKeyRead, count: 70}, sqlTraceCase{text: sqlNonKeyJoin, count: 30})
	if plan.Scorecard.Verdict == verdictNo || !strings.HasPrefix(plan.Scorecard.Verdict, "only with redesign of non-reducible joins") {
		t.Errorf("30 %% unserved: verdict %q, want the redesign verdict", plan.Scorecard.Verdict)
	}
}

// TestPlanSQLNotUnderstoodIsNamed: over a tenth of executions the reader did
// not understand, the plan says the verdict rests on the rest.
func TestPlanSQLNotUnderstoodIsNamed(t *testing.T) {
	plan := sqlPlanOf(t, sqlTraceCase{text: sqlKeyRead, count: 80}, sqlTraceCase{text: "select * from nothere where id = ?", count: 20})
	if plan.Workload == nil || plan.Workload.NotUnderstood != 20 || !strings.Contains(plan.Workload.Text, "20 % of all executions were not understood, so the verdict rests on the other 80 %") {
		t.Errorf("workload %+v", plan.Workload)
	}
	plan = sqlPlanOf(t, sqlTraceCase{text: sqlKeyRead, count: 95}, sqlTraceCase{text: "select * from nothere where id = ?", count: 5})
	if strings.Contains(plan.Workload.Text, "rests on") {
		t.Errorf("5 %% not understood should not say the verdict rests on the rest: %q", plan.Workload.Text)
	}
}

// TestPlanSQLPrintsTheCaptureWindow: a monthly report absent from the log is
// invisible, and the plan says what window it saw.
func TestPlanSQLPrintsTheCaptureWindow(t *testing.T) {
	schema, _ := sqlTraceOf(t)
	_ = schema
	_, model := sqlTraceOf(t, sqlTraceCase{text: sqlKeyRead})
	model.Log.First, model.Log.Last = "2026-11-23 10:00:00", "2026-11-23 11:00:00"
	th := DefaultPlanThresholds()
	signals := detectAll(model, th)
	plan := buildPlan(model, signals, placeKinds(model, signals, nil), buildScorecard(model, signals, th), th)
	joined := strings.Join(plan.Scorecard.Limits, "\n")
	if !strings.Contains(joined, "covers 2026-11-23 10:00:00 to 2026-11-23 11:00:00") || !strings.Contains(joined, "a report that runs monthly") {
		t.Errorf("limits do not name the window:\n%s", joined)
	}
	if strings.Contains(joined, "only the `weight` you gave") {
		t.Errorf("a plan made from a log says the weights were given by a person:\n%s", joined)
	}
}

// TestPlanSQLSourceMapCitesShapes: the source map says which tables a bucket
// reads and which statement shapes, with executions, are behind each decision.
func TestPlanSQLSourceMapCitesShapes(t *testing.T) {
	plan := sqlPlanOf(t,
		sqlTraceCase{text: "select * from comments where post_id = ? order by created_at asc limit 20", count: 41200},
		sqlTraceCase{text: sqlKeyRead, count: 7})
	if plan.SourceMap == nil {
		t.Fatal("no source map")
	}
	rendered := renderMarkdown(plan)
	for _, want := range []string{
		"## 4b. Source map",
		"### Post (tables: posts)",
		"Comments (store field) ← comments (post_id → posts): `select * from comments where post_id = ? order by created_at asc limit ?` 41,200 executions",
		"key reads: `select * from posts where id = ?` 7 executions",
	} {
		if !strings.Contains(rendered, want) {
			t.Errorf("the plan lacks %q:\n%s", want, rendered)
		}
	}
	long := strings.Repeat("a", 200)
	cut := planCutStatement("select " + long + " from posts")
	if len(cut) > 160+len("…") || !strings.HasSuffix(cut, "…") {
		t.Errorf("a long statement is cut to %d bytes: %q", len(cut), cut)
	}
	jsonPlan, err := renderJSON(plan)
	if err != nil {
		t.Fatal(err)
	}
	var doc map[string]json.RawMessage
	if err := json.Unmarshal(jsonPlan, &doc); err != nil || doc["source_map"] == nil || doc["workload"] == nil {
		t.Errorf("--json lacks source_map or workload: %v", err)
	}
}

// TestPlanWithoutALogHasNoWorkloadOrSourceMap: other inputs print what they
// always did.
func TestPlanWithoutALogHasNoWorkloadOrSourceMap(t *testing.T) {
	code, stdout, _ := planSQLRun(t, sqlFixtureDir+"blog.mysql.sql", "--no-input", "--json", "--out", "-")
	if code != ExitOK || strings.Contains(stdout, `"workload"`) || strings.Contains(stdout, `"source_map"`) {
		t.Errorf("exit %d; a schema-only plan has a workload or source map:\n%s", code, stdout)
	}
}

// TestPlanSQLWritesAreNotReadsAndBareCountsScan: writes have no read to serve,
// so they stay out of the share the verdict is decided on, and a count with no
// maintained counter behind it is a scan. A log of 30 key reads, 30 inserts, 20
// bare counts and 20 non-key joins is 40 unserved of 70 reads, not 20 of 100.
func TestPlanSQLWritesAreNotReadsAndBareCountsScan(t *testing.T) {
	plan := sqlPlanOf(t, sqlTraceCase{text: sqlKeyRead, count: 30}, sqlTraceCase{text: "insert into posts (title) values (?)", count: 30},
		sqlTraceCase{text: "select count(*) from posts", count: 20}, sqlTraceCase{text: sqlNonKeyJoin, count: 20})
	workload := plan.Workload
	if workload == nil || workload.Writes != 30 || workload.Seek != 30 || workload.Scan != 20 || workload.WillNotPort != 20 {
		t.Fatalf("workload %+v, want 30 writes, 30 seeks, 20 scans, 20 that will not port", workload)
	}
	if plan.Scorecard.Verdict != verdictNo || !strings.HasPrefix(plan.Scorecard.Reason, "57.1 % of statement executions") {
		t.Errorf("verdict %q reason %q: 40 of 70 reads are unserved", plan.Scorecard.Verdict, plan.Scorecard.Reason)
	}
	if !strings.Contains(workload.Text, "30 writes are set aside") {
		t.Errorf("the workload line does not say writes are set aside: %q", workload.Text)
	}
}
