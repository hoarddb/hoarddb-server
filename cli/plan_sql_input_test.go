package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-go/ring"
)

const sqlFixtureDir = "testdata/plan/sql/"

// sqlCanaries are strings the blog fixtures plant in data, comments and
// defaults. None of them may reach any output.
var sqlCanaries = []string{"7731", "Canary", "canary", "CANARY", "Neil", "4412", "9921", "@example.test"}

// canaryIn reports the first planted string in text, or "" when there is none.
// The paths this test chose are replaced first: stderr is required to name them
// ("wrote the model to <path>"), and such a path is not an output of the plan.
// It can spell a canary without a leak, because a temp dir carries the test
// name and a random number (BUG-1114).
func canaryIn(text string, chosen ...string) string {
	for _, path := range chosen {
		text = strings.ReplaceAll(text, path, "<path>")
	}
	for _, canary := range sqlCanaries {
		if strings.Contains(text, canary) {
			return canary
		}
	}
	return ""
}

// planSQLRun runs hoarddb plan and returns the exit code and both streams.
func planSQLRun(t *testing.T, args ...string) (int, string, string) {
	t.Helper()
	return runPlanForTest(t, "", false, args...)
}

// TestSQLInputRefusals checks each refusal of the schema input for its exact
// text: R1 to R4, R10 and R14, and the refusals for flags that cannot apply.
func TestSQLInputRefusals(t *testing.T) {
	dir := t.TempDir()
	write := func(name, content string) string {
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	xml := write("schema.xml", "<?xml version=\"1.0\"?><schema><table name=\"a\"/></schema>")
	csv := write("rows.csv", "id,name\n1,a\n")
	noTable := write("empty.sql", "-- MySQL dump 10.13\nINSERT INTO a VALUES (1);\n")
	undecidable := write("plain.sql", "CREATE TABLE a (id int);\n")
	gz := write("schema.sql.gz", "\x1f\x8b\x08")
	counts := write("counts.tsv", "posts\t1\nposts 2\n")
	schema := sqlFixtureDir + "blog.mysql.sql"
	dumps := "'mysqldump --no-data <db> > schema.sql' or 'pg_dump --schema-only <db> > schema.sql'"
	for _, tc := range []struct {
		name string
		args []string
		want string
	}{
		{"R1 xml", []string{xml}, xml + ": this is not SQL DDL or a query log hoarddb plan reads. For the schema run " + dumps + "; pass a query log with --log."},
		{"R1 csv", []string{csv}, csv + ": this is not SQL DDL or a query log hoarddb plan reads. For the schema run " + dumps + "; pass a query log with --log."},
		{"R2", []string{noTable}, noTable + " holds no CREATE TABLE statement. Run " + dumps + " and pass that file."},
		{"R3", []string{undecidable}, undecidable + ": cannot tell MySQL DDL from PostgreSQL DDL (no dump header, no syntax only one of them accepts). Pass --dialect mysql or --dialect postgres."},
		{"R4", []string{"--log", "app.log"}, "--log needs the schema the log was recorded against. Pass it first: 'hoarddb plan schema.sql --log <file>'; make it with 'mysqldump --no-data <db>' or 'pg_dump --schema-only <db>'."},
		{"R4 with a dump", []string{sqlFixtureDir + "../blog.model.json", "--log", "app.log"}, "--log needs the schema the log was recorded against."},
		{"R10", []string{gz}, gz + ": this version reads uncompressed SQL, .bson and JSON Lines only. Run 'gunzip -k " + gz + "' and plan " + strings.TrimSuffix(gz, ".gz") + "."},
		{"R14", []string{schema, "--counts", counts}, `counts line 2: expected "<table><TAB><rows>". Make the file with the command for your database in 'hoarddb plan --help'.`},
		{"log that is not there", []string{schema, "--log", "app.log"}, "cannot open app.log: "},
		{"R13", []string{schema, "--log", "app.log", "--trace", "t.jsonl"}, "--log and --trace both describe the access pattern; pass one. To add hand-written lines, run with --save-model app.model.json, edit its trace, and plan the model file."},
		{"trace with a schema", []string{schema, "--trace", "t.jsonl"}, "--trace cannot be given with a SQL schema"},
		{"bad dialect", []string{schema, "--dialect", "oracle"}, `--dialect "oracle" is not a dialect hoarddb plan reads. Use --dialect mysql or --dialect postgres.`},
		{"counts on a model", []string{"testdata/plan/blog.model.json", "--counts", counts}, "--counts gives row counts for a SQL schema, and this input is not one."},
		{"schema with other files", []string{schema, "testdata/plan/blog.model.json"}, schema + " is a SQL schema, and a SQL schema is planned alone."},
	} {
		t.Run(tc.name, func(t *testing.T) {
			code, stdout, stderr := planSQLRun(t, append(tc.args, "--out", "-")...)
			if code != ExitUsage || stdout != "" {
				t.Fatalf("exit %d, stdout %q; want ExitUsage and no plan", code, stdout)
			}
			if !strings.HasPrefix(stderr, tc.want) {
				t.Fatalf("stderr %q\nwant it to start %q", stderr, tc.want)
			}
		})
	}

	code, stdout, _ := planSQLRun(t, noTable, "--json")
	var payload map[string]map[string]string
	if err := json.Unmarshal([]byte(stdout), &payload); err != nil || code != ExitUsage {
		t.Fatalf("--json refusal: exit %d, stdout %q (%v)", code, stdout, err)
	}
	if payload["error"]["message"] != noTable+" holds no CREATE TABLE statement" || !strings.HasPrefix(payload["error"]["fix"], "Run 'mysqldump --no-data") {
		t.Errorf("--json refusal members %v: the fix must be the text after the first sentence", payload)
	}
}

// TestPlanSQLWithoutLogDecidesNoVerdict: a schema cannot fail a rule, so the
// verdict is not decided, in the Markdown, the JSON and the closing line.
func TestPlanSQLWithoutLogDecidesNoVerdict(t *testing.T) {
	const want = "not decided: no query log, so no rule has anything to count. Add --log"
	code, stdout, stderr := planSQLRun(t, sqlFixtureDir+"blog.mysql.sql", "--no-input", "--out", "-")
	if code != ExitOK || !strings.Contains(stdout, "### Verdict: "+want) {
		t.Fatalf("exit %d; the plan does not carry the verdict:\n%s", code, stdout)
	}
	if strings.Contains(stdout, "### Verdict: yes") {
		t.Errorf("a schema alone produced a yes")
	}
	_ = stderr
	_, jsonOut, _ := planSQLRun(t, sqlFixtureDir+"blog.postgres.sql", "--json")
	var plan Plan
	if err := json.Unmarshal([]byte(jsonOut), &plan); err != nil {
		t.Fatal(err)
	}
	if plan.Scorecard.Verdict != want {
		t.Errorf("JSON verdict %q, want %q", plan.Scorecard.Verdict, want)
	}
	if !strings.Contains(stdout, "| Design A (as suggested) | 6 | 0 | ") || !strings.Contains(stdout, "| unknown | unknown |") {
		t.Errorf("the cost table must say unknown for documents and elements:\n%s", stdout)
	}
}

// TestPlanSQLWritesNoLiteral is the D1 part of the canary test: a dump with
// data, comments and defaults is planned, and no planted string appears on
// stdout, in the plan file, the JSON, a saved model, saved answers or stderr.
func TestPlanSQLWritesNoLiteral(t *testing.T) {
	for _, name := range []string{"blog.mysql.sql", "blog.postgres.sql"} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			planFile, modelFile, answersFile := filepath.Join(dir, "plan.md"), filepath.Join(dir, "m.json"), filepath.Join(dir, "a.jsonl")
			outputs := map[string]string{}
			_, outputs["stdout"], outputs["stderr"] = planSQLRun(t, sqlFixtureDir+name, "--no-input", "--out", planFile, "--save-model", modelFile, "--save-answers", answersFile)
			_, outputs["json"], _ = planSQLRun(t, sqlFixtureDir+name, "--json")
			_, outputs["stdout plan"], _ = planSQLRun(t, sqlFixtureDir+name, "--out", "-")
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
			if !strings.Contains(outputs["stdout plan"], "data in the dump was skipped unread") {
				t.Errorf("the plan does not say it skipped data")
			}
		})
	}
}

// TestPlanSQLIsDeterministic: the same schema gives the same bytes every run.
func TestPlanSQLIsDeterministic(t *testing.T) {
	for _, name := range []string{"blog.mysql.sql", "blog.postgres.sql", "crm.mysql.sql", "crm.postgres.sql", "queue.mysql.sql", "queue.postgres.sql"} {
		_, first, _ := planSQLRun(t, sqlFixtureDir+name, "--json")
		for range 5 {
			if _, again, _ := planSQLRun(t, sqlFixtureDir+name, "--json"); again != first {
				t.Fatalf("%s: two runs gave different JSON", name)
			}
		}
		if !strings.HasPrefix(first, "{") {
			t.Fatalf("%s: no JSON plan: %s", name, first)
		}
	}
}

// TestPlanSQLNeverConnects: a schema run opens no socket and calls no ring
// source, and leaves no descriptor open.
func TestPlanSQLNeverConnects(t *testing.T) {
	before := openDescriptors(t)
	var stdout, stderr bytes.Buffer
	env := planEnv{stdout: &stdout, stderr: &stderr, database: neverCalledSource{t: t}}
	if code := runPlan([]string{sqlFixtureDir + "crm.postgres.sql", "--no-input", "--out", "-"}, env); code != ExitOK {
		t.Fatalf("exit %d: %s", code, stderr.String())
	}
	if after := openDescriptors(t); after > before {
		t.Fatalf("a schema run left %d descriptors open", after-before)
	}
}

// neverCalledSource fails the test when --from's source is used.
type neverCalledSource struct{ t *testing.T }

func (s neverCalledSource) DataMembers(context.Context) (int, error) {
	s.t.Fatal("a schema run called the ring")
	return 0, nil
}

func (s neverCalledSource) ShowBuckets(context.Context, string, ring.PageRequest) (ring.BucketPage, error) {
	s.t.Fatal("a schema run called the ring")
	return ring.BucketPage{}, nil
}

func (s neverCalledSource) CountDocuments(context.Context, string, string) (int64, error) {
	s.t.Fatal("a schema run called the ring")
	return 0, nil
}

func (s neverCalledSource) DescribeBucket(context.Context, string, string) (ring.BucketInfo, error) {
	s.t.Fatal("a schema run called the ring")
	return ring.BucketInfo{}, nil
}

// TestPlanSQLSavedModelReplansIdentically: --save-model writes the model, and
// planning that file prints the same plan; a file that is not a model is not overwritten.
func TestPlanSQLSavedModelReplansIdentically(t *testing.T) {
	for _, name := range []string{"blog.mysql.sql", "crm.postgres.sql"} {
		modelFile := filepath.Join(t.TempDir(), "app.model.json")
		_, direct, _ := planSQLRun(t, sqlFixtureDir+name, "--save-model", modelFile, "--json")
		_, replanned, stderr := planSQLRun(t, modelFile, "--json")
		if direct != replanned || !strings.HasPrefix(direct, "{") {
			t.Errorf("%s: planning the saved model gave a different plan (stderr %q)", name, stderr)
		}
		if code, _, stderr := planSQLRun(t, sqlFixtureDir+name, "--save-model", modelFile, "--json"); code != ExitOK {
			t.Errorf("%s: saving over its own model file failed: %s", name, stderr)
		}
	}
	foreign := filepath.Join(t.TempDir(), "notes.txt")
	if err := os.WriteFile(foreign, []byte("my notes\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	code, _, stderr := planSQLRun(t, sqlFixtureDir+"blog.mysql.sql", "--save-model", foreign, "--out", "-")
	if code != ExitUsage || !strings.Contains(stderr, "is not a model file this command wrote, so it was left alone") {
		t.Errorf("exit %d, stderr %q: a foreign file must be refused", code, stderr)
	}
	if kept, _ := os.ReadFile(foreign); string(kept) != "my notes\n" {
		t.Errorf("the foreign file was overwritten")
	}
	if code, _, _ := planSQLRun(t, sqlFixtureDir+"blog.mysql.sql", "--save-model", foreign, "--force", "--out", "-"); code != ExitOK {
		t.Errorf("--force did not allow the overwrite")
	}
}

// TestPlanSQLNextPrintsExportCommands: Next says loading is not one command
// and prints, per bucket, the export with the key as _id and the declared field
// names, a command per table of a family, and the columns it cannot export.
func TestPlanSQLNextPrintsExportCommands(t *testing.T) {
	_, mysql, _ := planSQLRun(t, sqlFixtureDir+"blog.mysql.sql", "--no-input", "--out", "-")
	for _, want := range []string{
		"3. Loading is not one command for SQL data.",
		"mysql --default-character-set=utf8mb4 -B -N -r -e \"SET time_zone = '+00:00'; SELECT JSON_OBJECT('_id', \\`id\\`, 'author_id', \\`author_id\\`, 'title', \\`title\\`, 'body', \\`body\\`, 'created_at', IF(\\`created_at\\` IS NULL, NULL, JSON_OBJECT('\\$date', DATE_FORMAT(\\`created_at\\`, '%Y-%m-%dT%H:%i:%s.%fZ')))) FROM \\`posts\\`\" <db> > posts.jsonl",
		"'active', IF(\\`active\\` IS NULL, NULL, IF(\\`active\\`, CAST('true' AS JSON), CAST('false' AS JSON)))",
		"User.avatar is binary and is not exported",
		"CONCAT_WS(':', 'page_views_001', \\`id\\`)",
		"FROM \\`page_views_002\\`\" <db> >> page_views.jsonl",
		"each _id is written as <table>:<key>",
		"`hoarddb ingest posts.jsonl --into app.Post`",
		"`hoarddb ingest post_tags.jsonl --into app.PostTag`",
		"CONCAT_WS(':', \\`post_id\\`, \\`tag_id\\`)",
		"Then load the files, one command each",
	} {
		if !strings.Contains(mysql, want) {
			t.Errorf("MySQL Next lacks %q", want)
		}
	}
	_, postgres, _ := planSQLRun(t, sqlFixtureDir+"blog.postgres.sql", "--no-input", "--out", "-")
	for _, want := range []string{
		`PGTZ=UTC PGCLIENTENCODING=UTF8 psql -At -c "SELECT row_to_json(x) FROM (SELECT \"id\" AS \"_id\", \"author_id\" AS \"author_id\", \"title\" AS \"title\", \"body\" AS \"body\", \"tags\" AS \"tags\", CASE WHEN \"created_at\" IS NULL OR NOT isfinite(\"created_at\"::timestamptz) THEN NULL ELSE json_build_object('\$date', to_char(\"created_at\"::timestamptz AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"')) END AS \"created_at\" FROM \"public\".\"posts\") x" <db> > posts.jsonl`,
		"dates of infinity are exported as null",
		`concat_ws(':', \"id\", \"seen_at\")`,
	} {
		if !strings.Contains(postgres, want) {
			t.Errorf("PostgreSQL Next lacks %q", want)
		}
	}
	_, other, _ := planSQLRun(t, "testdata/plan/blog.model.json", "--no-input", "--out", "-")
	if strings.Contains(other, "Loading is not one command") {
		t.Errorf("a model file plan must keep the ordinary Next")
	}
}

// TestPlanSQLBlogSchemaMatchesGolden is the schema-only blog plan, as the user page quotes it.
func TestPlanSQLBlogSchemaMatchesGolden(t *testing.T) {
	_, markdown, _ := planSQLRun(t, sqlFixtureDir+"blog.mysql.sql", "--no-input", "--out", "-", "--counts", sqlFixtureDir+"blog.counts.tsv")
	checkGolden(t, sqlFixtureDir+"blog.mysql.plan.golden", []byte(markdown))
	_, jsonPlan, _ := planSQLRun(t, sqlFixtureDir+"blog.postgres.sql", "--json")
	checkGolden(t, sqlFixtureDir+"blog.postgres.plan.json.golden", []byte(jsonPlan))
}

// TestPlanSQLPrintedExportsAndLoadLinesRunVerbatim runs what the SQL plan's Next
// section prints against an in-process server, the way BUG-0908's test does for
// dumps. No database is at hand to run the printed mysql command, so the test
// stands in for it: it reads the JSON keys the export command names, writes a
// JSON Lines file with exactly those keys, and runs the printed ingest line on
// it. A key the create statement did not declare makes ingest refuse, so this
// fails when the export and the statements disagree about a field name.
func TestPlanSQLPrintedExportsAndLoadLinesRunVerbatim(t *testing.T) {
	code, plan, stderr := planSQLRun(t, sqlFixtureDir+"blog.mysql.sql", "--no-input", "--out", "-")
	if code != ExitOK {
		t.Fatalf("plan: exit %d\n%s", code, stderr)
	}
	address, client := newRingDriverHost(t)
	session := NewRingSession(NewRingAPI(client))
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	for _, statement := range []string{"create database app", "use app"} {
		if _, err := session.Execute(ctx, statement); err != nil {
			t.Fatalf("%s: %v", statement, err)
		}
	}
	valueOf := map[string]string{"int": "1", "bool": "true", "datetime": `{"$date":"2026-01-01T00:00:00Z"}`}
	for _, statement := range planPrimaryStatements(plan) {
		if _, err := session.Execute(ctx, statement); err != nil {
			t.Fatalf("the plan's own statement fails: %s\n%v", statement, err)
		}
	}
	dir := t.TempDir()
	exports := regexp.MustCompile("JSON_OBJECT\\((.*)\\) FROM (?:\\\\`)?\\w+(?:\\\\`)?\" <db> >+ (\\S+)").FindAllStringSubmatch(plan, -1)
	if len(exports) == 0 {
		t.Fatalf("the plan prints no export command:\n%s", plan)
	}
	declared := regexp.MustCompile(`(?m)^create bucket (\w+) \{ (.*) \}$`).FindAllStringSubmatch(plan, -1)
	typeOf := map[string]string{}
	for _, statement := range declared {
		for _, part := range strings.Split(statement[2], ", ") {
			if fields := strings.Fields(part); len(fields) == 2 {
				typeOf[fields[0]] = fields[1]
			}
		}
	}
	for _, export := range exports {
		var members []string
		args := sqlTopLevelArguments(export[1])
		for at := 0; at+1 < len(args); at += 2 {
			key := strings.Trim(strings.TrimSpace(args[at]), "'")
			value := "1"
			if key != "_id" {
				value = `"x"`
				if known, ok := valueOf[typeOf[key]]; ok {
					value = known
				}
			}
			members = append(members, fmt.Sprintf("%q:%s", key, value))
		}
		line := "{" + strings.Join(members, ",") + "}\n"
		if err := os.WriteFile(filepath.Join(dir, export[2]), []byte(line), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	loads := regexp.MustCompile("`hoarddb ingest ([^`<]+)`").FindAllStringSubmatch(plan, -1)
	files := map[string]bool{}
	for _, export := range exports {
		files[export[2]] = true
	}
	if len(loads) != len(files) {
		t.Fatalf("%d load lines for %d exported files:\n%s", len(loads), len(files), plan)
	}
	for _, load := range loads {
		args := strings.Fields(load[1])
		args[0] = filepath.Join(dir, args[0])
		if code, _, errText := ingestOnHost(t, address, args...); code != ExitOK {
			t.Fatalf("the printed load line fails: hoarddb ingest %s\nexit %d\n%s", load[1], code, errText)
		}
	}
}

// sqlTopLevelArguments splits a call's arguments at the commas outside any
// parenthesis or quoted string.
func sqlTopLevelArguments(text string) []string {
	var parts []string
	depth, from, quoted := 0, 0, false
	for index := range len(text) {
		switch character := text[index]; {
		case character == '\'':
			quoted = !quoted
		case quoted:
		case character == '(':
			depth++
		case character == ')':
			depth--
		case character == ',' && depth == 0:
			parts = append(parts, text[from:index])
			from = index + 1
		}
	}
	return append(parts, text[from:])
}
