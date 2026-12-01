package cli

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"
)

// profileFixtureLiterals are the values the synthetic profile holds. They are
// distinctive on purpose, so a test can search every output for them: none may
// appear, because a real profile's values are personal data.
var profileFixtureLiterals = []string{
	"ada.lovelace@example.test", "post-7f3a91", "post-0c55d2", "user-5521b", "user-9d04e",
	"Q-mailqueue-4471", "Q-render-9020", "board-zeta-31", "Gretchen Hopperfield", "NZ-literal-country",
	"job-literal-8842", "comment-literal-body-31337",
}

// profileDoc is one system.profile document in the 5.x shape.
func profileFixtureDoc(operation, namespace string, command bson.D) bson.D {
	return bson.D{{Key: "op", Value: operation}, {Key: "ns", Value: namespace}, {Key: "command", Value: command},
		{Key: "millis", Value: int32(3)}, {Key: "planSummary", Value: "COLLSCAN"}}
}

func profileFixtureFind(coll string, filter, sort bson.D, limit int64) bson.D {
	command := bson.D{{Key: "find", Value: coll}, {Key: "filter", Value: filter}}
	if sort != nil {
		command = append(command, bson.E{Key: "sort", Value: sort})
	}
	if limit > 0 {
		command = append(command, bson.E{Key: "limit", Value: limit})
	}
	return profileFixtureDoc("query", "app."+coll, append(command, bson.E{Key: "$db", Value: "app"}))
}

// profileFixtureDocuments is the synthetic profile: a blog's reads and writes,
// two queues, an owner-scoped ordered read ten times, and the shapes the
// converter refuses. Document numbers below count from 1, in this order.
func profileFixtureDocuments() []bson.D {
	var documents []bson.D
	documents = append(documents, profileFixtureFind("posts", bson.D{{Key: "_id", Value: "post-7f3a91"}}, nil, 1)) // 1: get
	for range 10 {                                                                                                 // 2-11: owner-scoped ordered read
		documents = append(documents, profileFixtureFind("comments", bson.D{{Key: "post_id", Value: "post-0c55d2"}}, bson.D{{Key: "ts", Value: int32(1)}}, 20))
	}
	documents = append(documents, profileFixtureFind("comments", bson.D{{Key: "author_id", Value: "user-5521b"}}, bson.D{{Key: "ts", Value: int32(-1)}}, 10)) // 12
	for range 3 {                                                                                                                                             // 13-15: insert
		documents = append(documents, profileFixtureDoc("insert", "app.comments", bson.D{{Key: "insert", Value: "comments"},
			{Key: "documents", Value: bson.A{bson.D{{Key: "body", Value: "comment-literal-body-31337"}, {Key: "author_id", Value: "user-9d04e"}}}}}))
	}
	documents = append(documents,
		profileFixtureDoc("update", "app.users", bson.D{{Key: "update", Value: "users"}, {Key: "updates", Value: bson.A{bson.D{
			{Key: "q", Value: bson.D{{Key: "_id", Value: "user-5521b"}}},
			{Key: "u", Value: bson.D{{Key: "$set", Value: bson.D{{Key: "email", Value: "ada.lovelace@example.test"}}}, {Key: "$inc", Value: bson.D{{Key: "logins", Value: int32(1)}}}}}}}}}), // 16
		profileFixtureDoc("remove", "app.comments", bson.D{{Key: "delete", Value: "comments"}, {Key: "deletes", Value: bson.A{bson.D{
			{Key: "q", Value: bson.D{{Key: "_id", Value: "comment-literal-body-31337"}}}, {Key: "limit", Value: int32(1)}}}}}), // 17
	)
	for range 5 { // 18-22: a queue consumed oldest first
		documents = append(documents, profileFixtureDoc("command", "app.jobs", bson.D{{Key: "findAndModify", Value: "jobs"},
			{Key: "query", Value: bson.D{{Key: "queue", Value: "Q-mailqueue-4471"}}}, {Key: "sort", Value: bson.D{{Key: "enqueued_at", Value: int32(1)}}},
			{Key: "remove", Value: true}}))
	}
	documents = append(documents,
		profileFixtureDoc("command", "app.tasks", bson.D{{Key: "findAndModify", Value: "tasks"}, // 23: a priority queue
			{Key: "query", Value: bson.D{{Key: "queue", Value: "Q-render-9020"}}}, {Key: "sort", Value: bson.D{{Key: "priority", Value: int32(-1)}}},
			{Key: "update", Value: bson.D{{Key: "$set", Value: bson.D{{Key: "state", Value: "running"}}}}}}),
		profileFixtureDoc("command", "app.comments", bson.D{{Key: "aggregate", Value: "comments"}, {Key: "pipeline", Value: bson.A{ // 24
			bson.D{{Key: "$match", Value: bson.D{{Key: "post_id", Value: "post-0c55d2"}}}},
			bson.D{{Key: "$sort", Value: bson.D{{Key: "ts", Value: int32(-1)}}}},
			bson.D{{Key: "$limit", Value: int32(5)}}}}}),
		profileFixtureDoc("command", "app.scores", bson.D{{Key: "aggregate", Value: "scores"}, {Key: "pipeline", Value: bson.A{ // 25
			bson.D{{Key: "$match", Value: bson.D{{Key: "board", Value: "board-zeta-31"}}}},
			bson.D{{Key: "$group", Value: bson.D{{Key: "_id", Value: "$player"}, {Key: "best", Value: bson.D{{Key: "$max", Value: "$score"}}}}}}}}}),
		profileFixtureDoc("command", "app.users", bson.D{{Key: "count", Value: "users"}, {Key: "query", Value: bson.D{{Key: "country", Value: "NZ-literal-country"}}}}), // 26
		profileFixtureFind("scores", bson.D{{Key: "board", Value: "board-zeta-31"}, {Key: "score", Value: bson.D{{Key: "$gte", Value: int32(100)}}}}, nil, 10),          // 27
		profileFixtureFind("users", bson.D{{Key: "name", Value: bson.D{{Key: "$regex", Value: "^Gretchen Hopperfield"}}}}, nil, 0),                                      // 28
		profileFixtureDoc("getmore", "app.comments", bson.D{{Key: "getMore", Value: int64(77123)}, {Key: "collection", Value: "comments"}}),                             // 29: refused
		profileFixtureDoc("command", "app.comments", bson.D{{Key: "aggregate", Value: "comments"}, {Key: "pipeline", Value: bson.A{ // 30: refused ($lookup)
			bson.D{{Key: "$lookup", Value: bson.D{{Key: "from", Value: "users"}, {Key: "localField", Value: "author_id"}, {Key: "foreignField", Value: "_id"}, {Key: "as", Value: "author"}}}}}}}),
		profileFixtureFind("users", bson.D{{Key: "$or", Value: bson.A{bson.D{{Key: "name", Value: "Gretchen Hopperfield"}}, bson.D{{Key: "email", Value: "ada.lovelace@example.test"}}}}}, nil, 0), // 31: refused
		profileFixtureDoc("command", "app.$cmd", bson.D{{Key: "hello", Value: int32(1)}}),                                                                                                          // 32: refused (not data)
		profileFixtureDoc("frobnicate", "app.users", bson.D{{Key: "frobnicate", Value: "job-literal-8842"}}),                                                                                       // 33: refused (unknown op)
		// 34 and 35 are the shape MongoDB itself writes: one statement directly under command.
		profileFixtureDoc("update", "app.users", bson.D{{Key: "q", Value: bson.D{{Key: "_id", Value: "user-9d04e"}}},
			{Key: "u", Value: bson.D{{Key: "$inc", Value: bson.D{{Key: "visits", Value: int32(1)}}}}}, {Key: "multi", Value: false}, {Key: "upsert", Value: false}}),
		profileFixtureDoc("remove", "app.comments", bson.D{{Key: "q", Value: bson.D{{Key: "post_id", Value: "post-7f3a91"}}}, {Key: "limit", Value: int32(0)}}),
	)
	return documents
}

// writeProfileFixture writes the fixture as a BSON file, the way mongodump does.
func writeProfileFixture(t *testing.T, path string) {
	t.Helper()
	var content []byte
	for _, document := range profileFixtureDocuments() {
		content = appendBSON(t, content, document)
	}
	if err := os.WriteFile(path, content, 0o600); err != nil {
		t.Fatal(err)
	}
}

// TestPlanTraceFromProfilerDump is spec T10: the converter maps the fixture of
// recorded operations to the trace lines of section 4.2.
func TestPlanTraceFromProfilerDump(t *testing.T) {
	profile := filepath.Join(t.TempDir(), "system.profile.bson")
	writeProfileFixture(t, profile)
	code, stdout, stderr := runPlanForTest(t, "", false, "trace-from-profile", profile)
	if code != ExitOK {
		t.Fatalf("exit %d\n%s", code, stderr)
	}
	want, err := os.ReadFile("testdata/plan/profile-blog.trace.jsonl")
	if err != nil {
		t.Fatal(err)
	}
	if stdout != string(want) {
		t.Fatalf("trace differs from testdata/plan/profile-blog.trace.jsonl\n got:\n%s\nwant:\n%s", stdout, want)
	}
	if _, err := LoadTrace(strings.NewReader(stdout), []string{"posts", "comments", "users", "jobs", "tasks", "scores"}); err != nil {
		t.Fatalf("the converter wrote a trace the advisor refuses: %v", err)
	}
}

// TestPlanProfileFixtureMatchesTheCommittedFile keeps the fixture under testdata
// the one the generator writes, so a reader can open it.
func TestPlanProfileFixtureMatchesTheCommittedFile(t *testing.T) {
	fresh := filepath.Join(t.TempDir(), "system.profile.bson")
	writeProfileFixture(t, fresh)
	generated, err := os.ReadFile(fresh)
	if err != nil {
		t.Fatal(err)
	}
	committed, err := os.ReadFile("testdata/plan/profile-blog.bson")
	if err != nil {
		t.Fatal(err)
	}
	if string(generated) != string(committed) {
		t.Fatal("testdata/plan/profile-blog.bson is not what writeProfileFixture writes; regenerate it")
	}
}

// TestPlanProfileQueuesComeOutAsConsumeTraces: a queue drained oldest first and a
// priority queue are takes, and the plan treats them as the consume pattern.
func TestPlanProfileQueuesComeOutAsConsumeTraces(t *testing.T) {
	profile := filepath.Join(t.TempDir(), "system.profile.bson")
	writeProfileFixture(t, profile)
	_, stdout, _ := runPlanForTest(t, "", false, "trace-from-profile", profile)
	for _, want := range []string{
		`{"op":"take","coll":"jobs","by":["queue"],"order":"oldest","weight":5}`,
		`{"op":"take","coll":"tasks","by":["queue"],"order":"priority:priority"}`,
	} {
		if !strings.Contains(stdout, want) {
			t.Errorf("trace lacks %s\n%s", want, stdout)
		}
	}
	if !strings.Contains(stdout, `"op":"list","coll":"comments","by":["post_id"],"sort":["ts:asc"],"limit":20,"weight":10`) {
		t.Errorf("the owner-scoped ordered read is not one weighted line:\n%s", stdout)
	}
}

// TestPlanProfileRefusesWhatItCannotDescribe: every refused document is named by
// its position in the file with the reason, on stderr.
func TestPlanProfileRefusesWhatItCannotDescribe(t *testing.T) {
	profile := filepath.Join(t.TempDir(), "system.profile.bson")
	writeProfileFixture(t, profile)
	_, _, stderr := runPlanForTest(t, "", false, "trace-from-profile", profile)
	for _, want := range []string{
		"profile document 29: refused: a getMore continues the find",
		"profile document 30: refused: the stage $lookup has no trace form",
		"profile document 31: refused: an $or filter has several access paths",
		`profile document 32: refused: the command "hello" is not an operation on data`,
		`profile document 33: refused: the operation "frobnicate" is not one this converter reads`,
		"refused 5",
	} {
		if !strings.Contains(stderr, want) {
			t.Errorf("stderr lacks %q\n%s", want, stderr)
		}
	}
}

// TestPlanProfileNeverWritesALiteral is the privacy guarantee: no value of any
// recorded operation reaches stdout, stderr or a written trace file.
func TestPlanProfileNeverWritesALiteral(t *testing.T) {
	dir := t.TempDir()
	profile := filepath.Join(dir, "system.profile.bson")
	writeProfileFixture(t, profile)
	traceFile := filepath.Join(dir, "app.trace.jsonl")
	_, stdout, stderr := runPlanForTest(t, "", false, "trace-from-profile", profile)
	_, fileStdout, fileStderr := runPlanForTest(t, "", false, "trace-from-profile", profile, "--out", traceFile)
	written, err := os.ReadFile(traceFile)
	if err != nil {
		t.Fatal(err)
	}
	everything := strings.Join([]string{stdout, stderr, fileStdout, fileStderr, string(written)}, "\n")
	for _, literal := range profileFixtureLiterals {
		if strings.Contains(everything, literal) {
			t.Errorf("the literal %q reached an output", literal)
		}
	}
	if strings.Contains(everything, "77123") {
		t.Error("a cursor id reached an output")
	}
}

// TestPlanProfileFeedsPlanTrace: the converted trace is accepted by --trace and
// turns the comments model into a trace-grade store field.
func TestPlanProfileFeedsPlanTrace(t *testing.T) {
	dir := t.TempDir()
	profile := filepath.Join(dir, "system.profile.bson")
	writeProfileFixture(t, profile)
	traceFile := filepath.Join(dir, "app.trace.jsonl")
	if code, _, stderr := runPlanForTest(t, "", false, "trace-from-profile", profile, "--out", traceFile); code != ExitOK {
		t.Fatalf("convert: exit %d\n%s", code, stderr)
	}
	model := `{"version":1,"source":"hand","kinds":[
	 {"name":"posts","documents":10,"sampled":10,"fields":[{"name":"_id","type":"string","present_permille":1000,"distinct_permille":1000}]},
	 {"name":"users","documents":10,"sampled":10,"fields":[{"name":"_id","type":"string","present_permille":1000,"distinct_permille":1000}]},
	 {"name":"jobs","documents":10,"sampled":10,"fields":[{"name":"_id","type":"string","present_permille":1000,"distinct_permille":1000},{"name":"queue","type":"string","present_permille":1000}]},
	 {"name":"tasks","documents":10,"sampled":10,"fields":[{"name":"_id","type":"string","present_permille":1000,"distinct_permille":1000},{"name":"queue","type":"string","present_permille":1000}]},
	 {"name":"scores","documents":10,"sampled":10,"fields":[{"name":"_id","type":"string","present_permille":1000,"distinct_permille":1000}]},
	 {"name":"comments","documents":100,"sampled":100,"fields":[{"name":"_id","type":"string","present_permille":1000,"distinct_permille":1000},
	  {"name":"post_id","type":"string","present_permille":1000,"ref":{"to":"posts","resolve_permille":1000}},
	  {"name":"author_id","type":"string","present_permille":1000,"ref":{"to":"users","resolve_permille":1000}},
	  {"name":"ts","type":"datetime","present_permille":1000}]}]}`
	modelFile := filepath.Join(dir, "model.json")
	if err := os.WriteFile(modelFile, []byte(model), 0o600); err != nil {
		t.Fatal(err)
	}
	code, stdout, stderr := runPlanForTest(t, "", false, modelFile, "--trace", traceFile, "--no-input", "--out", "-")
	if code != ExitOK {
		t.Fatalf("plan: exit %d\n%s", code, stderr)
	}
	if !strings.Contains(stdout, "trace: ") {
		t.Fatalf("the plan does not read the trace:\n%s", stdout)
	}
}

// TestPlanProfileReadsTheDirectStatementShape: the profiler writes one entry per
// update or delete statement, with {q, u} or {q, limit} directly under command.
// The filter and the $inc must survive, as they do in the batch form.
func TestPlanProfileReadsTheDirectStatementShape(t *testing.T) {
	profile := filepath.Join(t.TempDir(), "direct.bson")
	var content []byte
	content = appendBSON(t, content, profileFixtureDoc("update", "app.users", bson.D{{Key: "q", Value: bson.D{{Key: "_id", Value: "user-5521b"}}},
		{Key: "u", Value: bson.D{{Key: "$inc", Value: bson.D{{Key: "logins", Value: int32(1)}}}}}, {Key: "multi", Value: false}, {Key: "upsert", Value: false}}))
	content = appendBSON(t, content, profileFixtureDoc("remove", "app.users", bson.D{{Key: "q", Value: bson.D{{Key: "session", Value: "Q-render-9020"}}}, {Key: "limit", Value: int32(0)}}))
	if err := os.WriteFile(profile, content, 0o600); err != nil {
		t.Fatal(err)
	}
	code, stdout, stderr := runPlanForTest(t, "", false, "trace-from-profile", profile)
	want := `{"op":"update","coll":"users","by":["_id"],"inc":["logins"]}` + "\n" + `{"op":"delete","coll":"users","by":["session"]}` + "\n"
	if code != ExitOK || stdout != want {
		t.Fatalf("exit %d\n got: %s\nwant: %s\nstderr: %s", code, stdout, want, stderr)
	}
}

// TestPlanProfileNeedsOneDatabase: a profile of two databases is refused with the
// names and the flag, because a trace names collections.
func TestPlanProfileNeedsOneDatabase(t *testing.T) {
	profile := filepath.Join(t.TempDir(), "system.profile.bson")
	var content []byte
	content = appendBSON(t, content, profileFixtureFind("posts", bson.D{{Key: "_id", Value: "x"}}, nil, 1))
	other := profileFixtureFind("posts", bson.D{{Key: "_id", Value: "x"}}, nil, 1)
	other[1].Value = "audit.posts"
	content = appendBSON(t, content, other)
	if err := os.WriteFile(profile, content, 0o600); err != nil {
		t.Fatal(err)
	}
	code, _, stderr := runPlanForTest(t, "", false, "trace-from-profile", profile)
	if code != ExitUsage || !strings.Contains(stderr, "app, audit") || !strings.Contains(stderr, "--db app") {
		t.Fatalf("exit %d\n%s", code, stderr)
	}
	code, stdout, _ := runPlanForTest(t, "", false, "trace-from-profile", profile, "--db", "audit")
	if code != ExitOK || !strings.Contains(stdout, `"coll":"posts"`) {
		t.Fatalf("--db audit: exit %d, %s", code, stdout)
	}
}

// TestPlanProfileRefusesToOverwrite: --out never replaces a file without --force.
func TestPlanProfileRefusesToOverwrite(t *testing.T) {
	dir := t.TempDir()
	profile := filepath.Join(dir, "system.profile.bson")
	writeProfileFixture(t, profile)
	existing := filepath.Join(dir, "keep.jsonl")
	if err := os.WriteFile(existing, []byte("mine\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	code, _, stderr := runPlanForTest(t, "", false, "trace-from-profile", profile, "--out", existing)
	content, _ := os.ReadFile(existing)
	if code != ExitUsage || string(content) != "mine\n" || !strings.Contains(stderr, "--force") {
		t.Fatalf("exit %d, file %q, stderr %s", code, content, stderr)
	}
}

// TestPlanProfileNoFileIsUsage: no file prints the usage with its example, and a
// file of only refused operations refuses as a whole and names each document.
func TestPlanProfileNoFileIsUsage(t *testing.T) {
	code, _, stderr := runPlanForTest(t, "", false, "trace-from-profile")
	if code != ExitUsage || !strings.Contains(stderr, "mongodump --db app --collection system.profile") {
		t.Fatalf("exit %d\n%s", code, stderr)
	}
	profile := filepath.Join(t.TempDir(), "only-refused.bson")
	content := appendBSON(t, nil, profileFixtureDoc("getmore", "app.comments", bson.D{{Key: "getMore", Value: int64(1)}}))
	if err := os.WriteFile(profile, content, 0o600); err != nil {
		t.Fatal(err)
	}
	code, _, stderr = runPlanForTest(t, "", false, "trace-from-profile", profile)
	if code != ExitUsage || !strings.Contains(stderr, "no operation in") || !strings.Contains(stderr, "profile document 1: refused") {
		t.Fatalf("exit %d\n%s", code, stderr)
	}
}

// TestPlanProfileReadsStandardInput: ingest's missing-file hint says to pass '-',
// so the converter accepts it and reads the same trace as from the file.
func TestPlanProfileReadsStandardInput(t *testing.T) {
	profile := filepath.Join(t.TempDir(), "system.profile.bson")
	writeProfileFixture(t, profile)
	content, err := os.ReadFile(profile)
	if err != nil {
		t.Fatal(err)
	}
	code, stdout, stderr := runPlanForTest(t, string(content), false, "trace-from-profile", "-")
	want, err := os.ReadFile("testdata/plan/profile-blog.trace.jsonl")
	if err != nil {
		t.Fatal(err)
	}
	if code != ExitOK || stdout != string(want) {
		t.Fatalf("exit %d\n%s\n%s", code, stdout, stderr)
	}
}
