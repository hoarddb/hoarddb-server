package cli

import (
	"context"
	"encoding/json"
	"reflect"
	"sort"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-go/ring"
)

// resultFixture is a fake ring with database app and three buckets, the session already on app.
func resultFixture(t *testing.T) (*RingSession, *u52Fake, context.Context) {
	t.Helper()
	fake := newU52Fake()
	session := NewRingSession(fake)
	ctx := context.Background()
	for _, statement := range []string{"create database app", "create bucket Alpha in app { Name string }",
		"create bucket Beta in app { Name string }", "create bucket Gamma in app { Name string }"} {
		if _, err := session.Execute(ctx, statement); err != nil {
			t.Fatalf("%s: %v", statement, err)
		}
	}
	return session, fake, ctx
}

// resultKeys is the sorted key set of a result map.
func resultKeys(result map[string]any) []string {
	keys := make([]string, 0, len(result))
	for key := range result {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

// roundTrip encodes a result as the envelope does and decodes it, so the test sees what a script sees.
func roundTrip(t *testing.T, result map[string]any) map[string]any {
	t.Helper()
	if result == nil {
		t.Fatal("the statement produced no Result")
	}
	encoded, err := json.Marshal(result)
	if err != nil {
		t.Fatal(err)
	}
	var decoded map[string]any
	if err := json.Unmarshal(encoded, &decoded); err != nil {
		t.Fatal(err)
	}
	return decoded
}

func wantKeys(t *testing.T, label string, got map[string]any, want ...string) {
	t.Helper()
	sort.Strings(want)
	if keys := resultKeys(got); !reflect.DeepEqual(keys, want) {
		t.Fatalf("%s keys %v, want %v", label, keys, want)
	}
}

func TestJSONResultUse(t *testing.T) {
	session, _, ctx := resultFixture(t)
	output, err := session.Execute(ctx, "use app")
	if err != nil {
		t.Fatal(err)
	}
	result := roundTrip(t, output.Result)
	wantKeys(t, "use", result, "database")
	if result["database"] != "app" {
		t.Fatalf("database %v, want app", result["database"])
	}
}

func TestJSONResultShowDatabases(t *testing.T) {
	session, _, ctx := resultFixture(t)
	output, err := session.Execute(ctx, "show databases")
	if err != nil {
		t.Fatal(err)
	}
	result := roundTrip(t, output.Result)
	wantKeys(t, "show databases", result, "databases", "more")
	rows := result["databases"].([]any)
	if len(rows) != 1 {
		t.Fatalf("%d databases, want 1", len(rows))
	}
	row := rows[0].(map[string]any)
	wantKeys(t, "database row", row, "name", "id", "replication_factor")
	if row["name"] != "app" || row["id"] != "0000000000000010" || row["replication_factor"] != float64(1) {
		t.Fatalf("row %v, want app, the 16-hex id text prints and rf 1", row)
	}
	if result["more"] != false {
		t.Fatalf("more %v, want false", result["more"])
	}
}

func TestJSONResultShowBuckets(t *testing.T) {
	session, _, ctx := resultFixture(t)
	output, err := session.Execute(ctx, "show buckets in app")
	if err != nil {
		t.Fatal(err)
	}
	result := roundTrip(t, output.Result)
	wantKeys(t, "show buckets", result, "database", "buckets", "more")
	rows := result["buckets"].([]any)
	if len(rows) != 3 {
		t.Fatalf("%d buckets, want 3", len(rows))
	}
	row := rows[0].(map[string]any)
	wantKeys(t, "bucket row", row, "name", "id", "state")
	if !strings.Contains(output.Lines[3], row["id"].(string)) || len(row["id"].(string)) != 16 {
		t.Fatalf("id %v is not the 16-hex string text prints: %q", row["id"], output.Lines[3])
	}
}

func TestJSONResultEmptyListIsNotNull(t *testing.T) {
	session, fake, ctx := resultFixture(t)
	if _, err := session.Execute(ctx, "create database empty"); err != nil {
		t.Fatal(err)
	}
	_ = fake
	output, err := session.Execute(ctx, "show buckets in empty")
	if err != nil {
		t.Fatal(err)
	}
	encoded, _ := json.Marshal(output.Result)
	if !strings.Contains(string(encoded), `"buckets":[]`) {
		t.Fatalf("result %s, want an empty list, not null", encoded)
	}
}

func TestJSONResultStatus(t *testing.T) {
	session, fake, ctx := resultFixture(t)
	fake.node = ring.NodeDescription{NodeID: "node-a", UptimeMS: 312999, MemberState: "active", Members: 3, Voters: 3, Epoch: 4,
		Leader: "node-b", Serving: "ok", KeyID: "k1", ClusterIdentity: "c1", StateRange: "9-12", ClusterVersion: 12, PasswordKey: "held",
		RefusedPeers: []string{"node-z state_level 3"}, CatchUp: &ring.CatchUp{PairsBehind: 2, Held: 1, Seeding: 0, Checked: true}}
	output, err := session.Execute(ctx, "status")
	if err != nil {
		t.Fatal(err)
	}
	result := roundTrip(t, output.Result)
	wantKeys(t, "status", result, "node_id", "member_state", "epoch", "leader", "serving", "members", "voters", "uptime_seconds",
		"catch_up", "key_id", "cluster_identity", "state_range", "cluster_version", "password_key", "refused_peers")
	if result["uptime_seconds"] != float64(312) {
		t.Fatalf("uptime_seconds %v, want 312 (UptimeMS/1000)", result["uptime_seconds"])
	}
	wantKeys(t, "catch_up", result["catch_up"].(map[string]any), "pairs_behind", "held", "seeding", "checked", "caught_up")
}

func TestStatusOmitsCatchUpWhenAbsent(t *testing.T) {
	session, _, ctx := resultFixture(t)
	output, err := session.Execute(ctx, "status")
	if err != nil {
		t.Fatal(err)
	}
	result := roundTrip(t, output.Result)
	if _, present := result["catch_up"]; present {
		t.Fatalf("catch_up %v present although the server sent none: nil means \"did not say\", never false", result["catch_up"])
	}
	wantKeys(t, "status without optional facts", result, "node_id", "member_state", "epoch", "leader", "serving", "members", "voters",
		"uptime_seconds", "refused_peers")
	if peers, ok := result["refused_peers"].([]any); !ok || len(peers) != 0 {
		t.Fatalf("refused_peers %v, want []", result["refused_peers"])
	}
}

func TestShowBucketsPageCursor(t *testing.T) {
	session, _, ctx := resultFixture(t)
	output, err := session.Execute(ctx, "show buckets in app limit 2")
	if err != nil {
		t.Fatal(err)
	}
	result := roundTrip(t, output.Result)
	hint := output.Lines[len(output.Lines)-1]
	if result["more"] != true || result["next_cursor"] == nil || !strings.HasSuffix(hint, "cursor "+result["next_cursor"].(string)) {
		t.Fatalf("result %v and hint %q disagree on the cursor", result, hint)
	}
	last, err := session.Execute(ctx, "show buckets in app limit 2 cursor "+result["next_cursor"].(string))
	if err != nil {
		t.Fatal(err)
	}
	if _, present := roundTrip(t, last.Result)["next_cursor"]; present {
		t.Fatal("the last page carries next_cursor")
	}
}

// TestResultLinesUnchanged pins the text of the four verbs, captured from next before 12.3.
func TestResultLinesUnchanged(t *testing.T) {
	cases := []struct {
		statement string
		want      []string
	}{
		{"use app", []string{"Switched to database 'app'"}},
		{"show databases", []string{"DATABASES", "---", "NAME  ID                REPLICATION", "app   0000000000000010  rf 1"}},
		{"show buckets", []string{"BUCKETS in app", "---", "NAME   ID                STATE", "Alpha  1f4a2c9b7de30015  active",
			"Beta   1f4a2c9b7de30015  active", "Gamma  1f4a2c9b7de30015  active"}},
		{"show buckets in app limit 2", []string{"BUCKETS in app", "---", "NAME   ID                STATE", "Alpha  1f4a2c9b7de30015  active",
			"Beta   1f4a2c9b7de30015  active", "more: show buckets in app limit 2 cursor 02"}},
		{"status", []string{"Node:    node-a (active)", "Epoch:   1", "Leader:  node-a", "Serving: ok", "Voters:  1 of 1 members",
			"This node is the only member of its cluster. Add others with 'join <node>@<addr>' (for example 'join node2@node2:4433')."}},
	}
	for _, tc := range cases {
		session, _, ctx := resultFixture(t)
		if _, err := session.Execute(ctx, "use app"); err != nil {
			t.Fatal(err)
		}
		output, err := session.Execute(ctx, tc.statement)
		if err != nil {
			t.Fatalf("%s: %v", tc.statement, err)
		}
		if !reflect.DeepEqual(output.Lines, tc.want) {
			t.Errorf("%s lines %#v, want %#v", tc.statement, output.Lines, tc.want)
		}
	}
}

// jsonObjects decodes each write of a --json run.
func jsonObjects(t *testing.T, writes []string) []map[string]any {
	t.Helper()
	objects := make([]map[string]any, 0, len(writes))
	for _, write := range writes {
		var object map[string]any
		if err := json.Unmarshal([]byte(write), &object); err != nil {
			t.Fatalf("decoding %q: %v", write, err)
		}
		objects = append(objects, object)
	}
	return objects
}

// TestJSONRunUseThenShowBuckets: two statements, two objects, each with its own index and result.
func TestJSONRunUseThenShowBuckets(t *testing.T) {
	live := u52LiveServer(t)
	setup := runOneShotArgs(t, live, "", "-c", "create database app", "-c", "create bucket Alpha in app { Name string }")
	if setup.status != 0 {
		t.Fatalf("setup: %+v", setup)
	}
	got := runJSONWith(t, nil, "", "-insecure", "-address", live, "-user", "root", "-password="+u80RootPassword, "--json",
		"-c", "use app", "-c", "show buckets", "-c", "status", "-c", "show databases")
	if got.status != 0 {
		t.Fatalf("status %d, stderr %q, stdout %q", got.status, got.stderr, got.stdout.writes)
	}
	objects := jsonObjects(t, got.stdout.writes)
	if len(objects) != 4 {
		t.Fatalf("%d objects %q, want 4", len(objects), got.stdout.writes)
	}
	for i, object := range objects {
		if object["index"] != float64(i+1) || object["ok"] != true || object["result"] == nil {
			t.Fatalf("object %d = %v, want index %d, ok, a result", i, object, i+1)
		}
	}
	if objects[0]["result"].(map[string]any)["database"] != "app" {
		t.Fatalf("use result %v", objects[0]["result"])
	}
	buckets := objects[1]["result"].(map[string]any)
	if buckets["database"] != "app" || len(buckets["buckets"].([]any)) != 1 {
		t.Fatalf("show buckets result %v, want app with Alpha", buckets)
	}
	if _, has := objects[2]["result"].(map[string]any)["node_id"]; !has {
		t.Fatalf("status result %v has no node_id", objects[2]["result"])
	}
}

// TestJSONRunStatementFailureKeepsItsIndex: a failing core statement is an error object, exit as text.
func TestJSONRunStatementFailureKeepsItsIndex(t *testing.T) {
	live := u52LiveServer(t)
	got := runJSONWith(t, nil, "", "-insecure", "-address", live, "-user", "root", "-password="+u80RootPassword, "--json",
		"-c", "show databases", "-c", "show buckets in nope")
	objects := jsonObjects(t, got.stdout.writes)
	if got.status != ExitRefused || len(objects) != 2 || objects[1]["index"] != float64(2) || objects[1]["ok"] != false || objects[1]["error"] == nil {
		t.Fatalf("status %d objects %q", got.status, got.stdout.writes)
	}
	if !strings.Contains(got.stderr, "nope") {
		t.Fatalf("stderr %q lost the text line", got.stderr)
	}
}

// TestJSONResultStringEqualToSecretIsRedacted: a database named like a registered value must not leave
// in a result. It is built through the session and writeObject with no server, so it cannot skip.
func TestJSONResultStringEqualToSecretIsRedacted(t *testing.T) {
	secretName := "dbpassword-SECRET-99"
	session, _, ctx := resultFixture(t)
	if _, err := session.Execute(ctx, "create database "+secretName); err != nil {
		t.Fatal(err)
	}
	output, err := session.Execute(ctx, "show databases")
	if err != nil {
		t.Fatal(err)
	}
	secrets := newSecretSet()
	secrets.Add(secretName)
	var out strings.Builder
	if err := writeObject(&out, secrets, envelopeObject{FormatVersion: 1, Index: 1, Origin: "-c", OK: true, Result: output.Result}); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(out.String(), secretName) || !strings.Contains(out.String(), "[REDACTED]") {
		t.Fatalf("object %q: want the database name replaced", out.String())
	}
}

// TestRedactResultStructuredLayer calls redactResult alone, so the line layer cannot mask a gap in it.
func TestRedactResultStructuredLayer(t *testing.T) {
	secrets := newSecretSet()
	secrets.Add("topsecret-value-77")
	const leaky = "x-topsecret-value-77-y"
	cases := map[string]any{
		"string":        leaky,
		"nested map":    map[string]any{"outer": map[string]any{"inner": leaky}},
		"map key":       map[string]any{leaky: 1},
		"map slice":     []map[string]any{{"name": leaky}},
		"string slice":  []string{leaky},
		"any slice":     []any{leaky, map[string]any{"k": leaky}},
		"slice in map":  map[string]any{"rows": []string{leaky}},
		"number passes": 7,
	}
	for name, input := range cases {
		encoded, err := json.Marshal(redactResult(secrets, input))
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(string(encoded), "topsecret-value-77") {
			t.Errorf("%s: structured layer left the secret: %s", name, encoded)
		}
	}
}

// jsonRefusedRuns: a run holding a statement with no result yet is refused whole, before any dial.
func TestJSONRefusedVerbRefusesTheWholeRun(t *testing.T) {
	cases := []struct {
		name       string
		statements []string
		index      float64
	}{
		{"refused last", []string{"use zz", "create bucket B in zz { Name string }", "show users"}, 3},
		{"refused first", []string{"show users", "use zz", "show buckets"}, 1},
		{"refused middle", []string{"use zz", "describe database zz", "show buckets"}, 2},
		{"two refused, first reported", []string{"use zz", "drop database q", "show users"}, 2},
		{"refused after DDL", []string{"create database zz", "create bucket B in zz { Name string }", "drop bucket B in zz", "nodes"}, 4},
	}
	for _, tc := range cases {
		args := []string{"-insecure", "-address", "127.0.0.1:1", "-user", "root", "-password=" + u80RootPassword, "--json"}
		for _, statement := range tc.statements {
			args = append(args, "-c", statement)
		}
		got := runJSONWith(t, nil, "", args...)
		objects := jsonObjects(t, got.stdout.writes)
		if got.status != ExitUsage || len(objects) != 1 || objects[0]["index"] != tc.index || objects[0]["ok"] != false {
			t.Errorf("%s: status %d (want %d, a dial would be %d), objects %q", tc.name, got.status, ExitUsage, ExitConnect, got.stdout.writes)
			continue
		}
		if code := objects[0]["error"].(map[string]any)["code"]; code != "JSON_UNSUPPORTED" {
			t.Errorf("%s: code %v", tc.name, code)
		}
	}
}

// TestJSONBucketIDKeepsLeadingZeros: %x would drop them and the id would no longer equal the text one.
func TestJSONBucketIDKeepsLeadingZeros(t *testing.T) {
	session, fake, ctx := resultFixture(t)
	fake.buckets["app.Alpha"].info.ID = 0xabc
	output, err := session.Execute(ctx, "show buckets in app")
	if err != nil {
		t.Fatal(err)
	}
	id := roundTrip(t, output.Result)["buckets"].([]any)[0].(map[string]any)["id"]
	if id != "0000000000000abc" {
		t.Fatalf("id %v, want 0000000000000abc", id)
	}
}

// TestStatusOmitsLeaderWhenNone: with no leader the key is absent (owner, 2026-12-13); with one it is a non-empty string.
func TestStatusOmitsLeaderWhenNone(t *testing.T) {
	session, fake, ctx := resultFixture(t)
	fake.node = ring.NodeDescription{NodeID: "node-a", MemberState: "active", Members: 3, Voters: 3, Epoch: 2, Serving: "no_quorum"}
	output, err := session.Execute(ctx, "status")
	if err != nil {
		t.Fatal(err)
	}
	if _, present := roundTrip(t, output.Result)["leader"]; present {
		t.Fatalf("leader present with none known: %v", output.Result)
	}
	fake.node.Leader = "node-b"
	output, err = session.Execute(ctx, "status")
	if err != nil {
		t.Fatal(err)
	}
	if leader, _ := roundTrip(t, output.Result)["leader"].(string); leader != "node-b" {
		t.Fatalf("leader %q, want node-b", leader)
	}
}

// TestJSONRefusalOrderAndExit: the refused statement nearest the front is the one reported, whatever follows
// it, the exit code is usage, and the dial (exit 6) never happens.
func TestJSONRefusalOrderAndExit(t *testing.T) {
	for _, tc := range []struct {
		statements []string
		index      float64
		verb       string
	}{
		{[]string{"show users", "drop database q", "nodes"}, 1, "show users"},
		{[]string{"use zz", "drop database q", "show users"}, 2, "drop database"},
		{[]string{"use zz", "show buckets", "nodes"}, 3, "nodes"},
	} {
		args := []string{"-insecure", "-address", "127.0.0.1:1", "-user", "root", "-password=" + u80RootPassword, "--json"}
		for _, statement := range tc.statements {
			args = append(args, "-c", statement)
		}
		got := runJSONWith(t, nil, "", args...)
		objects := jsonObjects(t, got.stdout.writes)
		if got.status != ExitUsage || len(objects) != 1 || objects[0]["index"] != tc.index ||
			!strings.Contains(objects[0]["error"].(map[string]any)["message"].(string), tc.verb) {
			t.Errorf("%v: status %d, objects %q", tc.statements, got.status, got.stdout.writes)
		}
	}
}
