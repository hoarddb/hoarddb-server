package cli

import (
	"bytes"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"
)

// sqlFixtureModel reads a fixture and builds its model with no counts.
func sqlFixtureModel(t *testing.T, name string, dialect sqlDialect, counts map[string]int64) *PlanModel {
	t.Helper()
	model, err := sqlSchemaModel(sqlModelRequest{schema: readSQLFixture(t, name, dialect), counts: counts, maxBuckets: defaultMaxBuckets})
	if err != nil {
		t.Fatalf("model of %s: %v", name, err)
	}
	if err := ValidatePlanModel(model); err != nil {
		t.Fatalf("model of %s does not validate: %v", name, err)
	}
	return model
}

func sqlModelKind(t *testing.T, model *PlanModel, name string) ModelKind {
	t.Helper()
	kind, ok := planFindKind(model, name)
	if !ok {
		t.Fatalf("no kind %s; kinds are %s", name, planKindNames(model))
	}
	return kind
}

func sqlModelField(t *testing.T, kind ModelKind, name string) ModelField {
	t.Helper()
	for _, field := range kind.Fields {
		if field.Name == name {
			return field
		}
	}
	t.Fatalf("kind %s has no field %s", kind.Name, name)
	return ModelField{}
}

func sqlHasNote(model *PlanModel, fragment string) bool {
	return slices.ContainsFunc(model.Notes, func(note string) bool { return strings.Contains(note, fragment) })
}

// TestSQLSchemaMapsTypesKeysAndFamilies is the section 4.1 table on the blog
// schema in both dialects: the key becomes _id, a unique column is distinct,
// types map to the model's words, numbered tables become one kind, and a
// composite key gets no _id and a note.
func TestSQLSchemaMapsTypesKeysAndFamilies(t *testing.T) {
	for _, tc := range []struct {
		file    string
		dialect sqlDialect
		kinds   string
	}{
		{"blog.mysql.sql", sqlMySQL, "comments,page_views,post_tags,posts,tags,users"},
		{"blog.postgres.sql", sqlPostgres, "comments,page_views,post_tags,posts,tags,users"},
	} {
		t.Run(tc.file, func(t *testing.T) {
			model := sqlFixtureModel(t, tc.file, tc.dialect, nil)
			if model.Source != "sql" || model.Version != PlanModelVersion {
				t.Fatalf("model is source %q version %d, want sql and %d", model.Source, model.Version, PlanModelVersion)
			}
			if got := planKindNames(model); got != tc.kinds {
				t.Fatalf("kinds %s, want %s", got, tc.kinds)
			}
			users := sqlModelKind(t, model, "users")
			if id := sqlModelField(t, users, "_id"); id.Type != "int" || id.DistinctPermille != 1000 || id.PresentPermille != 1000 {
				t.Errorf("users._id is %+v, want an int present and distinct in 1000 per mille", id)
			}
			if users.Fields[0].Name != "_id" {
				t.Errorf("users fields start with %s, want _id first", users.Fields[0].Name)
			}
			if email := sqlModelField(t, users, "email"); email.Type != "string" || email.DistinctPermille != 1000 {
				t.Errorf("users.email is %+v, want a distinct string (it has a UNIQUE key)", email)
			}
			if name := sqlModelField(t, users, "name"); name.DistinctPermille != 0 {
				t.Errorf("users.name is distinct %d, want 0: nothing says it is unique", name.DistinctPermille)
			}
			if got := sqlModelField(t, users, "active").Type; got != "bool" {
				t.Errorf("users.active is %s, want bool", got)
			}
			if got := sqlModelField(t, users, "avatar").Type; got != "binary" {
				t.Errorf("users.avatar is %s, want binary", got)
			}
			if got := sqlModelField(t, users, "created_at").Type; got != "datetime" {
				t.Errorf("users.created_at is %s, want datetime", got)
			}
			if !sqlHasNote(model, "users.avatar may hold large bytes; a schema does not say how large") {
				t.Errorf("no large-bytes note; notes: %q", model.Notes)
			}
			postTags := sqlModelKind(t, model, "post_tags")
			for _, field := range postTags.Fields {
				if field.Name == "_id" {
					t.Errorf("post_tags has a composite key and must have no _id")
				}
			}
			if !sqlHasNote(model, "post_tags has the composite key (post_id, tag_id): the bucket needs one text key; join them in the export") {
				t.Errorf("no composite-key note; notes: %q", model.Notes)
			}
			if !slices.Equal(sqlModelKind(t, model, "posts").Indexes[0], []string{"author_id", "created_at"}) {
				t.Errorf("posts indexes %v, want the author index first", sqlModelKind(t, model, "posts").Indexes)
			}
			for _, kind := range model.Kinds {
				if kind.Documents != 0 || kind.Sampled != 0 {
					t.Errorf("%s has %d documents (%d sampled) with no --counts, want 0", kind.Name, kind.Documents, kind.Sampled)
				}
			}
		})
	}

	model := sqlFixtureModel(t, "blog.mysql.sql", sqlMySQL, nil)
	if !sqlHasNote(model, "2 tables of one shape (page_views_001, page_views_002) are read as one kind page_views") {
		t.Errorf("no family note; notes: %q", model.Notes)
	}
	if got := sqlModelField(t, sqlModelKind(t, sqlFixtureModel(t, "blog.postgres.sql", sqlPostgres, nil), "posts"), "tags").Type; got != "array" {
		t.Errorf("a text[] column is %s, want array", got)
	}
}

// TestSQLKeyChoice covers the three other key cases of the spec table.
func TestSQLKeyChoice(t *testing.T) {
	schema, err := readSQLSchema(strings.NewReader(
		"CREATE TABLE a (code varchar(10) NOT NULL, label text, UNIQUE KEY (code));\n"+
			"CREATE TABLE b (x int, y int);\n"+
			"CREATE TABLE c (p varchar(5) NOT NULL UNIQUE, q varchar(5) NOT NULL UNIQUE);\n"), sqlMySQL)
	if err != nil {
		t.Fatal(err)
	}
	model, err := sqlSchemaModel(sqlModelRequest{schema: schema, maxBuckets: defaultMaxBuckets})
	if err != nil {
		t.Fatal(err)
	}
	if got := sqlModelField(t, sqlModelKind(t, model, "a"), "_id"); got.DistinctPermille != 1000 {
		t.Errorf("a: the one UNIQUE NOT NULL column must become _id, got %+v", got)
	}
	if !sqlHasNote(model, "a has no primary key; code is unique and not null, so it is read as _id") {
		t.Errorf("no note for the unique key chosen as _id: %q", model.Notes)
	}
	for _, name := range []string{"b", "c"} {
		for _, field := range sqlModelKind(t, model, name).Fields {
			if field.Name == "_id" {
				t.Errorf("%s must have no _id", name)
			}
		}
	}
	if !sqlHasNote(model, "b has no key at all: no _id, so the plan cannot name a key for its bucket") {
		t.Errorf("no note for a table with no key: %q", model.Notes)
	}
	if got := sqlModelField(t, sqlModelKind(t, model, "c"), "q").DistinctPermille; got != 1000 {
		t.Errorf("c.q has a UNIQUE key and must be distinct, got %d", got)
	}
}

// TestSQLReferenceEvidence checks that a reference says how it was found:
// declared by a foreign key, or inferred from the column name when the schema
// declares none, and that a column named like a reference but naming no table
// is listed, not guessed.
func TestSQLReferenceEvidence(t *testing.T) {
	refOf := func(model *PlanModel, kind, field string) *ModelRef {
		return sqlModelField(t, sqlModelKind(t, model, kind), field).Ref
	}
	for _, tc := range []struct {
		file    string
		dialect sqlDialect
	}{{"blog.mysql.sql", sqlMySQL}, {"blog.postgres.sql", sqlPostgres}} {
		model := sqlFixtureModel(t, tc.file, tc.dialect, nil)
		if ref := refOf(model, "posts", "author_id"); ref == nil || ref.To != "users" || ref.Evidence != "declared" || ref.ResolvePermille != 1000 {
			t.Errorf("%s: posts.author_id ref is %+v, want declared, to users, 1000 per mille", tc.file, ref)
		}
		if ref := refOf(model, "comments", "post_id"); ref == nil || ref.To != "posts" || ref.Evidence != "name" {
			t.Errorf("%s: comments.post_id ref is %+v, want inferred from the name, to posts", tc.file, ref)
		}
		if ref := refOf(model, "comments", "author_id"); ref != nil {
			t.Errorf("%s: comments.author_id names no table (author is not users) and must have no reference, got %+v", tc.file, ref)
		}
		if ref := refOf(model, "page_views", "post_id"); ref == nil || ref.To != "posts" {
			t.Errorf("%s: page_views.post_id ref is %+v, want a reference on the grouped kind", tc.file, ref)
		}
		if !sqlHasNote(model, "references are declared by a foreign key") {
			t.Errorf("no note counting the declared references: %q", model.Notes)
		}
		if !sqlHasNote(model, "comments.post_id -> posts") || !sqlHasNote(model, "columns named like a reference that name no table, so no reference is read: ") ||
			!sqlHasNote(model, "comments.author_id") {
			t.Errorf("%s: the notes do not name the inferred and the unresolved references: %q", tc.file, model.Notes)
		}
	}

	crm := sqlFixtureModel(t, "crm.mysql.sql", sqlMySQL, nil)
	if ref := refOf(crm, "activities", "contactId"); ref == nil || ref.To != "contacts" || ref.Evidence != "name" {
		t.Errorf("activities.contactId ref is %+v, want a camel-case name reference to contacts", ref)
	}
	if ref := refOf(crm, "account_grants", "group_id"); ref == nil || ref.To != "groups" {
		t.Errorf("account_grants.group_id ref is %+v, want groups (plural table, singular stem)", ref)
	}
	for _, kind := range crm.Kinds {
		for _, field := range kind.Fields {
			if field.Ref != nil && field.Ref.Evidence != "name" {
				t.Errorf("crm.mysql declares no foreign key, but %s.%s has evidence %q", kind.Name, field.Name, field.Ref.Evidence)
			}
		}
	}
	if ref := refOf(crm, "users", "_id"); ref != nil {
		t.Errorf("a primary key column must not be read as a reference, got %+v", ref)
	}

	bad := &PlanModel{Version: 1, Source: "sql", Kinds: []ModelKind{{Name: "a", Fields: []ModelField{
		{Name: "x", Type: "int", PresentPermille: 1000, Ref: &ModelRef{To: "a", ResolvePermille: 1000, Evidence: "guess"}}}}}}
	if err := ValidatePlanModel(bad); err == nil || !strings.Contains(err.Error(), `ref.evidence "guess"`) {
		t.Errorf("an unknown evidence word was accepted: %v", err)
	}
}

// TestSQLLinkTableBecomesModelLink: a table keyed by exactly two references
// with at most two other columns is a link, and a keyed table whose second
// key column is not a reference is not.
func TestSQLLinkTableBecomesModelLink(t *testing.T) {
	blog := sqlFixtureModel(t, "blog.postgres.sql", sqlPostgres, nil)
	want := ModelLink{Kind: "post_tags", A: "posts", B: "tags"}
	if !slices.Equal(blog.Links, []ModelLink{want}) {
		t.Errorf("blog links %+v, want %+v", blog.Links, want)
	}
	crm := sqlFixtureModel(t, "crm.mysql.sql", sqlMySQL, nil)
	if !slices.Equal(crm.Links, []ModelLink{{Kind: "group_members", A: "groups", B: "users"}}) {
		t.Errorf("crm links %+v, want group_members only: deal_lines is keyed by a reference and a line number", crm.Links)
	}
	signals := detectAll(blog, DefaultPlanThresholds())
	if slices.ContainsFunc(signals, func(signal PlanSignal) bool { return signal.Detector == "R-link-table" }) {
		t.Errorf("a link table with no trace must not fire the link-table rule, which needs both sides read")
	}
}

// TestSQLCountsFile covers --counts: estimates land on kinds, a family sums
// its tables, and a bad line is refused with its number.
func TestSQLCountsFile(t *testing.T) {
	counts, err := parseSQLCounts(strings.NewReader("users\t200\nPosts\t2000\npage_views_001\t10\npage_views_002\t5\nv_recent\tNULL\n\nghost\t1\n"))
	if err != nil {
		t.Fatal(err)
	}
	model := sqlFixtureModel(t, "blog.mysql.sql", sqlMySQL, counts)
	if got := sqlModelKind(t, model, "posts").Documents; got != 2000 {
		t.Errorf("posts has %d documents, want 2000 (names match without case)", got)
	}
	if got := sqlModelKind(t, model, "page_views").Documents; got != 15 {
		t.Errorf("page_views has %d documents, want 15 summed over its tables", got)
	}
	if got := sqlModelKind(t, model, "comments").Documents; got != 0 {
		t.Errorf("comments has %d documents, want 0 (not in the counts file)", got)
	}
	if !sqlHasNote(model, "--counts names tables the schema does not have, which are ignored: ghost") {
		t.Errorf("no note about an unknown table in the counts file: %q", model.Notes)
	}

	for _, line := range []string{"users", "users\tmany", "users\t-3", "\t4", "users\t1\t2"} {
		_, err := parseSQLCounts(strings.NewReader("posts\t1\n" + line + "\n"))
		var refusal *planRefusal
		if err == nil || !asPlanRefusal(err, &refusal) || refusal.message != `counts line 2: expected "<table><TAB><rows>"` ||
			refusal.fix != "Make the file with the command for your database in 'hoarddb plan --help'" {
			t.Errorf("counts line %q: got %v, want refusal R14 naming line 2", line, err)
		}
	}
}

// TestSQLModelFileRoundTrips: the model a schema builds is a model file the
// loader reads back unchanged, evidence and notes included, and a v1.1-style
// file with none of the new members still loads.
func TestSQLModelFileRoundTrips(t *testing.T) {
	model := sqlFixtureModel(t, "blog.mysql.sql", sqlMySQL, map[string]int64{"users": 5})
	encoded, err := json.MarshalIndent(model, "", " ")
	if err != nil {
		t.Fatal(err)
	}
	loaded, err := LoadPlanModel(bytes.NewReader(encoded))
	if err != nil {
		t.Fatalf("the model file does not load back: %v", err)
	}
	reencoded, err := json.MarshalIndent(loaded, "", " ")
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(encoded, reencoded) {
		t.Errorf("the model changed in a round trip")
	}
	if !strings.Contains(string(encoded), `"evidence": "declared"`) || !strings.Contains(string(encoded), `"source": "sql"`) {
		t.Errorf("the model file lacks the evidence or the source word:\n%s", encoded)
	}
	old := `{"version":1,"source":"dump","kinds":[{"name":"a","documents":1,"sampled":1,"fields":[{"name":"_id","type":"string","present_permille":1000}]}]}`
	if _, err := LoadPlanModel(strings.NewReader(old)); err != nil {
		t.Errorf("a file with none of the new members must still load: %v", err)
	}
}

// TestSQLMaxBuckets: more tables than --max-buckets is refused with the flag named.
func TestSQLMaxBuckets(t *testing.T) {
	schema := readSQLFixture(t, "blog.mysql.sql", sqlMySQL)
	_, err := sqlSchemaModel(sqlModelRequest{schema: schema, maxBuckets: 3})
	if err == nil || !strings.Contains(err.Error(), "6 tables is more than --max-buckets 3. Raise --max-buckets") {
		t.Errorf("got %v, want a refusal that names --max-buckets", err)
	}
}

func asPlanRefusal(err error, target **planRefusal) bool { return errors.As(err, target) }
