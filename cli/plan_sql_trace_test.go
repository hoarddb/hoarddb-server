package cli

import (
	"fmt"
	"slices"
	"strings"
	"testing"
)

const sqlTraceTestSchema = `
CREATE TABLE users (id int NOT NULL, email varchar(100) NOT NULL, name varchar(50), PRIMARY KEY (id), UNIQUE KEY users_email (email));
CREATE TABLE posts (id int NOT NULL, author_id int NOT NULL, title varchar(100), created_at datetime, status varchar(10), PRIMARY KEY (id),
  CONSTRAINT f1 FOREIGN KEY (author_id) REFERENCES users (id));
CREATE TABLE comments (id int NOT NULL, post_id int NOT NULL, user_id int NOT NULL, body text, created_at datetime, PRIMARY KEY (id),
  CONSTRAINT f2 FOREIGN KEY (post_id) REFERENCES posts (id), CONSTRAINT f3 FOREIGN KEY (user_id) REFERENCES users (id));
CREATE TABLE grants (id int NOT NULL, user_id int NOT NULL, post_id int NOT NULL, perm varchar(5), PRIMARY KEY (id),
  CONSTRAINT f4 FOREIGN KEY (user_id) REFERENCES users (id), CONSTRAINT f5 FOREIGN KEY (post_id) REFERENCES posts (id));
CREATE TABLE members (user_id int NOT NULL, post_id int NOT NULL, PRIMARY KEY (user_id, post_id),
  CONSTRAINT f6 FOREIGN KEY (user_id) REFERENCES users (id), CONSTRAINT f7 FOREIGN KEY (post_id) REFERENCES posts (id));
CREATE TABLE jobs (id int NOT NULL, queue varchar(20), status varchar(10), attempts int, PRIMARY KEY (id));
`

// sqlTraceCase is one statement with how often it ran and on which connection.
type sqlTraceCase struct {
	text    string
	session string
	count   int64
}

// sqlTraceOf builds the model of the schema, counts the statements and
// returns the trace the log makes of them, one line of text each.
func sqlTraceOf(t *testing.T, statements ...sqlTraceCase) ([]string, *PlanModel) {
	t.Helper()
	schema, err := readSQLSchema(strings.NewReader(sqlTraceTestSchema), sqlMySQL)
	if err != nil {
		t.Fatal(err)
	}
	model, err := sqlSchemaModel(sqlModelRequest{schema: schema, maxBuckets: defaultMaxBuckets})
	if err != nil {
		t.Fatal(err)
	}
	index := newSQLSchemaIndex(schema)
	workload := newSQLWorkload(index)
	workload.format = sqlLogGeneral
	for _, statement := range statements {
		count := max(statement.count, 1)
		workload.add(sqlLogStatement{text: statement.text, session: statement.session, count: count})
	}
	sqlApplyWorkload(model, index, workload, DefaultPlanThresholds())
	lines := make([]string, len(model.Trace))
	for position, line := range model.Trace {
		lines[position] = describeTraceLine(line)
	}
	return lines, model
}

func describeTraceLine(line TraceLine) string {
	parts := []string{line.Op + " " + line.Coll}
	add := func(format string, args ...any) { parts = append(parts, fmt.Sprintf(format, args...)) }
	if line.Op != "join" || len(line.By) > 0 {
		add("by=%v", line.By)
	}
	if len(line.Sort) > 0 {
		add("sort=%v", line.Sort)
	}
	for _, field := range []struct{ name, value string }{{"sort_from", line.SortFrom}, {"key", line.Key}, {"order", line.Order},
		{"atomic", line.AtomicWith}, {"vis", line.Visibility}} {
		if field.value != "" {
			add("%s=%s", field.name, field.value)
		}
	}
	if len(line.Filters) > 0 {
		names := make([]string, len(line.Filters))
		for position, filter := range line.Filters {
			names[position] = filter.Field
			if filter.Optional {
				names[position] += "?"
			}
		}
		add("filters=%v", names)
	}
	if len(line.Inc) > 0 {
		add("inc=%v", line.Inc)
	}
	if len(line.Guard) > 0 {
		add("guard=%v", line.Guard)
	}
	if line.Dynamic {
		add("dynamic")
	}
	if line.Substring {
		add("substring")
	}
	if line.Join != nil {
		add("join=%s/%s/%s", line.Join.To, line.Join.On, line.Join.Kind)
	}
	add("w=%d", line.Weight)
	return strings.Join(parts, " ")
}

// TestSQLShapeToTraceTable is spec section 5.2 row by row: each statement
// shape, with how often it ran, and the trace lines it makes.
func TestSQLShapeToTraceTable(t *testing.T) {
	cases := []struct {
		name       string
		statements []sqlTraceCase
		want       []string
	}{
		{"key read", []sqlTraceCase{{"select * from posts where id = ?", "", 3}}, []string{"get posts by=[_id] w=3"}},
		{"unique column read", []sqlTraceCase{{"select * from users where email = ?", "", 1}}, []string{"get users by=[email] w=1"}},
		{"newest first", []sqlTraceCase{{"select * from comments where post_id = ? order by created_at desc limit 10", "", 5}},
			[]string{"list comments by=[post_id] sort=[created_at:desc] sort_from=fixed w=5"}},
		{"range", []sqlTraceCase{{"select * from comments where post_id = ? and created_at between ? and ?", "", 1}},
			[]string{"range comments by=[post_id] key=created_at w=1"}},
		{"claim with skip locked", []sqlTraceCase{{"select * from jobs where queue = ? and status = ? order by id limit 1 for update skip locked", "", 1}},
			[]string{"take jobs by=[queue status] order=oldest w=1"}},
		{"claim by priority", []sqlTraceCase{{"select * from jobs where queue = ? order by attempts desc limit 1 for update", "", 1}},
			[]string{"take jobs by=[queue] order=priority:attempts w=1"}},
		{"delete through a locked subquery", []sqlTraceCase{{"delete from jobs where id = (select id from jobs where queue = ? order by id limit 1 for update)", "", 1}},
			[]string{"take jobs by=[queue] order=oldest w=1"}},
		{"update with order and limit", []sqlTraceCase{{"update jobs set status = ? where queue = ? order by id limit 1", "", 1}},
			[]string{"take jobs by=[queue] order=oldest w=1"}},
		{"insert", []sqlTraceCase{{"insert into posts (title) values (?)", "", 2}}, []string{"insert posts by=[] w=2"}},
		{"hand counter", []sqlTraceCase{{"update jobs set attempts = attempts + 1 where id = ?", "", 1}}, []string{"update jobs by=[_id] inc=[attempts] w=1"}},
		{"guarded update", []sqlTraceCase{{"update jobs set status = ? where id = ? and status = ?", "", 1}},
			[]string{"update jobs by=[_id] guard=map[status:?] w=1"}},
		{"like is a substring match", []sqlTraceCase{{"select * from posts where title like ?", "", 1}}, []string{"list posts by=[] substring w=1"}},
		{"count by parent", []sqlTraceCase{{"select count(*) from comments where post_id = ?", "", 1}}, []string{"aggregate comments by=[post_id] w=1"}},
		{"join on the far side's key", []sqlTraceCase{{"select * from comments c join users u on u.id = c.user_id where c.post_id = ?", "", 4}},
			[]string{"list comments by=[post_id] w=4", "join comments join=users/user_id/pk w=4"}},
		{"join on a non-key column", []sqlTraceCase{{"select * from posts p join comments c on c.post_id = p.id where p.author_id = ?", "", 1}},
			[]string{"list posts by=[author_id] w=1", "join posts join=comments/_id/nonkey w=1"}},
		{"sort by a joined column", []sqlTraceCase{{"select * from comments c join users u on u.id = c.user_id where c.post_id = ? order by u.name", "", 1}},
			[]string{"list comments by=[post_id] w=1", "join comments join=users/user_id/sort w=1"}},
		{"grouped join", []sqlTraceCase{{"select u.id, count(*) from users u join posts p on p.author_id = u.id group by u.id", "", 1}},
			[]string{"aggregate users by=[] w=1", "join users join=posts/_id/aggregate w=1"}},
		{"membership", []sqlTraceCase{{"select * from posts p join members m on m.post_id = p.id where m.user_id = ?", "", 1}},
			[]string{"list posts by=[] vis=membership w=1", "join posts vis=membership join=members/_id/visibility w=1"}},
		{"object grant with no container", []sqlTraceCase{{"select * from posts p join grants g on g.post_id = p.id where g.user_id = ?", "", 1}},
			[]string{"list posts by=[] vis=object_global w=1", "join posts vis=object_global join=grants/_id/visibility w=1"}},
		{"object grant with the container pinned", []sqlTraceCase{{"select * from posts p join grants g on g.post_id = p.id where g.user_id = ? and p.author_id = ?", "", 1}},
			[]string{"list posts by=[author_id] vis=object_scoped w=1", "join posts vis=object_scoped join=grants/_id/visibility w=1"}},
		{"grant read through a subquery", []sqlTraceCase{{"select * from posts where id in (select post_id from grants where user_id = ?)", "", 1}},
			[]string{"list posts by=[] vis=object_global w=1", "join posts vis=object_global join=grants/_id/visibility w=1"}},
		{"union across kinds", []sqlTraceCase{{"select id from posts union select id from users", "", 1}},
			[]string{"list posts by=[] w=1", "join posts join=users/union/nonkey w=1"}},
		{"multi-table delete", []sqlTraceCase{{"delete p from posts p join comments c on c.post_id = p.id where c.id = ?", "", 1}},
			[]string{"delete posts by=[] w=1", "join posts join=comments/(multi-table write)/nonkey w=1"}},
		{"a tag-like filter is not a permission", []sqlTraceCase{{"select * from posts p join members m on m.post_id = p.id where m.post_id = ?", "", 1}},
			[]string{"list posts by=[] w=1", "join posts join=members/_id/nonkey w=1"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, _ := sqlTraceOf(t, tc.statements...)
			if !slices.Equal(got, tc.want) {
				t.Errorf("trace:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(tc.want, "\n"))
			}
		})
	}
}

// TestSQLTransactionsMakeAtomicTraceLines: the writes of a committed
// transaction on one connection carry one group id, with the weight of the
// transactions, and their executions are not counted twice.
func TestSQLTransactionsMakeAtomicTraceLines(t *testing.T) {
	statements := []sqlTraceCase{}
	for range 3 {
		for _, text := range []string{"begin", "insert into posts (title) values ('a')", "insert into comments (post_id) values (1)", "commit"} {
			statements = append(statements, sqlTraceCase{text: text, session: "7"})
		}
	}
	statements = append(statements, sqlTraceCase{text: "insert into posts (title) values ('a')", count: 10})
	got, _ := sqlTraceOf(t, statements...)
	want := []string{"insert comments by=[] atomic=tx1 w=3", "insert posts by=[] w=10", "insert posts by=[] atomic=tx1 w=3"}
	if !slices.Equal(got, want) {
		t.Errorf("trace:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

// TestSQLFamiliesMakeOptionalFiltersAndClientSort: variation is what shows a
// filter is optional, a sort the client's, a grouping dynamic; a lookup of the
// same table by different keys is not a family.
func TestSQLFamiliesMakeOptionalFiltersAndClientSort(t *testing.T) {
	cases := []struct {
		name       string
		statements []string
		want       []string
	}{
		{"optional filters", []string{"select * from posts where author_id = ?", "select * from posts where author_id = ? and status = ?",
			"select * from posts where author_id = ? and title like ?", "select * from posts where author_id = ? and created_at > ?"},
			[]string{"list posts by=[author_id] filters=[created_at? status? title?] substring w=4"}},
		{"client sort", []string{"select * from posts where author_id = ? order by title", "select * from posts where author_id = ? order by created_at",
			"select * from posts where author_id = ? order by status", "select * from posts where author_id = ? order by title desc"},
			[]string{"list posts by=[author_id] sort=[created_at:asc status:asc title:asc title:desc] sort_from=client w=4"}},
		{"two variants are not a family", []string{"select * from posts where author_id = ?", "select * from posts where author_id = ? and status = ?"},
			[]string{"list posts by=[author_id] w=1", "list posts by=[author_id status] w=1"}},
		{"lookups by different keys are not a family", []string{"select * from users where id = ?", "select * from users where email = ?", "select * from users where name = ?"},
			[]string{"get users by=[email] w=1", "get users by=[_id] w=1", "list users by=[name] w=1"}},
		{"dynamic grouping over one column name in two tables", []string{"select p.created_at, count(*) from posts p join comments c on c.post_id = p.id group by p.created_at",
			"select c.created_at, count(*) from posts p join comments c on c.post_id = p.id group by c.created_at"},
			[]string{"aggregate posts by=[] dynamic w=2", "join posts dynamic join=comments/_id/aggregate w=2"}},
		{"a locked subquery keeps a statement out of a family", []string{"select * from posts where author_id = ?", "select * from posts where author_id = ? and status = ?",
			"select * from posts where author_id = ? and title like ?", "select * from posts where author_id = ? and id in (select id from posts where status = ? limit 1 for update skip locked)"},
			[]string{"list posts by=[author_id] filters=[status? title?] substring w=3", "list posts by=[author_id status] w=1"}},
		{"a union in a subquery keeps a statement out of a family", []string{"select * from posts where author_id = ?", "select * from posts where author_id = ? and status = ?",
			"select * from posts where author_id = ? and title like ?", "select * from posts where author_id = ? and id in (select id from posts union select id from posts)"},
			[]string{"list posts by=[author_id] filters=[status? title?] substring w=3", "list posts by=[author_id] w=1"}},
		{"dynamic grouping", []string{"select author_id, count(*) from posts group by author_id", "select status, count(*) from posts group by status"},
			[]string{"aggregate posts by=[] dynamic w=2"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var statements []sqlTraceCase
			for _, text := range tc.statements {
				statements = append(statements, sqlTraceCase{text: text})
			}
			got, model := sqlTraceOf(t, statements...)
			if !slices.Equal(got, tc.want) {
				t.Errorf("trace:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(tc.want, "\n"))
			}
			if tc.name == "client sort" && !strings.Contains(strings.Join(model.Notes, "\n"), "a log cannot tell a sort the client chooses from one the application stores") {
				t.Errorf("the notes do not say what a log cannot tell: %v", model.Notes)
			}
		})
	}
}

// TestSQLLogJoinsMakeReferences: a join in the log that the schema does not
// declare becomes a reference with evidence "join".
func TestSQLLogJoinsMakeReferences(t *testing.T) {
	schema, err := readSQLSchema(strings.NewReader("CREATE TABLE owners (id int PRIMARY KEY, n int);\nCREATE TABLE pets (id int PRIMARY KEY, keeper int, n int);\n"), sqlMySQL)
	if err != nil {
		t.Fatal(err)
	}
	model, err := sqlSchemaModel(sqlModelRequest{schema: schema, maxBuckets: defaultMaxBuckets})
	if err != nil {
		t.Fatal(err)
	}
	index := newSQLSchemaIndex(schema)
	workload := newSQLWorkload(index)
	workload.add(sqlLogStatement{text: "select * from pets p join owners o on o.id = p.keeper where p.n = 1", count: 1})
	sqlApplyWorkload(model, index, workload, DefaultPlanThresholds())
	for _, kind := range model.Kinds {
		for _, field := range kind.Fields {
			if kind.Name == "pets" && field.Name == "keeper" {
				if field.Ref == nil || field.Ref.To != "owners" || field.Ref.Evidence != "join" {
					t.Errorf("pets.keeper: %+v, want a reference to owners with evidence join", field.Ref)
				}
				return
			}
		}
	}
	t.Error("pets.keeper not found")
}

// TestSQLViewReadsInheritViewJoins: a read of a view carries the view's join
// to the permission table, so rule 4 sees it.
func TestSQLViewReadsInheritViewJoins(t *testing.T) {
	schema, err := readSQLSchema(strings.NewReader(sqlTraceTestSchema+"CREATE VIEW visible_posts AS select p.id, p.title, g.user_id from posts p join grants g on g.post_id = p.id;\n"), sqlMySQL)
	if err != nil {
		t.Fatal(err)
	}
	model, err := sqlSchemaModel(sqlModelRequest{schema: schema, maxBuckets: defaultMaxBuckets})
	if err != nil {
		t.Fatal(err)
	}
	index := newSQLSchemaIndex(schema)
	workload := newSQLWorkload(index)
	workload.add(sqlLogStatement{text: "select * from visible_posts where user_id = ?", count: 1})
	sqlApplyWorkload(model, index, workload, DefaultPlanThresholds())
	var got []string
	for _, line := range model.Trace {
		got = append(got, describeTraceLine(line))
	}
	want := []string{"list posts by=[] vis=object_global w=1", "join posts vis=object_global join=grants/_id/visibility w=1"}
	if !slices.Equal(got, want) {
		t.Errorf("trace:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

// TestSQLApplyWorkloadRecordsTheLog: the model says what log it came from.
func TestSQLApplyWorkloadRecordsTheLog(t *testing.T) {
	_, model := sqlTraceOf(t,
		sqlTraceCase{text: "select * from posts where id = ?", count: 90},
		sqlTraceCase{text: "select * from nothere where id = ?", count: 10},
		sqlTraceCase{text: "set names utf8mb4", count: 5})
	log := model.Log
	if log == nil || log.Format != "MySQL general log" || log.Statements != 100 || log.Housekeeping != 5 {
		t.Fatalf("log: %+v", log)
	}
	if len(log.NotUnderstood) != 1 || log.NotUnderstood[0].Label != "select" || log.NotUnderstood[0].Executions != 10 {
		t.Errorf("not understood: %+v", log.NotUnderstood)
	}
}
