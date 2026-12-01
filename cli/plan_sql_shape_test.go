package cli

import (
	"fmt"
	"strings"
	"testing"
)

const sqlShapeTestSchema = `
CREATE TABLE users (id int primary key, email varchar(100) unique, name varchar(50));
CREATE TABLE posts (id int primary key, author_id int, title varchar(100), body text, created_at datetime, status varchar(10));
CREATE TABLE comments (id int primary key, post_id int, user_id int, body text, created_at datetime);
CREATE TABLE grants (user_id int, post_id int, perm varchar(5));
CREATE TABLE jobs (id int primary key, queue varchar(20), status varchar(10), attempts int);
CREATE VIEW readable AS select p.id as id, p.title as title from posts p join grants g on g.post_id = p.id where g.user_id = 1;
`

func sqlShapeTestIndex(t *testing.T, dialect sqlDialect) *sqlSchemaIndex {
	t.Helper()
	schema, err := readSQLSchema(strings.NewReader(sqlShapeTestSchema), dialect)
	if err != nil {
		t.Fatal(err)
	}
	return newSQLSchemaIndex(schema)
}

// describeSQLShape writes the parts of a shape a test cares about on one line.
func describeSQLShape(shape sqlShape) string {
	var parts []string
	add := func(format string, args ...any) { parts = append(parts, fmt.Sprintf(format, args...)) }
	add("%s %s", shape.kind, shape.main)
	if !shape.mainKnown {
		add("unknown-table")
	}
	if shape.unsupported != "" {
		add("unsupported:%s", shape.unsupported)
	}
	if len(shape.tables) > 0 {
		add("tables=%s", strings.Join(shape.tables, ","))
	}
	for _, pred := range shape.preds {
		add("%s:%s.%s", pred.class, pred.ref.table, pred.ref.column)
	}
	for _, edge := range shape.joins {
		outer := ""
		if edge.outer {
			outer = " outer"
		}
		add("join %s.%s->%s.%s%s", edge.near.table, edge.near.column, edge.far.table, edge.far.column, outer)
	}
	for _, key := range shape.sorts {
		direction := "asc"
		if key.desc {
			direction = "desc"
		}
		add("sort %s.%s %s", key.ref.table, key.ref.column, direction)
	}
	for _, ref := range shape.groups {
		add("group %s.%s", ref.table, ref.column)
	}
	for _, inner := range shape.inner {
		add("inner %s lock=%s limit=%v sorts=%d", inner.table, inner.lock, inner.limit, len(inner.sorts))
	}
	flags := map[string]bool{"limit": shape.limit, "upsert": shape.upsert, "substring": shape.substring,
		"aggregate": shape.aggregate, "multi-table": shape.multiTable, "union": shape.union}
	for _, name := range []string{"limit", "upsert", "substring", "aggregate", "multi-table", "union"} {
		if flags[name] {
			add("%s", name)
		}
	}
	if shape.lock != "" {
		add("lock=%s", shape.lock)
	}
	if len(shape.setCols) > 0 {
		add("set=%s", strings.Join(shape.setCols, ","))
	}
	if len(shape.incCols) > 0 {
		add("inc=%s", strings.Join(shape.incCols, ","))
	}
	return strings.Join(parts, " | ")
}

// TestSQLShapeReaderReadsStatements is the contract of the shape reader: what a
// statement reads and writes, resolved to tables and columns of the schema,
// with the normalised text that has no literal in it.
func TestSQLShapeReaderReadsStatements(t *testing.T) {
	cases := []struct {
		name    string
		dialect sqlDialect
		text    string
		want    string
		wantTxt string
	}{
		{"key read", sqlMySQL, "select * from posts where id = 7", "select posts | tables=posts | eq:posts.id", "select * from posts where id = ?"},
		{"in list, sort, limit", sqlMySQL,
			"SELECT p.title FROM posts p WHERE p.author_id IN (1,2,3) ORDER BY p.created_at DESC LIMIT 10",
			"select posts | tables=posts | in:posts.author_id | sort posts.created_at desc | limit",
			"select p.title from posts p where p.author_id in (?) order by p.created_at desc limit ?"},
		{"left join", sqlMySQL, "select * from posts p left join users u on u.id = p.author_id where p.status = 'x'",
			"select posts | tables=posts,users | eq:posts.status | join posts.author_id->users.id outer", ""},
		{"comma join", sqlMySQL, "select * from posts p, comments c where c.post_id = p.id and p.id = ?",
			"select posts | tables=posts,comments | eq:posts.id | join posts.id->comments.post_id", ""},
		{"range and like", sqlMySQL, "select * from posts where author_id = ? and created_at between ? and ? and title like ?",
			"select posts | tables=posts | eq:posts.author_id | range:posts.created_at | like:posts.title | substring", ""},
		{"is null", sqlMySQL, "select * from posts where status is null", "select posts | tables=posts | null:posts.status", ""},
		{"in subquery", sqlMySQL, "select * from posts where id in (select post_id from grants where user_id = ?)",
			"select posts | tables=posts,grants | subquery:posts.id | eq:grants.user_id | join posts.id->grants.post_id | inner grants lock= limit=false sorts=0", ""},
		{"correlated exists", sqlMySQL, "select 1 from posts p where exists (select 1 from grants g where g.post_id = p.id and g.user_id = ?)",
			"select posts | tables=posts,grants | eq:grants.user_id | join posts.id->grants.post_id | inner grants lock= limit=false sorts=0", ""},
		{"claim with skip locked", sqlMySQL, "select * from jobs where queue = ? and status = ? order by id limit 1 for update skip locked",
			"select jobs | tables=jobs | eq:jobs.queue | eq:jobs.status | sort jobs.id asc | limit | lock=skip locked", ""},
		{"multi-row upsert", sqlMySQL, "insert into posts (title, body) values (?, ?), (?, ?) on duplicate key update title = values(title)",
			"insert posts | tables=posts | upsert | set=title,body", "insert into posts (title, body) values (?) on duplicate key update title = values (title)"},
		{"postgres upsert", sqlPostgres, "INSERT INTO posts (id, title) VALUES ($1, $2) ON CONFLICT (id) DO UPDATE SET title = excluded.title RETURNING id",
			"insert posts | tables=posts | upsert | set=id,title", ""},
		{"increment and guard", sqlMySQL, "update jobs set attempts = attempts + 1, status = 'x' where id = 4 and status = 'q'",
			"update jobs | tables=jobs | eq:jobs.id | eq:jobs.status | set=attempts,status | inc=attempts", ""},
		{"update with order and limit", sqlMySQL, "update jobs set status = ? where queue = ? order by id limit 1",
			"update jobs | tables=jobs | eq:jobs.queue | sort jobs.id asc | limit | set=status", ""},
		{"delete through a locked subquery", sqlMySQL, "delete from jobs where id = (select id from jobs where queue = ? order by id limit 1 for update)",
			"delete jobs | tables=jobs | subquery:jobs.id | eq:jobs.queue | inner jobs lock=update limit=true sorts=1", ""},
		{"group by", sqlMySQL, "select p.author_id, count(*) from posts p group by p.author_id",
			"select posts | tables=posts | group posts.author_id | aggregate", ""},
		{"view inherits tables and joins", sqlMySQL, "select * from readable where id = ?",
			"select posts | tables=posts,grants | eq:grants.user_id | eq:posts.id | join posts.id->grants.post_id", ""},
		{"window function", sqlMySQL, "select id, row_number() over (order by id) from posts", "select posts | unsupported:window function | tables=posts", ""},
		{"recursive cte", sqlMySQL, "with recursive t as (select id from posts) select * from t", "select posts | unsupported:recursive query | tables=posts", ""},
		{"ambiguous column goes to the first table", sqlMySQL, "select * from posts p join comments c on c.post_id = p.id where created_at > ?",
			"select posts | tables=posts,comments | range:posts.created_at | join posts.id->comments.post_id", ""},
		{"mysql double quote is a string", sqlMySQL, `select * from posts where title = "abc"`, "select posts | tables=posts | eq:posts.title", "select * from posts where title = ?"},
		{"literals leave no byte", sqlMySQL, "select * from posts where title = 'CANARY-7731' and author_id = 4412",
			"select posts | tables=posts | eq:posts.title | eq:posts.author_id", "select * from posts where title = ? and author_id = ?"},
		{"table not in the schema", sqlMySQL, "select * from nothere where a = 1", "select nothere | unknown-table | tables=nothere | eq:nothere.a", ""},
		{"count", sqlMySQL, "select count(*) from posts where author_id = ?", "select posts | tables=posts | eq:posts.author_id | aggregate", ""},
		{"or is not a pin", sqlMySQL, "select * from posts where author_id = ? or id = ?", "select posts | tables=posts | or:posts.author_id | or:posts.id", ""},
		{"using", sqlMySQL, "select * from posts join comments using (id)", "select posts | tables=posts,comments | join posts.id->comments.id", ""},
		{"union", sqlMySQL, "select id from posts union select id from users", "select posts | tables=posts,users | union", ""},
		{"multi-table delete", sqlMySQL, "delete p from posts p join comments c on c.post_id = p.id where c.id = ?",
			"delete posts | tables=posts,comments | eq:comments.id | join posts.id->comments.post_id | multi-table", ""},
		{"select with no table", sqlMySQL, "select 1", "select  | unknown-table", ""},
		{"postgres identifier in double quotes", sqlPostgres, `select * from "posts" where "id" = $1`, "select posts | tables=posts | eq:posts.id", `select * from posts where id = ?`},
		{"schema-qualified table", sqlPostgres, "select * from public.posts where id = $1", "select posts | tables=posts | eq:posts.id", ""},
		{"cast on a placeholder", sqlPostgres, "select * from posts where id = $1::int", "select posts | tables=posts | eq:posts.id", ""},
		{"function around a column", sqlMySQL, "select * from users where lower(email) = ?", "select users | tables=users | other:users.email", ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			index := sqlShapeTestIndex(t, tc.dialect)
			shape := index.readShape(sqlLexTokensOf(tc.text, tc.dialect))
			if got := describeSQLShape(shape); got != tc.want {
				t.Errorf("shape of %q:\n got %s\nwant %s", tc.text, got, tc.want)
			}
			if tc.wantTxt != "" && shape.text != tc.wantTxt {
				t.Errorf("text of %q:\n got %q\nwant %q", tc.text, shape.text, tc.wantTxt)
			}
			if strings.Contains(shape.text, "CANARY") || strings.Contains(shape.text, "4412") || strings.Contains(shape.text, "'") {
				t.Errorf("the shape text holds a literal: %q", shape.text)
			}
		})
	}
}

// sqlLexTokensOf lexes one statement the way the log readers do.
func sqlLexTokensOf(text string, dialect sqlDialect) []sqlToken {
	statements := lexSQLStatements(text, dialect)
	if len(statements) == 0 {
		return nil
	}
	return statements[0].tokens
}

// TestSQLShapeCapsKeepTextBounded: the same statement with a different list
// length is one shape, and the shape text of a huge statement stays small.
func TestSQLShapeTextIsStableAcrossListLengths(t *testing.T) {
	index := sqlShapeTestIndex(t, sqlMySQL)
	short := index.readShape(sqlLexTokensOf("select * from posts where id in (1,2)", sqlMySQL))
	long := index.readShape(sqlLexTokensOf("select * from posts where id in ("+strings.Repeat("9,", 5000)+"9)", sqlMySQL))
	if short.text != long.text {
		t.Errorf("the list length changed the shape: %q versus %q", short.text, long.text)
	}
}

// FuzzSQLShapeReaderKeepsNoLiteral reads arbitrary text as the tail of every
// kind of statement: the reader must not panic on a log's truncated or hostile
// statement, and a literal planted in it must not reach the shape or its names.
func FuzzSQLShapeReaderKeepsNoLiteral(f *testing.F) {
	for _, seed := range []string{"; set 'CANARY7731' 4412", "where id = 'CANARY7731' and (a in (select b from posts where c = 4412", "join users u on u.id = p.author_id group by", "set a = a + 1 where", "(((", "union all select"} {
		f.Add(seed)
	}
	schema, err := readSQLSchema(strings.NewReader(sqlShapeTestSchema), sqlMySQL)
	if err != nil {
		f.Fatal(err)
	}
	index := newSQLSchemaIndex(schema)
	f.Fuzz(func(t *testing.T, tail string) {
		for _, head := range []string{"select * from posts p ", "update posts set a = 'CANARY7731' ", "delete from posts ", "insert into posts (a) ", "with t as (select 1) select * from t "} {
			for _, statement := range lexSQLStatements(head+tail+" 'CANARY7731' 4412", sqlMySQL) {
				for _, token := range statement.tokens {
					if token.isLiteral() && (token.Text != "" || token.Small != 0 || token.Bit != 0) {
						t.Fatalf("a literal token keeps its bytes: %+v", token)
					}
				}
				shape := index.readShape(statement.tokens)
				// Whatever the tail does to the quoting, a word that is not a keyword,
				// a schema name, an alias in use or a known function is written as ?.
				if strings.Contains(shape.text, "CANARY") || strings.Contains(shape.text, "4412") {
					t.Fatalf("a literal reached the shape text: %q", shape.text)
				}
			}
		}
	})
}

// TestSQLSetKeepsOnlyTheAutocommitBit: the one value a log statement may keep
// is whether SET autocommit is 0 or 1; any other number, in a SET or not, is
// length only.
func TestSQLSetKeepsOnlyTheAutocommitBit(t *testing.T) {
	for _, text := range []string{"select * from posts ;set 'CANARY7731' 4412", "set x = 4412", "set autocommit = 4412", "set @myautocommit = 1"} {
		for _, statement := range lexSQLStatements(text, sqlMySQL) {
			for _, token := range statement.tokens {
				if token.Small != 0 || token.Bit != 0 {
					t.Errorf("%q: a token keeps a value: %+v", text, token)
				}
			}
		}
	}
	for text, want := range map[string]string{"set autocommit = 0": "autocommit0", "SET SESSION autocommit=1": "autocommit1", "set @@autocommit = off": "autocommit0",
		"set @@session.autocommit = 1": "autocommit1", "set @myautocommit = 0": "housekeeping", "set autocommit = 7": "housekeeping"} {
		if got := sqlStatementClass(lexSQLStatements(text, sqlMySQL)[0].tokens); got != want {
			t.Errorf("%q is %s, want %s", text, got, want)
		}
	}
}

// TestSQLShapeTextKeepsOnlyKnownWords is privacy by construction: a literal
// that survives as a bare word, through a MySQL /*! ... */ body or a session
// where backslash is not an escape, is written as ? because no keyword, schema
// name, alias in use or known function is it.
func TestSQLShapeTextKeepsOnlyKnownWords(t *testing.T) {
	cases := []struct {
		name    string
		dialect sqlDialect
		text    string
		want    string
	}{
		{"versioned comment body", sqlMySQL, "select * from posts /*! ZQCANARYQ */ where id = 1", "select * from posts ? where id = ?"},
		{"unknown word after and", sqlMySQL, "select * from posts where id = 1 and ZQCANARYQ", "select * from posts where id = ? and ?"},
		{"unknown function", sqlMySQL, "select zqcanaryq(1) from posts", "select ?(?) from posts"},
		{"quoted unknown name", sqlMySQL, "select `ZQCANARYQ` from posts", "select ? from posts"},
		{"user variable", sqlMySQL, "select @zqcanaryq from posts", "select ? from posts"},
		{"alias in use is kept", sqlMySQL, "select p.title from posts p where p.id = 1", "select p.title from posts p where p.id = ?"},
		{"alias never used is not", sqlMySQL, "select * from posts ZQCANARYQ where id = 1", "select * from posts ? where id = ?"},
		{"backslash is not an escape here", sqlPostgres, `select * from posts where title = 'x\' and status = 'ZQCANARYQ'`, "select * from posts where title = ? and status = ?"},
		{"backslash escape closes a string early", sqlMySQL, `select * from posts where title = 'x\' and status = 'y' and ZQCANARYQ`, "select * from posts where title = ? ? ?"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			index := sqlShapeTestIndex(t, tc.dialect)
			shape := index.readShape(sqlLexTokensOf(tc.text, tc.dialect))
			if shape.text != tc.want {
				t.Errorf("text %q, want %q", shape.text, tc.want)
			}
			workload := newSQLWorkload(index)
			workload.add(sqlLogStatement{text: tc.text, count: 1})
			for _, stat := range workload.shapes {
				if strings.Contains(strings.ToLower(stat.shape.text+stat.shape.selectText), "canary") {
					t.Errorf("the workload kept %q", stat.shape.text)
				}
			}
		})
	}
}

// TestSQLKeywordCaseFolds: COUNT(*) and count(*) are one shape, as SELECT and
// select are.
func TestSQLKeywordCaseFolds(t *testing.T) {
	index := sqlShapeTestIndex(t, sqlMySQL)
	a := index.readShape(sqlLexTokensOf("SELECT COUNT(*) FROM posts WHERE id = 1", sqlMySQL))
	b := index.readShape(sqlLexTokensOf("select count(*) from posts where id = 1", sqlMySQL))
	if a.text != b.text {
		t.Errorf("two shapes: %q and %q", a.text, b.text)
	}
}
