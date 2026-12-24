package cli

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// collectSQLLog reads text as one log format and returns every statement.
func collectSQLLog(t *testing.T, format sqlLogFormat, text string) ([]sqlLogStatement, sqlLogFacts) {
	t.Helper()
	var statements []sqlLogStatement
	facts, err := readSQLLog(strings.NewReader(text), format, func(statement sqlLogStatement) { statements = append(statements, statement) })
	if err != nil {
		t.Fatal(err)
	}
	return statements, facts
}

const sqlSlowLogFixture = `/usr/sbin/mysqld, Version: 8.4.0 (MySQL Community Server - GPL). started with:
Tcp port: 3306  Unix socket: /var/run/mysqld/mysqld.sock
Time                 Id Command    Argument
# Time: 2026-11-23T10:00:01.123456Z
# User@Host: app[app] @ localhost []  Id:     8
# Query_time: 0.000312  Lock_time: 0.000100 Rows_sent: 1  Rows_examined: 1
use app;
SET timestamp=1763892001;
SELECT * FROM posts WHERE id = 7731;
# Time: 2026-11-23T10:00:02.000000Z
# User@Host: app[app] @ localhost []  Id:     9
# Query_time: 0.000050  Lock_time: 0.000000 Rows_sent: 0  Rows_examined: 0
SET timestamp=1763892002;
# administrator command: Close stmt;
# Time: 2026-11-23T10:00:03.000000Z
# User@Host: app[app] @ localhost []  Id:     8
# Query_time: 0.002000  Lock_time: 0.000000 Rows_sent: 1  Rows_examined: 5
SET timestamp=1763892003;
SELECT *
FROM comments
# a comment line inside the statement
WHERE post_id = 4412
ORDER BY created_at ASC;
`

// TestSQLSlowLogStatements: the slow log reader keeps each entry's statements
// with the connection id and the time, drops administrator commands, and
// never starts a statement at a "# " line inside one.
func TestSQLSlowLogStatements(t *testing.T) {
	statements, facts := collectSQLLog(t, sqlLogSlow, sqlSlowLogFixture)
	if len(statements) != 2 {
		t.Fatalf("read %d statements, want 2: %+v", len(statements), statements)
	}
	first := statements[0]
	if first.session != "8" || first.when != "2026-11-23 10:00:01" || first.count != 1 ||
		first.text != "use app;\nSET timestamp=1763892001;\nSELECT * FROM posts WHERE id = 7731;" {
		t.Errorf("first statement: %+v", first)
	}
	if want := "SELECT *\nFROM comments\n# a comment line inside the statement\nWHERE post_id = 4412\nORDER BY created_at ASC;"; !strings.HasSuffix(statements[1].text, want) {
		t.Errorf("second statement: %q", statements[1].text)
	}
	if facts.fastestSeconds != 0.000312 || !facts.sessions {
		t.Errorf("facts: %+v, want fastest 0.000312 and sessions", facts)
	}
}

const sqlGeneralLogFixture = "/usr/sbin/mysqld, Version: 8.4.0 (MySQL Community Server - GPL). started with:\n" +
	"Tcp port: 3306  Unix socket: /var/run/mysqld/mysqld.sock\n" +
	"Time                 Id Command    Argument\n" +
	"2026-11-23T10:00:01.100000Z\t    8 Connect\tapp@localhost on app using Socket\n" +
	"2026-11-23T10:00:01.200000Z\t    8 Query\tSET NAMES utf8mb4\n" +
	"2026-11-23T10:00:01.300000Z\t    8 Query\tSELECT * FROM posts WHERE id = 7731\n" +
	"2026-11-23T10:00:01.400000Z\t    8 Prepare\tSELECT * FROM posts WHERE id = ?\n" +
	"2026-11-23T10:00:01.500000Z\t    8 Execute\tSELECT * FROM posts WHERE id = 4412\n" +
	"2026-11-23T10:00:01.600000Z\t    9 Query\tSELECT *\nFROM comments\nWHERE post_id = 9921\n" +
	"2026-11-23T10:00:02.000000Z\t    8 Quit\t\n"

// TestSQLGeneralLogStatements: Query and Execute are statements, Connect,
// Prepare, Quit and the rest are not; continuation lines join their statement,
// in the 8.x layout and in the 5.x layout with no time on repeated seconds.
func TestSQLGeneralLogStatements(t *testing.T) {
	statements, facts := collectSQLLog(t, sqlLogGeneral, sqlGeneralLogFixture)
	var got []string
	for _, statement := range statements {
		got = append(got, statement.session+"|"+statement.when+"|"+statement.text)
	}
	want := []string{
		"8|2026-11-23 10:00:01|SET NAMES utf8mb4",
		"8|2026-11-23 10:00:01|SELECT * FROM posts WHERE id = 7731",
		"8|2026-11-23 10:00:01|SELECT * FROM posts WHERE id = 4412",
		"9|2026-11-23 10:00:01|SELECT *\nFROM comments\nWHERE post_id = 9921",
	}
	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Errorf("statements:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
	if !facts.sessions {
		t.Error("a general log has connection ids, so it has sessions")
	}
	old := "Time                 Id Command    Argument\n231123 10:00:01\t    3 Query\tSELECT 1\n\t\t    3 Query\tSELECT * FROM posts\nWHERE id = 5\n231123 10:00:02\t    3 Quit\t\n"
	statements, _ = collectSQLLog(t, sqlLogGeneral, old)
	if len(statements) != 2 || statements[1].text != "SELECT * FROM posts\nWHERE id = 5" || statements[1].when != "2023-11-23 10:00:01" {
		t.Errorf("5.x layout: %+v", statements)
	}
}

const sqlPostgresLogFixture = `2026-11-23 10:00:01.123 UTC [1234] LOG:  statement: SELECT * FROM posts WHERE id = 7731
2026-11-23 10:00:01.456 UTC [1234] LOG:  duration: 0.123 ms  statement: SELECT *
	FROM comments
	WHERE post_id = 4412
2026-11-23 10:00:01.500 UTC [1235] LOG:  execute <unnamed>: SELECT * FROM posts WHERE id = $1
2026-11-23 10:00:01.500 UTC [1235] DETAIL:  parameters: $1 = 'CANARY-7731'
2026-11-23 10:00:01.600 UTC [1235] LOG:  duration: 0.050 ms  parse <unnamed>: SELECT 1
2026-11-23 10:00:01.700 UTC [1234] LOG:  checkpoint starting: time
2026-11-23 10:00:01.800 UTC [1234] ERROR:  relation "x" does not exist at character 15
2026-11-23 10:00:01.800 UTC [1234] STATEMENT:  SELECT * FROM x WHERE a = 'CANARY-7731'
`

// TestSQLPostgresLogStatements: statement, execute and duration-with-statement
// lines are statements; parameters, errors and the STATEMENT repeat of an error
// are dropped before lexing, so no bound value is read.
func TestSQLPostgresLogStatements(t *testing.T) {
	statements, facts := collectSQLLog(t, sqlLogPostgres, sqlPostgresLogFixture)
	var got []string
	for _, statement := range statements {
		got = append(got, statement.session+"|"+statement.when+"|"+statement.text)
	}
	want := []string{
		"1234|2026-11-23 10:00:01|SELECT * FROM posts WHERE id = 7731",
		"1234|2026-11-23 10:00:01|SELECT *\nFROM comments\nWHERE post_id = 4412",
		"1235|2026-11-23 10:00:01|SELECT * FROM posts WHERE id = $1",
	}
	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Errorf("statements:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
	if !facts.sessions {
		t.Error("the prefix has [pid], so the log has sessions")
	}
	_, bare := collectSQLLog(t, sqlLogPostgres, "2026-11-23 10:00:01 UTC LOG:  statement: SELECT 1\n")
	if bare.sessions {
		t.Error("a prefix with no [pid] or [session] has no sessions")
	}
}

// TestSQLStatStatementsCSV: calls and query are read from the header's
// columns wherever they are, a query may hold newlines, and nothing else is read.
func TestSQLStatStatementsCSV(t *testing.T) {
	text := "query,rows,calls\n\"SELECT * FROM comments WHERE post_id = $1 ORDER BY created_at ASC LIMIT $2\",9,41200\n\"SELECT *\nFROM posts WHERE id = $1\",1,7\n"
	statements, facts := collectSQLLog(t, sqlLogStatements, text)
	if len(statements) != 2 || statements[0].count != 41200 || statements[1].count != 7 ||
		statements[1].text != "SELECT *\nFROM posts WHERE id = $1" {
		t.Fatalf("statements: %+v", statements)
	}
	if facts.sessions {
		t.Error("pg_stat_statements has no sessions")
	}
}

// TestSQLDigestExport: the MySQL digest table export carries COUNT_STAR and
// DIGEST_TEXT, with mysql -B escapes and (...) for a list.
func TestSQLDigestExport(t *testing.T) {
	text := "DIGEST_TEXT\tCOUNT_STAR\n" +
		"SELECT * FROM `comments` WHERE `post_id` = ? ORDER BY `created_at` LIMIT ?\t41200\n" +
		"SELECT * FROM `posts` WHERE `id` IN (...)\\nAND `x` = ?\t15\n" +
		"NULL\t3\n"
	statements, facts := collectSQLLog(t, sqlLogDigest, text)
	if len(statements) != 2 || statements[0].count != 41200 || statements[1].count != 15 {
		t.Fatalf("statements: %+v", statements)
	}
	if statements[1].text != "SELECT * FROM `posts` WHERE `id` IN (?) AND `x` = ?" {
		t.Errorf("the escaped newline and the list were not normalised: %q", statements[1].text)
	}
	if facts.sessions {
		t.Error("a digest export has no sessions")
	}
}

func sqlWorkloadTestIndex(t *testing.T) *sqlSchemaIndex {
	return sqlShapeTestIndex(t, sqlMySQL)
}

func addSQLText(workload *sqlWorkload, session, text string) {
	workload.add(sqlLogStatement{text: text, session: session, count: 1})
}

// TestSQLWorkloadCountsShapes: executions are counted per shape, housekeeping
// is set aside, and what is not understood is counted by first keyword.
func TestSQLWorkloadCountsShapes(t *testing.T) {
	workload := newSQLWorkload(sqlWorkloadTestIndex(t))
	for _, text := range []string{"SELECT * FROM posts WHERE id = 1", "select * from posts where id = 22", "SET NAMES utf8mb4", "select 1",
		"select id, row_number() over (order by id) from posts", "select * from posts where id = 'unterminated", "SHOW TABLES", "BEGIN"} {
		addSQLText(workload, "", text)
	}
	workload.add(sqlLogStatement{text: "select * from posts where id = 3", count: 40})
	workload.add(sqlLogStatement{text: "select * from nothere where id = 3", count: 5})
	if len(workload.shapes) != 4 {
		t.Fatalf("%d shapes, want the key read, select 1, the window query and the unknown table: a cut statement is counted, not kept", len(workload.shapes))
	}
	if got := workload.shapes[0].count; got != 42 {
		t.Errorf("the key read ran %d times, want 42", got)
	}
	if workload.housekeeping != 4 {
		t.Errorf("housekeeping %d, want SET NAMES, select 1, SHOW and BEGIN", workload.housekeeping)
	}
	if workload.notUnderstood["select"] != 2+5 {
		t.Errorf("not understood by keyword: %v, want 7 selects", workload.notUnderstood)
	}
}

// TestSQLTransactionsBecomeAtomicGroups: writes between BEGIN and COMMIT on
// one session are one group per distinct set of shapes; a rollback, a single
// write and a log with no sessions make none.
func TestSQLTransactionsBecomeAtomicGroups(t *testing.T) {
	workload := newSQLWorkload(sqlWorkloadTestIndex(t))
	run := func(session string, statements ...string) {
		for _, text := range statements {
			addSQLText(workload, session, text)
		}
	}
	for range 2 {
		run("7", "begin", "insert into posts (title) values ('a')", "select * from posts where id = 1", "insert into comments (post_id) values (1)", "commit")
	}
	run("8", "begin", "insert into posts (title) values ('a')", "insert into comments (post_id) values (2)", "rollback")
	run("9", "begin", "insert into posts (title) values ('a')", "commit")
	run("10", "set autocommit = 0", "update jobs set status = 'x' where id = 1", "insert into comments (post_id) values (3)", "commit")
	run("", "begin", "insert into posts (title) values ('a')", "insert into users (name) values ('a')", "commit")
	groups := workload.transactions()
	if len(groups) != 2 {
		t.Fatalf("%d groups, want 2: %+v", len(groups), groups)
	}
	counts := map[int64]bool{}
	for _, group := range groups {
		counts[group.count] = true
		if len(group.shapes) != 2 {
			t.Errorf("group %s has %d shapes, want 2", group.id, len(group.shapes))
		}
	}
	if !counts[2] || !counts[1] || groups[0].id != "tx1" || groups[1].id != "tx2" {
		t.Errorf("groups %+v, want tx1 and tx2 with 2 and 1 transactions", groups)
	}
}

// TestSQLShapeCapBoundsMemory: past the shape cap an unseen shape is counted
// as "other shapes", never kept; past the session cap the oldest session is
// evicted with its open transaction, and both are counted.
func TestSQLShapeCapBoundsMemory(t *testing.T) {
	workload := newSQLWorkload(sqlWorkloadTestIndex(t))
	workload.shapeCap, workload.sessionCap = 3, 2
	for _, column := range []string{"id", "author_id", "title", "body", "created_at", "status"} {
		addSQLText(workload, "", fmt.Sprintf("select * from posts where %s = 1", column))
	}
	if len(workload.shapes) != 3 || workload.otherShapes != 3 {
		t.Errorf("kept %d shapes and counted %d others, want 3 and 3", len(workload.shapes), workload.otherShapes)
	}
	addSQLText(workload, "1", "begin")
	addSQLText(workload, "2", "begin")
	addSQLText(workload, "3", "begin")
	if workload.evicted != 1 || workload.evictedOpen != 1 {
		t.Errorf("evicted %d sessions, %d with an open transaction, want 1 and 1", workload.evicted, workload.evictedOpen)
	}
}

func sqlRefusalText(err error) string {
	var refusal *planRefusal
	if !errors.As(err, &refusal) {
		return "not a refusal: " + fmt.Sprint(err)
	}
	return strings.TrimRight(refusal.message, ".") + ". " + strings.TrimRight(refusal.fix, ".") + "."
}

// TestSQLInputLogRefusals checks each refusal of the log input for its exact
// text.
func TestSQLInputLogRefusals(t *testing.T) {
	dir := t.TempDir()
	write := func(name, content string) string {
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	const copyLine = `\copy (SELECT calls, query FROM pg_stat_statements WHERE dbid = (SELECT oid FROM pg_database WHERE datname = current_database())) TO 'pgss.csv' WITH (FORMAT csv, HEADER)`
	const digestLine = `mysql -B -e "SELECT COUNT_STAR, DIGEST_TEXT FROM performance_schema.events_statements_summary_by_digest WHERE SCHEMA_NAME = DATABASE() AND DIGEST_TEXT IS NOT NULL" <db> > digest.tsv`
	unknown := write("notes.txt", "hello world\n")
	slowEmpty := write("slow.log", "# Time: 2026-11-23T10:00:01Z\n# User@Host: a[a] @ localhost []  Id: 1\n# Query_time: 0.1  Lock_time: 0 Rows_sent: 0  Rows_examined: 0\n# administrator command: Quit;\n")
	postgresEmpty := write("pg.log", "2026-11-23 10:00:01 UTC [1] LOG:  database system is ready to accept connections\n")
	csvlog := write("pg.csv.log", "2026-11-23 10:00:01.123 UTC,\"postgres\",\"app\",1234,\"[local]\",abc,1,\"idle\",2026-11-23 10:00:00 UTC,3/4,0,LOG,00000,\"statement: SELECT 1\",,,,,,,,,\"psql\",\"client backend\",,0\n")
	jsonlog := write("pg.json.log", "{\"timestamp\":\"2026-11-23 10:00:01.123 UTC\",\"user\":\"postgres\",\"error_severity\":\"LOG\",\"message\":\"statement: SELECT 1\"}\n")
	noColumns := write("rows.csv", "id,name\n1,a\n")
	noDigestColumns := write("digest.tsv", "DIGEST_TEXT\tOTHER\nselect 1\t2\n")
	binlog := write("binlog.sql", "# at 4\n#231123 10:00:01 server id 1  end_log_pos 126 CRC32 0x1\n### INSERT INTO `app`.`posts`\n")
	elsewhere := write("general.log", "Time                 Id Command    Argument\n2026-11-23T10:00:01.300000Z\t    8 Query\tSELECT * FROM elsewhere WHERE id = 1\n2026-11-23T10:00:01.400000Z\t    8 Query\tSELECT * FROM other WHERE id = 1\n")
	gz := write("app.log.gz", "\x1f\x8b\x08")
	generalEmpty := write("general-empty.log", "Time                 Id Command    Argument\n2026-11-23T10:00:01.100000Z\t    8 Connect\tapp@localhost on app using Socket\n")
	oversize := write("general-huge.log", "Time                 Id Command    Argument\n2026-11-23T10:00:01.300000Z\t    8 Query\tSELECT "+strings.Repeat("a", 2<<20)+" FROM posts\n")
	nested := write("general-nested.log", "Time                 Id Command    Argument\n2026-11-23T10:00:01.300000Z\t    8 Query\t"+strings.Repeat("SELECT * FROM posts WHERE id IN (", 20)+"1"+strings.Repeat(")", 20)+"\n")
	mixed := write("pgss.csv", "calls,query\n1,\"select * from posts\"\n")
	index := sqlWorkloadTestIndex(t)
	for _, tc := range []struct {
		name  string
		paths []string
		want  string
	}{
		{"R5", []string{unknown}, unknown + `: not a query log this version reads (MySQL slow, general or digest log, PostgreSQL text log, pg_stat_statements CSV). Capture one with "SET GLOBAL general_log = ON;" (MySQL) or "ALTER SYSTEM SET log_min_duration_statement = 0; SELECT pg_reload_conf();" (PostgreSQL).`},
		{"R6", []string{slowEmpty}, slowEmpty + ` is a MySQL slow log with no statements: it records only queries slower than long_query_time. Run "SET GLOBAL long_query_time = 0;", reconnect the application (open sessions keep the old value), capture, then set it back.`},
		{"R7", []string{postgresEmpty}, postgresEmpty + ` is a PostgreSQL log with no statements. Run "ALTER SYSTEM SET log_min_duration_statement = 0; SELECT pg_reload_conf();", capture, then "ALTER SYSTEM RESET log_min_duration_statement; SELECT pg_reload_conf();".`},
		{"R8 csvlog", []string{csvlog}, csvlog + ` is a PostgreSQL csvlog; this version reads the text log. Run "ALTER SYSTEM SET log_destination = 'stderr'; SELECT pg_reload_conf();", or export pg_stat_statements: ` + copyLine + `.`},
		{"R8 jsonlog", []string{jsonlog}, jsonlog + ` is a PostgreSQL jsonlog; this version reads the text log. Run "ALTER SYSTEM SET log_destination = 'stderr'; SELECT pg_reload_conf();", or export pg_stat_statements: ` + copyLine + `.`},
		{"R9", []string{noColumns}, noColumns + `: a pg_stat_statements export needs the columns query and calls. Run: ` + copyLine + `.`},
		{"R9 digest", []string{noDigestColumns}, noDigestColumns + `: a MySQL digest export needs the columns COUNT_STAR and DIGEST_TEXT. Run: ` + digestLine + `.`},
		{"R10", []string{gz}, gz + `: this version reads uncompressed query logs only. Run 'gunzip -k ` + gz + `' and pass ` + strings.TrimSuffix(gz, ".gz") + ` to --log.`},
		{"R11", []string{binlog}, binlog + ` is decoded binary log output, which records writes only, so the plan would see no reads. Capture the general log instead: "SET GLOBAL general_log = ON;".`},
		{"R12", []string{elsewhere}, elsewhere + `: none of its 2 statements names a table of schema.sql. Check that the log and the schema come from the same database.`},
		{"general log with no statements", []string{generalEmpty}, generalEmpty + ` is a MySQL general log with no statements: it records only what runs while general_log is ON. Run "SET GLOBAL general_log = ON;", exercise the application, capture, then "SET GLOBAL general_log = OFF;".`},
		{"too large", []string{oversize}, oversize + `: its 1 statements are too large (over 1 MiB) or too deeply nested to read, so none could be matched to a table of schema.sql. Capture a log of the application's own statements, which are shorter.`},
		{"too deeply nested", []string{nested}, nested + `: its 1 statements are too large (over 1 MiB) or too deeply nested to read, so none could be matched to a table of schema.sql. Capture a log of the application's own statements, which are shorter.`},
		{"mixed formats", []string{elsewhere, mixed}, mixed + ` is a pg_stat_statements export, but ` + elsewhere + ` is a MySQL general log. Pass rotated files of one log together, and run the other formats as separate plans.`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := planReadSQLLogs(tc.paths, index, "schema.sql")
			if got := sqlRefusalText(err); got != tc.want {
				t.Errorf("refusal:\n got %s\nwant %s", got, tc.want)
			}
		})
	}
}

// TestSQLLogReadersKeepNoLiteral: every format's fixture runs through the
// workload, and nothing it keeps (shape text, labels) holds a literal. The
// one bit the lexer keeps for SET autocommit is zero elsewhere.
func TestSQLLogReadersKeepNoLiteral(t *testing.T) {
	canaries := []string{"7731", "4412", "9921", "CANARY"}
	for format, text := range map[sqlLogFormat]string{
		sqlLogSlow: sqlSlowLogFixture, sqlLogGeneral: sqlGeneralLogFixture, sqlLogPostgres: sqlPostgresLogFixture,
	} {
		workload := newSQLWorkload(sqlWorkloadTestIndex(t))
		if _, err := readSQLLog(strings.NewReader(text), format, workload.add); err != nil {
			t.Fatal(err)
		}
		if len(workload.shapes) == 0 {
			t.Fatalf("%s: no shapes", format)
		}
		var kept []string
		for _, stat := range workload.shapes {
			kept = append(kept, stat.shape.text, stat.shape.selectText)
		}
		for label := range workload.notUnderstood {
			kept = append(kept, label)
		}
		for _, text := range kept {
			for _, canary := range canaries {
				if strings.Contains(text, canary) {
					t.Errorf("%s: %q holds the literal %q", format, text, canary)
				}
			}
		}
	}
	for _, statement := range lexSQLStatements("select 5, 'x', 12 from posts", sqlMySQL) {
		for _, token := range statement.tokens {
			if token.Small != 0 || token.Bit != 0 || (token.isLiteral() && token.Text != "") {
				t.Errorf("a token outside SET keeps a literal: %+v", token)
			}
		}
	}
}

// FuzzSQLLogReadersNeverPanic feeds arbitrary bytes to every reader and the
// workload behind it: a log is a file the owner captured, and a cut or
// binary-looking one must be counted or refused, never crash the command.
func FuzzSQLLogReadersNeverPanic(f *testing.F) {
	for _, seed := range []string{sqlSlowLogFixture, sqlGeneralLogFixture, sqlPostgresLogFixture, "calls,query\n1,\"select\n", "A\tB\n1\t2\n", "\x00\xff\n\t\t 1 Query\t", "# Query_time: x\n(((\n"} {
		f.Add(seed)
	}
	schema, err := readSQLSchema(strings.NewReader(sqlShapeTestSchema), sqlMySQL)
	if err != nil {
		f.Fatal(err)
	}
	index := newSQLSchemaIndex(schema)
	f.Fuzz(func(t *testing.T, text string) {
		for _, format := range []sqlLogFormat{sqlLogSlow, sqlLogGeneral, sqlLogPostgres, sqlLogStatements, sqlLogDigest} {
			workload := newSQLWorkload(index)
			workload.shapeCap, workload.sessionCap = 8, 4
			_, _ = readSQLLog(strings.NewReader(text), format, workload.add)
			workload.transactions()
		}
	})
}
