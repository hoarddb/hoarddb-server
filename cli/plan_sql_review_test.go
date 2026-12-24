package cli

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/internal/repofile"
)

// planSQLText writes a schema file and plans it with the extra arguments.
func planSQLText(t *testing.T, name, text string, extra ...string) (int, string, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(path, []byte(text), 0o600); err != nil {
		t.Fatal(err)
	}
	return planSQLRun(t, append([]string{path, "--no-input", "--out", "-"}, extra...)...)
}

func sqlExportOf(dialect string, key []string, columns ...planSQLExportColumn) string {
	return planSQLExportCommand(planSQLExportRequest{Dialect: dialect, Table: "groups", Key: key, Columns: columns, File: "t.jsonl"})
}

// TestSQLExportQuotesEveryIdentifier: a column named user is the current role
// in PostgreSQL when bare, and groups is reserved in MySQL 8, so no name is
// written bare, in either dialect, and a quote inside a name is doubled.
func TestSQLExportQuotesEveryIdentifier(t *testing.T) {
	columns := []planSQLExportColumn{{alias: "user", column: "user", kind: "string"}, {alias: "odd", column: `we"ird` + "`name", kind: "string"}}
	postgres := sqlExportOf("postgres", []string{"id"}, columns...)
	for _, want := range []string{`\"user\" AS \"user\"`, `FROM \"groups\"`, `\"we\"\"ird` + "\\`name" + `\" AS \"odd\"`} {
		if !strings.Contains(postgres, want) {
			t.Errorf("PostgreSQL command lacks %q:\n%s", want, postgres)
		}
	}
	mysql := sqlExportOf("mysql", []string{"id"}, columns...)
	for _, want := range []string{"'user', \\`user\\`", "FROM \\`groups\\`", planShellQuote("`we\"ird``name`")} {
		if !strings.Contains(mysql, want) {
			t.Errorf("MySQL command lacks %q:\n%s", want, mysql)
		}
	}
}

// TestSQLExportMySQLUsesUTF8: under a C locale the mysql client reads latin1
// and turns non-ASCII text into ?, so the command says utf8mb4.
func TestSQLExportMySQLUsesUTF8(t *testing.T) {
	if got := sqlExportOf("mysql", []string{"id"}); !strings.Contains(got, "mysql --default-character-set=utf8mb4 ") {
		t.Errorf("no character set in %s", got)
	}
	if got := sqlExportOf("postgres", []string{"id"}); !strings.Contains(got, "PGCLIENTENCODING=UTF8 psql") {
		t.Errorf("no client encoding in %s", got)
	}
}

// TestSQLExportWrapsDecimalAndUUID: ingest reads a decimal or a uuid only as
// extended JSON, so the export writes the wrapper in both dialects.
func TestSQLExportWrapsDecimalAndUUID(t *testing.T) {
	columns := []planSQLExportColumn{{alias: "price", column: "price", kind: "decimal"}, {alias: "ref", column: "ref", kind: "uuid"}}
	mysql := sqlExportOf("mysql", []string{"id"}, columns...)
	postgres := sqlExportOf("postgres", []string{"id"}, columns...)
	for _, want := range []string{"JSON_OBJECT('\\$numberDecimal', CAST(\\`price\\` AS CHAR))", "JSON_OBJECT('\\$uuid', CAST(\\`ref\\` AS CHAR))"} {
		if !strings.Contains(mysql, want) {
			t.Errorf("MySQL command lacks %q:\n%s", want, mysql)
		}
	}
	for _, want := range []string{`json_build_object('\$numberDecimal', \"price\"::numeric::text)`, `json_build_object('\$uuid', \"ref\"::text)`} {
		if !strings.Contains(postgres, want) {
			t.Errorf("PostgreSQL command lacks %q:\n%s", want, postgres)
		}
	}
}

// TestSQLSchemaQualifiedTablesKeepTheirSchema: a table outside the default
// schema is read from that schema, and two tables of one name in two schemas
// are refused naming the fix.
func TestSQLSchemaQualifiedTablesKeepTheirSchema(t *testing.T) {
	dump := "-- PostgreSQL database dump\nCREATE TABLE other.things (id integer NOT NULL, label text);\nALTER TABLE ONLY other.things ADD CONSTRAINT things_pkey PRIMARY KEY (id);\n"
	code, plan, stderr := planSQLText(t, "s.sql", dump)
	if code != ExitOK || !strings.Contains(plan, `FROM \"other\".\"things\"`) {
		t.Fatalf("exit %d; the export must read FROM other.things:\n%s\n%s", code, plan, stderr)
	}
	code, _, stderr = planSQLText(t, "s.sql", dump+"CREATE TABLE public.things (id integer NOT NULL);\n")
	if code != ExitUsage || !strings.Contains(stderr, "tables named things exist in more than one schema (other and public)") ||
		!strings.Contains(stderr, "pg_dump --schema-only -n <schema>") {
		t.Errorf("exit %d, stderr %q: want the collision refused with the -n fix", code, stderr)
	}
}

// TestSQLExportPrefixesGroupedKeys: numbered tables each have their own ids,
// which collide when the tables load into one bucket, so _id carries the table.
func TestSQLExportPrefixesGroupedKeys(t *testing.T) {
	command := planSQLExportCommand(planSQLExportRequest{Dialect: "mysql", Table: "page_views_001", Key: []string{"id"}, PrefixKey: true, File: "p.jsonl"})
	if !strings.Contains(command, "CONCAT_WS(':', 'page_views_001', \\`id\\`)") {
		t.Errorf("a grouped table's _id is not prefixed:\n%s", command)
	}
	command = planSQLExportCommand(planSQLExportRequest{Dialect: "postgres", Table: "public.page_views_001", Key: []string{"id"}, PrefixKey: true, File: "p.jsonl"})
	if !strings.Contains(command, `concat_ws(':', 'public.page_views_001', \"id\")`) {
		t.Errorf("a grouped table's _id is not prefixed:\n%s", command)
	}
}

// TestSQLCompositeKeyTablesExport: a table keyed by two columns, a link table
// above all, gets an export whose _id is the key columns joined.
func TestSQLCompositeKeyTablesExport(t *testing.T) {
	code, plan, stderr := planSQLText(t, "s.sql", "-- MySQL dump\nCREATE TABLE `a` (`id` int NOT NULL, PRIMARY KEY (`id`));\nCREATE TABLE `b` (`id` int NOT NULL, PRIMARY KEY (`id`));\n"+
		"CREATE TABLE `a_b` (`a_id` int NOT NULL, `b_id` int NOT NULL, `role` varchar(10), PRIMARY KEY (`a_id`,`b_id`));\n")
	if code != ExitOK {
		t.Fatalf("exit %d: %s", code, stderr)
	}
	for _, want := range []string{"JSON_OBJECT('_id', CONCAT_WS(':', \\`a_id\\`, \\`b_id\\`), 'a_id', \\`a_id\\`", "`hoarddb ingest a_b.jsonl --into app.AB`", "has a composite key, so _id is its columns (a_id, b_id) joined with"} {
		if !strings.Contains(plan, want) {
			t.Errorf("the plan lacks %q:\n%s", want, plan)
		}
	}
}

// TestSQLAnsiQuotesDumpIsRead: a mysqldump made with --compatible=ansi writes
// "name" for an identifier, which MySQL's normal reading takes as a string.
// It is read, and a dump whose CREATE TABLE names cannot be read is refused,
// never planned as nothing.
func TestSQLAnsiQuotesDumpIsRead(t *testing.T) {
	ansi := "-- MySQL dump 10.13\n/*!40101 SET @OLD_SQL_MODE=@@SQL_MODE, SQL_MODE='ANSI' */;\nCREATE TABLE \"comments\" (\n  \"id\" int NOT NULL,\n  \"body\" text,\n  PRIMARY KEY (\"id\")\n);\n"
	code, plan, stderr := planSQLText(t, "ansi.sql", ansi)
	if code != ExitOK || !strings.Contains(plan, "create bucket Comment { body string }") {
		t.Errorf("exit %d: the ANSI dump was not read:\n%s\n%s", code, plan, stderr)
	}
	code, plan, stderr = planSQLText(t, "plain.sql", strings.Replace(ansi, "SQL_MODE='ANSI'", "SQL_MODE=''", 1))
	if code != ExitUsage || plan != "" || !strings.Contains(stderr, "1 CREATE TABLE statements and none of them could be read as a table") ||
		!strings.Contains(stderr, "--compatible=ansi") {
		t.Errorf("exit %d, stderr %q: an unreadable dump must be refused, naming the fix", code, stderr)
	}
}

// TestPlanSQLVerdictPointsAtAddLog: a schema alone says where the verdict
// comes from, and the user page says the same.
func TestPlanSQLVerdictPointsAtAddLog(t *testing.T) {
	_, plan, _ := planSQLRun(t, sqlFixtureDir+"blog.mysql.sql", "--no-input", "--out", "-")
	if !strings.Contains(plan, "### Verdict: not decided: no query log, so no rule has anything to count. Add --log") {
		t.Errorf("the plan does not say Add --log:\n%s", plan)
	}
	page := repofile.Read(t, "docs/user/plan.md")
	if strings.Contains(string(page), "comes in a later version") {
		t.Errorf("the user page still says reading a log comes in a later version")
	}
}

// TestSQLTypeMapping covers the types that are easy to get wrong: bit(1) is a
// bool, a JSON column is any, an unsigned bigint is noted, and dates keep
// fractions.
func TestSQLTypeMapping(t *testing.T) {
	schema, err := readSQLSchema(strings.NewReader("CREATE TABLE t (id bigint unsigned NOT NULL, flag bit(1), doc json, PRIMARY KEY (id));\n"), sqlMySQL)
	if err != nil {
		t.Fatal(err)
	}
	model, err := sqlSchemaModel(sqlModelRequest{schema: schema, maxBuckets: defaultMaxBuckets})
	if err != nil {
		t.Fatal(err)
	}
	kind := sqlModelKind(t, model, "t")
	if got := sqlModelField(t, kind, "flag").Type; got != "bool" {
		t.Errorf("bit(1) is %s, want bool", got)
	}
	if got := sqlModelField(t, kind, "doc").Type; got != "any" {
		t.Errorf("a json column is %s, want any: a schema cannot say it always holds an object", got)
	}
	if !sqlHasNote(model, "bigint unsigned columns can hold a value above 9223372036854775807, which does not fit the int type, and ingest refuses that row: t.id") {
		t.Errorf("no note for the unsigned bigint: %q", model.Notes)
	}
	if got := sqlExportOf("mysql", []string{"id"}, planSQLExportColumn{alias: "at", column: "at", kind: "datetime"}); !strings.Contains(got, "%s.%fZ") {
		t.Errorf("fractional seconds are dropped:\n%s", got)
	}
}

// TestPlanSQLWordsSayWhereAFactCameFrom: nothing was sampled and nothing was
// measured, so a plan from a schema says "declared", "inferred from the column
// name" and "from the schema", never "sampled" or "per mille resolve".
func TestPlanSQLWordsSayWhereAFactCameFrom(t *testing.T) {
	_, plan, _ := planSQLRun(t, sqlFixtureDir+"blog.mysql.sql", "--no-input", "--out", "-")
	for _, banned := range []string{"per mille resolve", "every sampled document"} {
		if strings.Contains(plan, banned) {
			t.Errorf("the plan says %q about a schema", banned)
		}
	}
	if !strings.Contains(plan, "has a single-column key in the schema: the key") {
		t.Errorf("the plan does not say the key comes from the schema")
	}
	model := sqlFixtureModel(t, "blog.mysql.sql", sqlMySQL, nil)
	var notes []string
	for _, signal := range detectAll(model, DefaultPlanThresholds()) {
		notes = append(notes, signal.Note)
	}
	all := strings.Join(notes, "\n")
	for _, want := range []string{"comments.post_id refers to posts (inferred from the column name)", "posts.author_id refers to users (declared by a foreign key)"} {
		if !strings.Contains(all, want) {
			t.Errorf("the evidence lacks %q:\n%s", want, all)
		}
	}
	if strings.Contains(all, "per mille") {
		t.Errorf("the evidence of a schema claims a per-mille resolve")
	}
}

// TestSQLReadsRefuseWhatIsCutOrUnreadable: a cut-off dump, a pg_dump archive,
// and UTF-16 text are each refused with a text that says what happened.
func TestSQLReadsRefuseWhatIsCutOrUnreadable(t *testing.T) {
	for _, tc := range []struct{ name, content, want string }{
		{"cut.sql", "-- MySQL dump\nCREATE TABLE `a` (`id` int, `note` varchar(10) DEFAULT 'abc", "ends inside a quoted string, a comment or a parenthesis: the dump is cut off"},
		{"open.sql", "-- MySQL dump\nCREATE TABLE `a` (`id` int,", "ends inside a quoted string, a comment or a parenthesis: the dump is cut off"},
		{"archive.dump", "PGDMP\x01\x0e\x00 and so on", "this is a pg_dump archive (custom or tar format), not SQL text. Run 'pg_restore -s -f schema.sql "},
		{"wide.sql", "\xff\xfeC\x00R\x00E\x00", "this file is UTF-16 text, which hoarddb plan does not read. Run 'iconv -f UTF-16 -t UTF-8 "},
	} {
		code, plan, stderr := planSQLText(t, tc.name, tc.content)
		if code != ExitUsage || plan != "" || !strings.Contains(stderr, tc.want) {
			t.Errorf("%s: exit %d, stderr %q, want %q", tc.name, code, stderr, tc.want)
		}
	}
	tar := make([]byte, 600)
	copy(tar[257:], "ustar")
	if code, _, stderr := planSQLText(t, "archive.tar", string(tar)); code != ExitUsage || !strings.Contains(stderr, "pg_dump archive") {
		t.Errorf("a tar archive: exit %d, stderr %q", code, stderr)
	}
}

// TestSQLMultiDatabaseDump: a dump of several databases is planned one at a
// time, the server's own databases are never planned, a temporary table is
// skipped with a note, and CREATE TABLE ... LIKE is noted.
func TestSQLMultiDatabaseDump(t *testing.T) {
	dump := "-- MySQL dump 10.13\nCREATE DATABASE `shop`;\nUSE `shop`;\nCREATE TABLE `orders` (`id` int NOT NULL, PRIMARY KEY (`id`));\n" +
		"CREATE TEMPORARY TABLE `scratch` (`id` int);\nCREATE TABLE `orders_copy` LIKE `orders`;\n" +
		"CREATE DATABASE `blog`;\nUSE `blog`;\nCREATE TABLE `posts` (`id` int NOT NULL, PRIMARY KEY (`id`));\n" +
		"USE `mysql`;\nCREATE TABLE `user` (`Host` char(60) NOT NULL, PRIMARY KEY (`Host`));\n"
	code, _, stderr := planSQLText(t, "all.sql", dump)
	if code != ExitUsage || !strings.Contains(stderr, "holds 2 databases (blog, shop). Plan one with --database <name>, such as --database blog") {
		t.Fatalf("exit %d, stderr %q: want the choice of database refused", code, stderr)
	}
	code, plan, stderr := planSQLText(t, "all.sql", dump, "--database", "shop")
	if code != ExitOK || strings.Contains(plan, "Post") || strings.Contains(plan, "bucket User") || strings.Contains(plan, "Host") {
		t.Fatalf("exit %d: --database shop must plan only shop:\n%s\n%s", code, plan, stderr)
	}
	for _, want := range []string{"create bucket Order {", "create temporary table x1", "create table like x1"} {
		if !strings.Contains(plan, want) {
			t.Errorf("the plan lacks %q:\n%s", want, plan)
		}
	}
	if code, _, stderr := planSQLText(t, "all.sql", dump, "--database", "nope"); code != ExitUsage || !strings.Contains(stderr, `has no database "nope" with tables in it (it has: blog, shop)`) {
		t.Errorf("exit %d, stderr %q", code, stderr)
	}
	code, plan, _ = planSQLText(t, "all.sql", "-- MySQL dump\nUSE `mysql`;\nCREATE TABLE `user` (`Host` char(60), PRIMARY KEY (`Host`));\nCREATE TABLE `real` (`id` int, PRIMARY KEY (`id`));\n")
	if code == ExitOK && strings.Contains(plan, "Host") {
		t.Errorf("a system table was planned:\n%s", plan)
	}
}

// TestSQLPolymorphicReferenceIsNamed: x_id beside x_type can point at any
// table, and the note says so instead of listing it as an unresolved column.
func TestSQLPolymorphicReferenceIsNamed(t *testing.T) {
	_, plan, _ := planSQLText(t, "p.sql", "-- MySQL dump\nCREATE TABLE `notes` (`id` int NOT NULL, `commentable_type` varchar(30), `commentable_id` int, `body` text, PRIMARY KEY (`id`));\n")
	if !strings.Contains(plan, "polymorphic references (an id column with a matching type column, such as commentable_type and commentable_id) can point at any table, so no reference is read: notes.commentable_id") {
		t.Errorf("no polymorphic note:\n%s", plan)
	}
	if strings.Contains(plan, "name no table, so no reference is read: notes.commentable_id") {
		t.Errorf("the polymorphic column is also listed as unresolved")
	}
}

// TestSQLReaderKeepsNoBannedNames: value and item say nothing about what they
// hold, so this code does not use them as names.
func TestSQLReaderKeepsNoBannedNames(t *testing.T) {
	for _, file := range []string{"plan_sql_lex.go", "plan_sql_ddl.go", "plan_sql_model.go", "plan_sql_input.go", "plan_sql_export.go"} {
		source, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		for number, line := range strings.Split(string(source), "\n") {
			if strings.HasPrefix(strings.TrimSpace(line), "//") {
				continue
			}
			for _, banned := range []string{" item ", " item,", "(item ", " value :=", " value =", " items "} {
				if strings.Contains(line, banned) {
					t.Errorf("%s:%d uses the banned name in %q", file, number+1, strings.TrimSpace(line))
				}
			}
		}
	}
}
