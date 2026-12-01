package cli

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// readSQLFixture reads a schema fixture from testdata/plan/sql.
func readSQLFixture(t *testing.T, name string, dialect sqlDialect) *sqlSchema {
	t.Helper()
	file, err := os.Open(filepath.Join("testdata", "plan", "sql", name))
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := file.Close(); err != nil {
			t.Errorf("close %s: %v", name, err)
		}
	}()
	schema, err := readSQLSchema(file, dialect)
	if err != nil {
		t.Fatalf("reading %s: %v", name, err)
	}
	return schema
}

func sqlTableNames(schema *sqlSchema) string {
	var names []string
	for _, table := range schema.tables {
		names = append(names, table.name)
	}
	return strings.Join(names, ",")
}

func sqlViewNames(schema *sqlSchema) string {
	var names []string
	for _, view := range schema.views {
		names = append(names, view.name)
	}
	return strings.Join(names, ",")
}

func sqlMustFind(t *testing.T, schema *sqlSchema, name string) *sqlTable {
	t.Helper()
	table := schema.find(name)
	if table == nil {
		t.Fatalf("table %s not read; tables are %s", name, sqlTableNames(schema))
	}
	return table
}

// sqlIndexText writes an index as "(a,b)" or "unique(a)" so a test reads it at a glance.
func sqlIndexText(index sqlIndex) string {
	text := "(" + strings.Join(index.columns, ",") + ")"
	if index.unique {
		text = "unique" + text
	}
	if index.partial {
		text += "partial"
	}
	return text
}

func sqlIndexTexts(table *sqlTable) []string {
	var texts []string
	for _, index := range table.indexes {
		texts = append(texts, sqlIndexText(index))
	}
	return texts
}

func sqlForeignTexts(table *sqlTable) []string {
	var texts []string
	for _, key := range table.foreign {
		texts = append(texts, fmt.Sprintf("%s->%s", strings.Join(key.columns, ","), key.table))
	}
	return texts
}

func sqlColumnTypes(table *sqlTable) string {
	var texts []string
	for _, column := range table.columns {
		text := column.name + ":" + column.base
		if column.width > 0 {
			text += fmt.Sprintf("(%d)", column.width)
		}
		if column.array {
			text += "[]"
		}
		texts = append(texts, text)
	}
	return strings.Join(texts, " ")
}

// TestSQLDDLReadsTablesKeysAndForeignKeys reads the same blog schema as
// mysqldump 8.4 writes it (keys inside CREATE TABLE) and as pg_dump 16 writes
// it (keys in ALTER TABLE ONLY and CREATE INDEX after the tables), and the
// CRM schema as mysqldump 5.7 (no foreign keys, MyISAM) and pg_dump 16.
func TestSQLDDLReadsTablesKeysAndForeignKeys(t *testing.T) {
	t.Run("mysqldump 8.4 blog", func(t *testing.T) {
		schema := readSQLFixture(t, "blog.mysql.sql", sqlMySQL)
		if got, want := sqlTableNames(schema), "users,posts,comments,tags,post_tags,page_views_001,page_views_002"; got != want {
			t.Fatalf("tables %s, want %s", got, want)
		}
		users := sqlMustFind(t, schema, "users")
		if !slices.Equal(users.primaryKey, []string{"id"}) {
			t.Errorf("users primary key %v, want [id]", users.primaryKey)
		}
		if got, want := sqlColumnTypes(users), "id:bigint email:varchar(255) name:varchar(120) avatar:longblob active:tinyint(1) created_at:datetime"; got != want {
			t.Errorf("users columns %q, want %q", got, want)
		}
		if got := sqlIndexTexts(users); !slices.Equal(got, []string{"unique(email)"}) {
			t.Errorf("users indexes %v, want [unique(email)]", got)
		}
		posts := sqlMustFind(t, schema, "posts")
		if got := sqlForeignTexts(posts); !slices.Equal(got, []string{"author_id->users"}) {
			t.Errorf("posts foreign keys %v, want [author_id->users]", got)
		}
		if got := sqlIndexTexts(posts); !slices.Equal(got, []string{"(author_id,created_at)"}) {
			t.Errorf("posts indexes %v", got)
		}
		postTags := sqlMustFind(t, schema, "post_tags")
		if !slices.Equal(postTags.primaryKey, []string{"post_id", "tag_id"}) || len(postTags.foreign) != 2 {
			t.Errorf("post_tags key %v with %d foreign keys, want a composite key and 2", postTags.primaryKey, len(postTags.foreign))
		}
		if got := sqlViewNames(schema); got != "recent_posts" {
			t.Errorf("views %q, want recent_posts", got)
		}
		if schema.skipped["create trigger"] != 1 {
			t.Errorf("the trigger was counted %d times, want once", schema.skipped["create trigger"])
		}
	})

	t.Run("pg_dump 16 blog", func(t *testing.T) {
		schema := readSQLFixture(t, "blog.postgres.sql", sqlPostgres)
		if got, want := sqlTableNames(schema), "users,posts,comments,tags,post_tags,page_views"; got != want {
			t.Fatalf("tables %s, want %s", got, want)
		}
		if got := sqlColumnTypes(sqlMustFind(t, schema, "posts")); !strings.Contains(got, "tags:text[]") || !strings.Contains(got, "created_at:timestamptz") {
			t.Errorf("posts columns %q: want tags:text[] and created_at:timestamptz", got)
		}
		if got := sqlMustFind(t, schema, "users").primaryKey; !slices.Equal(got, []string{"id"}) {
			t.Errorf("users primary key %v, want [id] from ALTER TABLE ONLY", got)
		}
		if got := sqlIndexTexts(sqlMustFind(t, schema, "users")); !slices.Equal(got, []string{"unique(email)"}) {
			t.Errorf("users indexes %v, want the UNIQUE constraint", got)
		}
		if got := sqlIndexTexts(sqlMustFind(t, schema, "tags")); !slices.Equal(got, []string{"unique(name)"}) {
			t.Errorf("tags indexes %v, want the CREATE UNIQUE INDEX", got)
		}
		if got := sqlForeignTexts(sqlMustFind(t, schema, "post_tags")); !slices.Equal(got, []string{"post_id->posts", "tag_id->tags"}) {
			t.Errorf("post_tags foreign keys %v", got)
		}
		if got := sqlViewNames(schema); got != "recent_posts" {
			t.Errorf("views %q, want recent_posts", got)
		}
		if schema.skipped["create function"] != 1 {
			t.Errorf("the $$ function was counted %d times, want once", schema.skipped["create function"])
		}
		if !slices.ContainsFunc(schema.notes, func(note string) bool { return strings.Contains(note, "page_views has 1 partitions") }) {
			t.Errorf("no note about the partition; notes: %q", schema.notes)
		}
	})

	t.Run("mysqldump 5.7 crm without foreign keys", func(t *testing.T) {
		schema := readSQLFixture(t, "crm.mysql.sql", sqlMySQL)
		for _, table := range schema.tables {
			if len(table.foreign) != 0 {
				t.Errorf("%s has foreign keys %v; the fixture declares none", table.name, sqlForeignTexts(table))
			}
		}
		if got := sqlViewNames(schema); got != "visible_accounts" {
			t.Errorf("views %q: the stub table of the view must be replaced by the view", got)
		}
		if schema.find("visible_accounts") != nil {
			t.Errorf("the stub table of the view was kept as a table")
		}
		contacts := sqlMustFind(t, schema, "contacts")
		if got := sqlIndexTexts(contacts); !slices.Equal(got, []string{"(account_id)", "(last_name,first_name)"}) {
			t.Errorf("contacts indexes %v, want the two btree keys (the FULLTEXT key is skipped)", got)
		}
		if schema.skipped["fulltext key"] != 1 {
			t.Errorf("the FULLTEXT key was counted %d times, want once", schema.skipped["fulltext key"])
		}
		if got := sqlColumnTypes(sqlMustFind(t, schema, "deals")); !strings.Contains(got, "stage:enum") || !strings.Contains(got, "value:decimal(12)") {
			t.Errorf("deals columns %q", got)
		}
	})

	t.Run("pg_dump 16 crm", func(t *testing.T) {
		schema := readSQLFixture(t, "crm.postgres.sql", sqlPostgres)
		if got := sqlMustFind(t, schema, "deal_lines").primaryKey; !slices.Equal(got, []string{"deal_id", "line_no"}) {
			t.Errorf("deal_lines primary key %v, want the composite key", got)
		}
		if word, ok := schema.userTypes["deal_stage"]; !ok || word != "string" {
			t.Errorf("enum type deal_stage not read: %v", schema.userTypes)
		}
		if word := schema.userTypes["money_amount"]; word != "decimal" {
			t.Errorf("domain money_amount read as %q, want decimal", word)
		}
		if schema.skipped["expression index"] != 1 {
			t.Errorf("the lower(email) index was counted %d times, want once", schema.skipped["expression index"])
		}
		if got := sqlIndexTexts(sqlMustFind(t, schema, "activities")); !slices.Equal(got, []string{"(contact_id,happened_at)"}) {
			t.Errorf("activities indexes %v (DESC must not leak into a column name)", got)
		}
	})

	t.Run("partial index", func(t *testing.T) {
		schema := readSQLFixture(t, "queue.postgres.sql", sqlPostgres)
		jobs := sqlMustFind(t, schema, "jobs")
		if got := sqlIndexTexts(jobs); !slices.Equal(got, []string{"(queue_id,status,run_at,id)", "(run_at)partial"}) {
			t.Errorf("jobs indexes %v", got)
		}
	})
}

// TestSQLDDLSkipsDataUnread proves a dump with data is accepted and that no
// row is read as SQL: a statement inside a string and a CREATE TABLE inside a
// COPY row are data, not DDL.
func TestSQLDDLSkipsDataUnread(t *testing.T) {
	mysql := "CREATE TABLE a (id int NOT NULL, PRIMARY KEY (id));\n" +
		"INSERT INTO a VALUES (1),(2);\nINSERT INTO a VALUES ('x''; CREATE TABLE evil (id int); --');\n"
	schema, err := readSQLSchema(strings.NewReader(mysql), sqlMySQL)
	if err != nil {
		t.Fatal(err)
	}
	if got := sqlTableNames(schema); got != "a" {
		t.Errorf("MySQL: tables %q, want only a: a string in INSERT data was read as DDL", got)
	}
	if schema.dataBytes == 0 {
		t.Errorf("MySQL: no data bytes were counted as skipped")
	}

	postgres := "SET standard_conforming_strings = on;\nCREATE TABLE a (id int NOT NULL);\n" +
		"COPY a (id) FROM stdin;\nCREATE TABLE evil (id int);\n'unterminated\n\\.\nCREATE TABLE b (id int);\n"
	schema, err = readSQLSchema(strings.NewReader(postgres), sqlPostgres)
	if err != nil {
		t.Fatal(err)
	}
	if got := sqlTableNames(schema); got != "a,b" {
		t.Errorf("PostgreSQL: tables %q, want a,b: a COPY row was read as DDL, or the end of COPY was missed", got)
	}
	wantBytes := int64(len("\nCREATE TABLE evil (id int);\n'unterminated\n\\.\n"))
	if schema.dataBytes != wantBytes {
		t.Errorf("PostgreSQL: %d data bytes skipped, want %d", schema.dataBytes, wantBytes)
	}

	large := "CREATE TABLE a (id int);\nCREATE TABLE big (note text DEFAULT '" + strings.Repeat("x", 2<<20) + "');\nCREATE TABLE c (id int);\n"
	schema, err = readSQLSchema(strings.NewReader(large), sqlMySQL)
	if err != nil {
		t.Fatal(err)
	}
	if got := sqlTableNames(schema); got != "a,c" {
		t.Errorf("a statement over 1 MiB: tables %q, want a,c with the large one counted as not understood", got)
	}
	if schema.skipped["statement over 1 MiB"] != 1 {
		t.Errorf("the oversize statement was counted %d times, want once", schema.skipped["other"])
	}
}
