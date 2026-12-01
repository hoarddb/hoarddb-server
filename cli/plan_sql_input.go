package cli

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
)

// planSQLHeadBytes is how much of a file decides whether it is SQL and which
// dialect (spec section 2).
const planSQLHeadBytes = 64 * 1024

// planSQLDumpFixes name the commands that make a schema file, in the words of
// the refusals that need them.
const planSQLDumpFixes = "'mysqldump --no-data <db> > schema.sql' or 'pg_dump --schema-only <db> > schema.sql'"

// planCountsCommands are printed by --help: R14 points there.
const planCountsCommands = `Row counts for --counts, one command for your database:
  mysql -B -N -e "SELECT table_name, table_rows FROM information_schema.tables WHERE table_schema = DATABASE()" <db> > counts.tsv
  psql -At -F $'\t' -c "SELECT relname, n_live_tup FROM pg_stat_user_tables" <db> > counts.tsv
`

// planLogCommands are printed by --help: one capture command per log format.
// --log reads each of them, and a refusal names the one it needs.
const planLogCommands = `
Query logs for --log, to see how the application reads (a schema alone cannot):
  MySQL general log:  SET GLOBAL general_log = ON;   (then OFF; one file per capture)
  MySQL slow log:     SET GLOBAL long_query_time = 0; SET GLOBAL slow_query_log = ON;   (reconnect the application)
  MySQL digest table: ` + planDigestSQL + `
  PostgreSQL log:     ALTER SYSTEM SET log_min_duration_statement = 0; SELECT pg_reload_conf();   (log_destination = 'stderr')
  PostgreSQL stats:   ` + planPGSSCopy + `
A log never prints a value from your data: every literal becomes ? before it is read.
`

// planSQLCandidate says whether the one positional path is a SQL schema file
// this run reads. It refuses what is plainly SQL but unreadable, and what is
// neither SQL nor a format the other inputs read. A path it does not claim
// goes on to the dump reader unchanged.
func planSQLCandidate(options planOptions) (string, bool, error) {
	if len(options.paths) == 0 {
		return "", false, nil
	}
	if len(options.paths) > 1 {
		for _, path := range options.paths {
			if strings.HasSuffix(strings.ToLower(path), ".sql") {
				return "", false, refuse(path+" is a SQL schema, and a SQL schema is planned alone",
					"Run 'hoarddb plan "+path+"' by itself, without other files")
			}
		}
		return "", false, nil
	}
	path := options.paths[0]
	stat, err := os.Stat(path)
	if err != nil || stat.IsDir() {
		return "", false, nil
	}
	lower := strings.ToLower(path)
	switch ext := filepath.Ext(lower); {
	case ext == ".bson", ext == ".jsonl", ext == ".ndjson", ext == ".json":
		return "", false, nil
	case strings.HasSuffix(lower, ".sql.gz"):
		return "", false, refuse(fmt.Sprintf("%s: this version reads uncompressed SQL, .bson and JSON Lines only", path),
			fmt.Sprintf("Run 'gunzip -k %s' and plan %s", path, strings.TrimSuffix(path, ".gz")))
	case ext == ".gz":
		return "", false, nil
	}
	head, err := planReadSQLHead(path)
	if err != nil {
		return "", false, err
	}
	if bytes.HasPrefix(head, []byte{0x1f, 0x8b}) {
		return "", false, nil
	}
	if err := planRefuseUnreadableSQL(path, head); err != nil {
		return "", false, err
	}
	if !planLooksLikeSQL(head) {
		return "", false, refuse(path+": this is not SQL DDL or a query log hoarddb plan reads",
			"For the schema run "+planSQLDumpFixes+"; pass a query log with --log")
	}
	return path, true, nil
}

// planRefuseUnreadableSQL names the fix for a file that holds a schema in a
// form this reader does not read: a pg_dump archive, or UTF-16 text.
func planRefuseUnreadableSQL(path string, head []byte) error {
	switch {
	case bytes.HasPrefix(head, []byte("PGDMP")), len(head) > 262 && string(head[257:262]) == "ustar":
		return refuse(path+": this is a pg_dump archive (custom or tar format), not SQL text",
			fmt.Sprintf("Run 'pg_restore -s -f schema.sql %s' and plan schema.sql", path))
	case bytes.HasPrefix(head, []byte{0xff, 0xfe}), bytes.HasPrefix(head, []byte{0xfe, 0xff}):
		return refuse(path+": this file is UTF-16 text, which hoarddb plan does not read",
			fmt.Sprintf("Run 'iconv -f UTF-16 -t UTF-8 %s > schema.sql' and plan schema.sql", path))
	}
	return nil
}

func planReadSQLHead(path string) ([]byte, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, refuse(fmt.Sprintf("cannot open %s: %v", path, describeFSError(err)), "Check the path")
	}
	defer closeQuietly(file)
	head := make([]byte, planSQLHeadBytes)
	count, err := io.ReadFull(file, head)
	if err != nil && !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
		return nil, fmt.Errorf("read the start of %s: %w", path, err)
	}
	return head[:count], nil
}

// planSQLStatementWords are phrases whose presence makes a file SQL.
var planSQLStatementWords = []string{"create table", "create index", "create view", "create unique index", "alter table",
	"insert into", "-- mysql dump", "-- mariadb dump", "-- postgresql database dump", "create database", "set search_path"}

func planLooksLikeSQL(head []byte) bool {
	lower := strings.ToLower(string(head))
	for _, word := range planSQLStatementWords {
		if strings.Contains(lower, word) {
			return true
		}
	}
	return false
}

// planSQLMySQLSigns and planSQLPostgresSigns are the syntax only one
// dialect accepts, which decides a dump with no header.
var (
	planSQLMySQLSigns    = []string{"`", "engine=", "/*!", "auto_increment"}
	planSQLPostgresSigns = []string{"set search_path", "::", "$$", "alter table only", "from stdin", "create sequence"}
)

// planDetectSQLDialect reads the dump header, then the syntax. ok is false
// when both dialects or neither show.
func planDetectSQLDialect(head []byte) (sqlDialect, bool) {
	lower := strings.ToLower(string(head))
	switch {
	case strings.Contains(lower, "-- mysql dump"), strings.Contains(lower, "-- mariadb dump"):
		return sqlMySQL, true
	case strings.Contains(lower, "-- postgresql database dump"):
		return sqlPostgres, true
	}
	mysql, postgres := false, false
	for _, sign := range planSQLMySQLSigns {
		mysql = mysql || strings.Contains(lower, sign)
	}
	for _, sign := range planSQLPostgresSigns {
		postgres = postgres || strings.Contains(lower, sign)
	}
	switch {
	case mysql && !postgres:
		return sqlMySQL, true
	case postgres && !mysql:
		return sqlPostgres, true
	}
	return "", false
}

// planModelFromSQL reads the schema file at path and builds its model; the
// schema is returned too, for the query log to be read against.
func planModelFromSQL(path string, options planOptions) (*PlanModel, *sqlSchema, error) {
	head, err := planReadSQLHead(path)
	if err != nil {
		return nil, nil, err
	}
	dialect := sqlDialect(options.dialect)
	if dialect == "" {
		var decided bool
		if dialect, decided = planDetectSQLDialect(head); !decided {
			return nil, nil, refuse(path+": cannot tell MySQL DDL from PostgreSQL DDL (no dump header, no syntax only one of them accepts)",
				"Pass --dialect mysql or --dialect postgres")
		}
	}
	lowerHead := strings.ToLower(string(head))
	ansi := dialect == sqlMySQL && strings.Contains(lowerHead, "sql_mode") && strings.Contains(lowerHead, "ansi")
	file, err := os.Open(path)
	if err != nil {
		return nil, nil, refuse(fmt.Sprintf("cannot open %s: %v", path, describeFSError(err)), "Check the path")
	}
	defer closeQuietly(file)
	schema, err := readSQLSchemaWith(file, sqlReadOptions{Dialect: dialect, AnsiQuotes: ansi})
	if err != nil {
		return nil, nil, fmt.Errorf("read the schema %s: %w", path, err)
	}
	if schema.truncated {
		return nil, nil, refuse(path+" ends inside a quoted string, a comment or a parenthesis: the dump is cut off",
			"Run "+planSQLDumpFixes+" again, and check that the disk was not full")
	}
	if schema.createTables == 0 {
		return nil, nil, refuse(path+" holds no CREATE TABLE statement", "Run "+planSQLDumpFixes+" and pass that file")
	}
	if err := planChooseDatabase(path, schema, options.database); err != nil {
		return nil, nil, err
	}
	if err := planRefuseSchemaCollisions(schema); err != nil {
		return nil, nil, err
	}
	if len(schema.tables) == 0 {
		return nil, nil, refuse(fmt.Sprintf("%s has %d CREATE TABLE statements and none of them could be read as a table", path, schema.createTables),
			"If the dump was made with 'mysqldump --compatible=ansi', make it again without; otherwise check the statements with 'hoarddb plan --help'")
	}
	counts, err := planSQLCounts(options.counts)
	if err != nil {
		return nil, nil, err
	}
	model, err := sqlSchemaModel(sqlModelRequest{schema: schema, counts: counts, maxBuckets: options.maxBuckets})
	return model, schema, err
}

// planSystemDatabases are never planned: a dump made with --all-databases
// carries them, and they are the server's, not the application's.
var planSystemDatabases = []string{"mysql", "sys", "information_schema", "performance_schema"}

// planChooseDatabase keeps the tables and views of one MySQL database. A dump
// of several is refused until --database names one.
func planChooseDatabase(path string, schema *sqlSchema, wanted string) error {
	var names []string
	for _, table := range schema.tables {
		if table.database != "" && !slices.Contains(planSystemDatabases, strings.ToLower(table.database)) && !slices.Contains(names, table.database) {
			names = append(names, table.database)
		}
	}
	slices.Sort(names)
	switch {
	case wanted == "" && len(names) > 1:
		return refuse(fmt.Sprintf("%s holds %d databases (%s)", path, len(names), strings.Join(names, ", ")),
			"Plan one with --database <name>, such as --database "+names[0])
	case wanted != "" && !slices.Contains(names, wanted):
		return refuse(fmt.Sprintf("%s has no database %q with tables in it (it has: %s)", path, wanted, strings.Join(names, ", ")),
			"Pass one of those with --database")
	}
	keep := func(database string) bool {
		if slices.Contains(planSystemDatabases, strings.ToLower(database)) {
			return false
		}
		return wanted == "" || database == wanted || database == ""
	}
	schema.tables = slices.DeleteFunc(schema.tables, func(table *sqlTable) bool { return !keep(table.database) })
	schema.views = slices.DeleteFunc(schema.views, func(view *sqlView) bool { return !keep(view.database) })
	return nil
}

// planRefuseSchemaCollisions refuses two tables of one name in different
// PostgreSQL schemas: they would be one kind, and their rows would mix.
func planRefuseSchemaCollisions(schema *sqlSchema) error {
	seen := map[string]string{}
	for _, table := range schema.tables {
		name := strings.ToLower(table.name)
		if other, taken := seen[name]; taken && !strings.EqualFold(other, table.schema) {
			return refuse(fmt.Sprintf("tables named %s exist in more than one schema (%s and %s)", table.name, other, table.schema),
				"Plan one schema at a time: 'pg_dump --schema-only -n <schema> <db> > schema.sql'")
		}
		seen[name] = table.schema
	}
	return nil
}

func planSQLCounts(path string) (map[string]int64, error) {
	if path == "" {
		return nil, nil
	}
	file, err := os.Open(path)
	if err != nil {
		return nil, refuse(fmt.Sprintf("cannot open the counts file %s: %v", path, describeFSError(err)), "Check the path, or leave out --counts")
	}
	defer closeQuietly(file)
	return parseSQLCounts(file)
}

// planCheckSQLFlags refuses the flags that make no sense for this input: the
// ones that belong to a schema on any other input, and the ones a schema does
// not take yet.
func planCheckSQLFlags(options planOptions, isSQL bool) error {
	switch {
	case options.dialect != "" && options.dialect != string(sqlMySQL) && options.dialect != string(sqlPostgres):
		return refuse(fmt.Sprintf("--dialect %q is not a dialect hoarddb plan reads", options.dialect), "Use --dialect mysql or --dialect postgres")
	case len(options.logs) > 0 && !isSQL:
		return refuse("--log needs the schema the log was recorded against",
			"Pass it first: 'hoarddb plan schema.sql --log <file>'; make it with 'mysqldump --no-data <db>' or 'pg_dump --schema-only <db>'")
	case len(options.logs) > 0 && options.trace != "":
		return refuse("--log and --trace both describe the access pattern; pass one",
			"To add hand-written lines, run with --save-model app.model.json, edit its trace, and plan the model file")
	case !isSQL && options.counts != "":
		return refuse("--counts gives row counts for a SQL schema, and this input is not one", "Leave out --counts, or plan a schema from "+planSQLDumpFixes)
	case !isSQL && options.database != "":
		return refuse("--database names a database in a SQL dump, and this input is not one", "Leave out --database")
	case !isSQL && options.dialect != "":
		return refuse("--dialect names the SQL of a schema, and this input is not one", "Leave out --dialect, or plan a schema from "+planSQLDumpFixes)
	case isSQL && options.trace != "":
		return refuse("--trace cannot be given with a SQL schema: the model made from a schema has no trace to add to",
			"Run 'hoarddb plan schema.sql --save-model app.model.json', then 'hoarddb plan app.model.json --trace <file>'")
	}
	return nil
}

// planSaveModelFile writes the model the producer built as a model file. Like
// --out, it will not replace a file that is not one it could have written.
func planSaveModelFile(path string, model *PlanModel, force bool) error {
	if existing, err := os.ReadFile(path); err == nil && len(bytes.TrimSpace(existing)) > 0 && !force {
		if _, parseErr := LoadPlanModel(bytes.NewReader(existing)); parseErr != nil {
			return refuse(fmt.Sprintf("%s exists and is not a model file this command wrote, so it was left alone", path),
				"Pick another file with --save-model, or overwrite it with --force")
		}
	}
	rendered, err := planEncodeModel(model)
	if err != nil {
		return err
	}
	if err := os.WriteFile(path, rendered, 0o644); err != nil {
		return refuse(fmt.Sprintf("cannot write the model file %s: %v", path, describeFSError(err)), "Pick a path you can write with --save-model")
	}
	return nil
}

// planEncodeModel renders a model as the indented JSON a model file holds.
func planEncodeModel(model *PlanModel) ([]byte, error) {
	rendered, err := json.MarshalIndent(model, "", " ")
	if err != nil {
		return nil, fmt.Errorf("encode the model: %w", err)
	}
	return append(rendered, '\n'), nil
}
