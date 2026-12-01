package cli

import (
	"fmt"
	"io"
	"slices"
	"strings"
)

// sqlStatementCap is the longest statement the reader keeps tokens for; a
// longer one is passed over and counted as not understood (spec section 2).
const sqlStatementCap = 1 << 20

// sqlColumn is one column as the schema declares it.
type sqlColumn struct {
	name string
	// base is the lower-case type name, such as varchar or double precision.
	base string
	// width is the first number in the type's parentheses, 0 when none.
	width     int
	array     bool
	notNull   bool
	unsigned  bool
	unique    bool
	inlineKey bool
}

// sqlIndex is an index or a unique key over plain columns.
type sqlIndex struct {
	columns []string
	unique  bool
	// partial is true for a PostgreSQL index with a WHERE clause: it is an
	// index, but it does not make its columns unique.
	partial bool
}

// sqlForeignKey is a declared foreign key.
type sqlForeignKey struct {
	columns    []string
	table      string
	refColumns []string
}

// sqlTable is one table the schema creates.
type sqlTable struct {
	name string
	// schema is the PostgreSQL schema the dump qualified the name with, or "".
	schema string
	// database is the MySQL database a USE line had selected, or "".
	database   string
	columns    []sqlColumn
	primaryKey []string
	indexes    []sqlIndex
	foreign    []sqlForeignKey
	// partitionOf names the table this one is a partition of, or "".
	partitionOf string
}

// sqlView is a view the schema creates; its body is kept as tokens, which
// hold no literal bytes, for the statement reader to inherit joins from.
type sqlView struct {
	name     string
	database string
	body     []sqlToken
}

// sqlSchema is what a dump declares, with what the reader passed over.
type sqlSchema struct {
	dialect sqlDialect
	tables  []*sqlTable
	views   []*sqlView
	// createTables counts CREATE TABLE statements, including partitions.
	createTables int
	// dataBytes is how much INSERT and COPY data was skipped unread.
	dataBytes int64
	// skipped counts statements not read, by a label from a fixed list.
	skipped map[string]int
	// notes are facts about the dump that the plan prints in Inputs.
	notes []string
	// userTypes maps a CREATE TYPE ... AS ENUM or CREATE DOMAIN name to a model type word.
	userTypes map[string]string
	// truncated is true when the dump ends inside a quoted string, a comment
	// or an open parenthesis.
	truncated bool
}

func (schema *sqlSchema) find(name string) *sqlTable {
	for _, table := range schema.tables {
		if strings.EqualFold(table.name, name) {
			return table
		}
	}
	return nil
}

// sqlSchemaReader reads statements one at a time off a lexer.
type sqlSchemaReader struct {
	lexer  *sqlLexer
	schema *sqlSchema
	// database is the database the last USE line selected.
	database string
}

// sqlReadOptions are the choices a read takes from the caller.
type sqlReadOptions struct {
	Dialect sqlDialect
	// AnsiQuotes reads a MySQL double quote as an identifier, as a dump made
	// with --compatible=ansi writes them.
	AnsiQuotes bool
}

// readSQLSchema reads a MySQL or PostgreSQL schema dump. Data in the dump is
// skipped unread: INSERT bodies are lexed to find their end and dropped, and
// COPY rows are passed over by line. It returns an error only when the
// stream cannot be read.
func readSQLSchema(source io.Reader, dialect sqlDialect) (*sqlSchema, error) {
	return readSQLSchemaWith(source, sqlReadOptions{Dialect: dialect})
}

// readSQLSchemaWith is readSQLSchema with the caller's options.
func readSQLSchemaWith(source io.Reader, options sqlReadOptions) (*sqlSchema, error) {
	lexer := newSQLLexer(source, options.Dialect)
	lexer.ansiQuotes = options.AnsiQuotes
	reader := &sqlSchemaReader{
		lexer:  lexer,
		schema: &sqlSchema{dialect: options.Dialect, skipped: map[string]int{}, userTypes: map[string]string{}},
	}
	for {
		first := reader.lexer.next()
		if first.Kind == sqlTokEOF {
			break
		}
		if first.Kind == sqlTokEnd {
			continue
		}
		reader.statement(first)
	}
	reader.finish()
	return reader.schema, nil
}

// statementsToRead are the first words of statements the reader keeps tokens for.
var statementsToRead = []string{"create", "alter", "copy", "set", "use"}

// statementsIgnored are the first words of statements that change nothing the
// plan reads and so are not even counted.
var statementsIgnored = []string{"lock", "unlock", "drop", "select", "comment", "grant", "revoke",
	"begin", "commit", "start", "analyze", "vacuum", "truncate", "reset", "show"}

// statement reads one statement whose first token is first.
func (r *sqlSchemaReader) statement(first sqlToken) {
	start := r.lexer.consumed
	keep := first.Kind == sqlTokIdent && slices.ContainsFunc(statementsToRead, first.is)
	r.lexer.keepSmall = keep && (first.is("create") || first.is("alter"))
	tokens := []sqlToken{first}
	tooLarge := false
	depth := 0
	for {
		token := r.lexer.next()
		if token.Kind == sqlTokEnd {
			break
		}
		if token.Kind == sqlTokEOF {
			r.schema.truncated = r.schema.truncated || depth > 0
			break
		}
		switch {
		case token.Kind == sqlTokBad:
			r.schema.truncated = true
		case token.isPunct("("):
			depth++
		case token.isPunct(")"):
			depth--
		}
		if !keep || tooLarge {
			continue
		}
		if r.lexer.consumed-start > sqlStatementCap {
			tooLarge = true
			tokens = nil
			continue
		}
		tokens = append(tokens, token)
	}
	r.lexer.keepSmall = false
	switch {
	case first.is("insert") || first.is("replace"):
		r.schema.dataBytes += r.lexer.consumed - start
	case tooLarge:
		r.schema.skipped["statement over 1 MiB"]++
	case !keep:
		r.skipUnknown(first)
	case first.is("create"):
		r.create(tokens)
	case first.is("alter"):
		r.alter(tokens)
	case first.is("copy"):
		r.copy(tokens)
	case first.is("set"):
		r.set(tokens)
	case first.is("use"):
		if len(tokens) > 1 && tokens[1].isName() {
			r.database = tokens[1].Text
		}
	}
}

// skipUnknown counts a statement whose first word is not on the ignored list.
func (r *sqlSchemaReader) skipUnknown(first sqlToken) {
	if first.Kind == sqlTokIdent && slices.ContainsFunc(statementsIgnored, first.is) {
		return
	}
	r.schema.skipped["other"]++
}

// set watches for the one SET that changes how strings are lexed.
func (r *sqlSchemaReader) set(tokens []sqlToken) {
	if len(tokens) >= 4 && tokens[1].is("standard_conforming_strings") && tokens[2].isPunct("=") {
		r.lexer.backslash = !tokens[3].is("on")
	}
}

// copy skips the rows of COPY ... FROM stdin, which follow the statement.
func (r *sqlSchemaReader) copy(tokens []sqlToken) {
	if !slices.ContainsFunc(tokens, func(token sqlToken) bool { return token.is("stdin") }) {
		return
	}
	r.schema.dataBytes += r.lexer.skipCopyData()
}

// createKinds are the objects a CREATE statement can make that the reader
// recognises; the label of a statement it does not read comes from this list.
var createKinds = []string{"table", "view", "index", "type", "domain", "sequence", "function", "procedure", "trigger",
	"event", "extension", "schema", "aggregate", "operator", "rule", "policy", "publication", "subscription",
	"server", "collation", "language", "cast", "role", "user", "database", "tablespace", "materialized"}

// createKind names what a CREATE statement makes, from the first few words.
func createKind(tokens []sqlToken) (string, int) {
	for index := 1; index < len(tokens) && index < 16; index++ {
		if tokens[index].Kind != sqlTokIdent {
			continue
		}
		for _, kind := range createKinds {
			if !tokens[index].is(kind) {
				continue
			}
			if kind == "materialized" {
				return "view", index + 1
			}
			return kind, index
		}
	}
	return "", 0
}

func (r *sqlSchemaReader) create(tokens []sqlToken) {
	kind, at := createKind(tokens)
	switch kind {
	case "table":
		if at > 1 && tokens[at-1].is("foreign") {
			r.schema.skipped["create foreign table"]++
			return
		}
		if slices.ContainsFunc(tokens[:at], func(token sqlToken) bool { return token.is("temporary") || token.is("temp") }) {
			r.schema.skipped["create temporary table"]++
			return
		}
		r.createTable(tokens, at+1)
	case "view":
		r.createView(tokens, at+1)
	case "index":
		r.createIndex(tokens, at+1)
	case "type":
		r.createType(tokens, at+1)
	case "domain":
		r.createDomain(tokens, at+1)
	case "sequence", "schema", "extension", "database", "role", "user", "tablespace", "language", "collation", "server":
	case "":
		r.schema.skipped["other"]++
	default:
		r.schema.skipped["create "+kind]++
	}
}

// sqlMatchParen returns the index of the parenthesis that closes the one at open.
func sqlMatchParen(tokens []sqlToken, open int) int {
	depth := 0
	for index := open; index < len(tokens); index++ {
		switch {
		case tokens[index].isPunct("("):
			depth++
		case tokens[index].isPunct(")"):
			depth--
			if depth == 0 {
				return index
			}
		}
	}
	return len(tokens)
}

// sqlSplitTop splits tokens at the commas outside any parenthesis.
func sqlSplitTop(tokens []sqlToken) [][]sqlToken {
	var parts [][]sqlToken
	depth, from := 0, 0
	for index, token := range tokens {
		switch {
		case token.isPunct("(") || token.isPunct("["):
			depth++
		case token.isPunct(")") || token.isPunct("]"):
			depth--
		case token.isPunct(",") && depth == 0:
			parts = append(parts, tokens[from:index])
			from = index + 1
		}
	}
	if from < len(tokens) {
		parts = append(parts, tokens[from:])
	}
	return parts
}

// sqlQualifiedName reads name or schema.name at tokens[at] and returns the
// last part and the index after it; ok is false when no name is there.
func sqlQualifiedName(tokens []sqlToken, at int) (name string, next int, ok bool) {
	_, name, next, ok = sqlQualifiedParts(tokens, at)
	return name, next, ok
}

// sqlQualifiedParts is sqlQualifiedName that also returns the part before the
// name, the schema.
func sqlQualifiedParts(tokens []sqlToken, at int) (schema, name string, next int, ok bool) {
	if at >= len(tokens) || !tokens[at].isName() {
		return "", "", at, false
	}
	name, next = tokens[at].Text, at+1
	for next+1 < len(tokens) && tokens[next].isPunct(".") && tokens[next+1].isName() {
		schema, name, next = name, tokens[next+1].Text, next+2
	}
	return schema, name, next, true
}

// sqlSkipWords skips the words in the list that start at tokens[at].
func sqlSkipWords(tokens []sqlToken, at int, words ...string) int {
	for at < len(tokens) && slices.ContainsFunc(words, tokens[at].is) {
		at++
	}
	return at
}

func (r *sqlSchemaReader) createTable(tokens []sqlToken, at int) {
	r.schema.createTables++
	at = sqlSkipWords(tokens, at, "if", "not", "exists")
	schema, name, at, ok := sqlQualifiedParts(tokens, at)
	if !ok {
		r.schema.skipped["create table (name not read)"]++
		return
	}
	table := &sqlTable{name: name, schema: schema, database: r.database}
	if at+1 < len(tokens) && tokens[at].is("partition") && tokens[at+1].is("of") {
		if parent, _, ok := sqlQualifiedName(tokens, at+2); ok {
			table.partitionOf = parent
		}
		r.addTable(table)
		return
	}
	if at < len(tokens) && tokens[at].is("like") {
		r.schema.skipped["create table like"]++
		return
	}
	if at >= len(tokens) || !tokens[at].isPunct("(") {
		r.schema.skipped["create table (not a column list)"]++
		return
	}
	closeAt := sqlMatchParen(tokens, at)
	for _, definition := range sqlSplitTop(tokens[at+1 : min(closeAt, len(tokens))]) {
		r.tableItem(table, definition)
	}
	r.addTable(table)
}

// addTable records a table; the first of two with one name wins, and the
// duplicate is noted.
func (r *sqlSchemaReader) addTable(table *sqlTable) {
	if existing := r.schema.find(table.name); existing != nil && strings.EqualFold(existing.schema, table.schema) {
		r.schema.notes = append(r.schema.notes, fmt.Sprintf("table %s is created twice in the dump; the first definition is read", table.name))
		return
	}
	r.schema.tables = append(r.schema.tables, table)
}

// tableItem reads one comma-separated definition of a CREATE TABLE body: a column or a key.
func (r *sqlSchemaReader) tableItem(table *sqlTable, definition []sqlToken) {
	if len(definition) == 0 {
		return
	}
	if definition[0].is("constraint") {
		at := 1
		if at < len(definition) && definition[at].isName() && !sqlIsKeyWord(definition[at]) {
			at++
		}
		definition = definition[at:]
		if len(definition) == 0 {
			return
		}
	}
	if r.keyItem(table, definition) {
		return
	}
	table.columns = append(table.columns, sqlParseColumn(definition))
	if column := &table.columns[len(table.columns)-1]; column.inlineKey {
		table.primaryKey = []string{column.name}
	}
	r.inlineReference(table, definition)
}

// sqlIsKeyWord reports the words that start a table-level key.
func sqlIsKeyWord(token sqlToken) bool {
	for _, word := range []string{"primary", "unique", "foreign", "check", "exclude"} {
		if token.is(word) {
			return true
		}
	}
	return false
}

// keyItem reads a table-level key or index definition and reports whether definition was one.
func (r *sqlSchemaReader) keyItem(table *sqlTable, definition []sqlToken) bool {
	switch {
	case definition[0].is("primary") && len(definition) > 1 && definition[1].is("key"):
		if columns, ok := sqlKeyColumns(definition); ok {
			table.primaryKey = columns
		}
	case definition[0].is("unique"):
		r.addIndex(table, definition, true)
	case r.schema.dialect == sqlMySQL && (definition[0].is("key") || definition[0].is("index")):
		r.addIndex(table, definition, false)
	case (definition[0].is("fulltext") || definition[0].is("spatial")) && len(definition) > 1:
		r.schema.skipped[strings.ToLower(definition[0].Text)+" key"]++
	case definition[0].is("foreign") && len(definition) > 1 && definition[1].is("key"):
		r.addForeignKey(table, definition)
	case definition[0].is("check") || definition[0].is("exclude") || definition[0].is("like") || definition[0].is("period"):
	default:
		return false
	}
	return true
}

func (r *sqlSchemaReader) addIndex(table *sqlTable, definition []sqlToken, unique bool) {
	columns, ok := sqlKeyColumns(definition)
	if !ok {
		r.schema.skipped["expression index"]++
		return
	}
	table.indexes = append(table.indexes, sqlIndex{columns: columns, unique: unique})
}

// sqlKeyColumns reads the first parenthesised column list of a key definition. ok is
// false when an element is an expression, not a column.
func sqlKeyColumns(definition []sqlToken) ([]string, bool) {
	open := slices.IndexFunc(definition, func(token sqlToken) bool { return token.isPunct("(") })
	if open < 0 {
		return nil, false
	}
	closeAt := sqlMatchParen(definition, open)
	var columns []string
	for _, element := range sqlSplitTop(definition[open+1 : min(closeAt, len(definition))]) {
		if len(element) == 0 || !element[0].isName() {
			return nil, false
		}
		if len(element) > 1 && element[1].isPunct("(") && sqlHasName(element[2:min(sqlMatchParen(element, 1), len(element))]) {
			return nil, false
		}
		columns = append(columns, element[0].Text)
	}
	return columns, len(columns) > 0
}

// sqlHasName reports a name token among tokens: a function's arguments.
func sqlHasName(tokens []sqlToken) bool {
	return slices.ContainsFunc(tokens, func(token sqlToken) bool { return token.isName() })
}

func (r *sqlSchemaReader) addForeignKey(table *sqlTable, definition []sqlToken) {
	columns, ok := sqlKeyColumns(definition)
	if !ok {
		return
	}
	references := slices.IndexFunc(definition, func(token sqlToken) bool { return token.is("references") })
	if references < 0 {
		return
	}
	target, next, ok := sqlQualifiedName(definition, references+1)
	if !ok {
		return
	}
	key := sqlForeignKey{columns: columns, table: target}
	if next < len(definition) && definition[next].isPunct("(") {
		key.refColumns, _ = sqlKeyColumns(definition[next:])
	}
	table.foreign = append(table.foreign, key)
}

// inlineReference reads "col type REFERENCES other (col)" written on a column.
func (r *sqlSchemaReader) inlineReference(table *sqlTable, definition []sqlToken) {
	references := slices.IndexFunc(definition, func(token sqlToken) bool { return token.is("references") })
	if references < 0 {
		return
	}
	target, next, ok := sqlQualifiedName(definition, references+1)
	if !ok {
		return
	}
	key := sqlForeignKey{columns: []string{table.columns[len(table.columns)-1].name}, table: target}
	if next < len(definition) && definition[next].isPunct("(") {
		key.refColumns, _ = sqlKeyColumns(definition[next:])
	}
	table.foreign = append(table.foreign, key)
}

// columnStopWords end a column's type and start its modifiers.
var columnStopWords = []string{"not", "null", "default", "primary", "unique", "references", "check", "constraint",
	"collate", "generated", "auto_increment", "autoincrement", "comment", "unsigned", "signed", "zerofill",
	"on", "as", "key", "binary", "charset", "invisible", "visible", "identity"}

// sqlParseColumn reads "name type modifiers" into a column.
func sqlParseColumn(definition []sqlToken) sqlColumn {
	column := sqlColumn{name: definition[0].Text}
	at := 1
	if at >= len(definition) {
		return column
	}
	at = sqlParseType(&column, definition, at)
	for at < len(definition) {
		switch token := definition[at]; {
		case token.is("not") && at+1 < len(definition) && definition[at+1].is("null"):
			column.notNull = true
			at++
		case token.is("primary"):
			column.inlineKey, column.notNull = true, true
		case token.is("unique"):
			column.unique = true
		case token.is("unsigned"):
			column.unsigned = true
		case token.isPunct("("):
			at = sqlMatchParen(definition, at)
		}
		at++
	}
	return column
}

// sqlParseType reads the type words and the parenthesised width that follow a
// column name, and returns the index of the first modifier.
func sqlParseType(column *sqlColumn, definition []sqlToken, at int) int {
	if !definition[at].isName() {
		return at + 1
	}
	base := strings.ToLower(definition[at].Text)
	at++
	for at+1 < len(definition) && definition[at].isPunct(".") && definition[at+1].isName() {
		base, at = strings.ToLower(definition[at+1].Text), at+2
	}
	switch base {
	case "character", "char", "bit", "national", "nchar":
		if at < len(definition) && definition[at].is("varying") {
			base += " varying"
			at++
		}
	case "double":
		if at < len(definition) && definition[at].is("precision") {
			base = "double precision"
			at++
		}
	}
	column.width, at = sqlParseWidth(definition, at)
	if base == "timestamp" || base == "time" {
		if at+2 < len(definition) && (definition[at].is("with") || definition[at].is("without")) && definition[at+1].is("time") && definition[at+2].is("zone") {
			if definition[at].is("with") {
				base += "tz"
			}
			at += 3
		}
	}
	column.base = base
	for at < len(definition) && (definition[at].isPunct("[") || definition[at].isPunct("]") || definition[at].is("array")) {
		column.array = true
		at++
	}
	for at < len(definition) && !slices.ContainsFunc(columnStopWords, definition[at].is) {
		if definition[at].isPunct("(") {
			at = sqlMatchParen(definition, at) + 1
			continue
		}
		at++
	}
	return at
}

// sqlParseWidth reads "(n)" or "(n, m)" and returns n, or 0 when there is none.
func sqlParseWidth(definition []sqlToken, at int) (int, int) {
	if at >= len(definition) || !definition[at].isPunct("(") {
		return 0, at
	}
	closeAt := sqlMatchParen(definition, at)
	width := 0
	if at+1 < len(definition) && definition[at+1].Kind == sqlTokNumber {
		width = definition[at+1].Small
	}
	return width, min(closeAt, len(definition)-1) + 1
}

func (r *sqlSchemaReader) alter(tokens []sqlToken) {
	if len(tokens) < 3 || !tokens[1].is("table") {
		return
	}
	at := sqlSkipWords(tokens, 2, "if", "exists", "only")
	name, at, ok := sqlQualifiedName(tokens, at)
	if !ok {
		return
	}
	table := r.schema.find(name)
	if table == nil {
		return
	}
	for _, action := range sqlSplitTop(tokens[at:]) {
		r.alterAction(table, action)
	}
}

// alterAction reads one ADD or ATTACH action of an ALTER TABLE.
func (r *sqlSchemaReader) alterAction(table *sqlTable, action []sqlToken) {
	if len(action) == 0 {
		return
	}
	if action[0].is("attach") && len(action) > 2 && action[1].is("partition") {
		if child, _, ok := sqlQualifiedName(action, 2); ok {
			if partition := r.schema.find(child); partition != nil {
				partition.partitionOf = table.name
			}
		}
		return
	}
	if !action[0].is("add") {
		return
	}
	definition := action[1:]
	if len(definition) > 0 && definition[0].is("constraint") {
		at := 1
		if at < len(definition) && definition[at].isName() && !sqlIsKeyWord(definition[at]) {
			at++
		}
		definition = definition[at:]
	}
	if len(definition) > 0 {
		r.keyItem(table, definition)
	}
}

func (r *sqlSchemaReader) createIndex(tokens []sqlToken, at int) {
	unique := slices.ContainsFunc(tokens[:at], func(token sqlToken) bool { return token.is("unique") })
	on := slices.IndexFunc(tokens[at:], func(token sqlToken) bool { return token.is("on") })
	if on < 0 {
		return
	}
	at += on + 1
	at = sqlSkipWords(tokens, at, "only")
	name, at, ok := sqlQualifiedName(tokens, at)
	if !ok {
		return
	}
	table := r.schema.find(name)
	if table == nil {
		return
	}
	columns, ok := sqlKeyColumns(tokens[at:])
	if !ok {
		r.schema.skipped["expression index"]++
		return
	}
	partial := slices.ContainsFunc(tokens[at:], func(token sqlToken) bool { return token.is("where") })
	table.indexes = append(table.indexes, sqlIndex{columns: columns, unique: unique && !partial, partial: partial})
}

func (r *sqlSchemaReader) createView(tokens []sqlToken, at int) {
	at = sqlSkipWords(tokens, at, "if", "not", "exists", "recursive")
	name, at, ok := sqlQualifiedName(tokens, at)
	if !ok {
		return
	}
	asAt := slices.IndexFunc(tokens[at:], func(token sqlToken) bool { return token.is("as") })
	if asAt < 0 {
		return
	}
	view := &sqlView{name: name, database: r.database, body: tokens[at+asAt+1:]}
	// mysqldump writes a stub table for a view, then the view itself: the
	// view replaces both a stub and an earlier definition of the same name.
	r.schema.tables = slices.DeleteFunc(r.schema.tables, func(table *sqlTable) bool { return strings.EqualFold(table.name, name) })
	r.schema.views = slices.DeleteFunc(r.schema.views, func(old *sqlView) bool { return strings.EqualFold(old.name, name) })
	r.schema.views = append(r.schema.views, view)
}

func (r *sqlSchemaReader) createType(tokens []sqlToken, at int) {
	name, at, ok := sqlQualifiedName(tokens, at)
	if ok && at+1 < len(tokens) && tokens[at].is("as") && tokens[at+1].is("enum") {
		r.schema.userTypes[strings.ToLower(name)] = "string"
		return
	}
	r.schema.skipped["create type"]++
}

func (r *sqlSchemaReader) createDomain(tokens []sqlToken, at int) {
	name, at, ok := sqlQualifiedName(tokens, at)
	if !ok || at+1 >= len(tokens) || !tokens[at].is("as") {
		return
	}
	base := sqlColumn{}
	sqlParseType(&base, tokens, at+1)
	if word, known := sqlTypeWord(base, r.schema.dialect, r.schema.userTypes); known {
		r.schema.userTypes[strings.ToLower(name)] = word
	}
}

// finish drops partitions, which are read as their parent, and notes them.
func (r *sqlSchemaReader) finish() {
	partitions := map[string][]string{}
	for _, table := range r.schema.tables {
		if table.partitionOf != "" {
			parent := r.schema.find(table.partitionOf)
			if parent == nil {
				continue
			}
			partitions[parent.name] = append(partitions[parent.name], table.name)
		}
	}
	for _, parent := range sortedKeys(partitions) {
		r.schema.notes = append(r.schema.notes, fmt.Sprintf("%s has %d partitions (%s), read as one kind %s",
			parent, len(partitions[parent]), strings.Join(partitions[parent], ", "), parent))
	}
	r.schema.tables = slices.DeleteFunc(r.schema.tables, func(table *sqlTable) bool {
		return table.partitionOf != "" && r.schema.find(table.partitionOf) != nil
	})
}

func sortedKeys[V any](values map[string]V) []string {
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	return keys
}

// sqlTypeWords maps a lower-case SQL type name to the model's type word.
var sqlTypeWords = map[string]string{
	"varchar": "string", "char": "string", "text": "string", "tinytext": "string", "mediumtext": "string",
	"longtext": "string", "enum": "string", "set": "string", "time": "string", "timetz": "string", "interval": "string",
	"character varying": "string", "character": "string", "national": "string", "nchar": "string", "nvarchar": "string",
	"bpchar": "string", "citext": "string", "name": "string",
	"int": "int", "integer": "int", "bigint": "int", "smallint": "int", "tinyint": "int", "mediumint": "int",
	"serial": "int", "bigserial": "int", "smallserial": "int", "int2": "int", "int4": "int", "int8": "int", "year": "int",
	"boolean": "bool", "bool": "bool",
	"decimal": "decimal", "numeric": "decimal", "money": "decimal",
	"float": "double", "double": "double", "double precision": "double", "real": "double", "float4": "double", "float8": "double",
	"date": "datetime", "datetime": "datetime", "timestamp": "datetime", "timestamptz": "datetime",
	"blob": "binary", "tinyblob": "binary", "mediumblob": "binary", "longblob": "binary", "bytea": "binary",
	"binary": "binary", "varbinary": "binary",
	// A schema cannot say a JSON column always holds an object, so it is any.
	"json": "any", "jsonb": "any",
	"uuid": "uuid",
}

// sqlTypeWord names a column's model type. known is false for a type the
// reader has no word for; the column is then read as any and noted.
func sqlTypeWord(column sqlColumn, dialect sqlDialect, userTypes map[string]string) (string, bool) {
	if column.array {
		return "array", true
	}
	if (column.base == "tinyint" || column.base == "bit") && column.width == 1 && dialect == sqlMySQL {
		return "bool", true
	}
	if word, ok := sqlTypeWords[column.base]; ok {
		return word, true
	}
	if word, ok := userTypes[column.base]; ok {
		return word, true
	}
	return "any", false
}

// sqlLargeBytes are the types that may hold large values.
var sqlLargeBytes = []string{"longblob", "longtext", "bytea", "mediumblob", "mediumtext"}
