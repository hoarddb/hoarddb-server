package cli

import (
	"slices"
	"strings"
)

// sqlStatementTokens is one statement of a log entry, lexed and with its lists
// collapsed, so the same statement with a longer IN list has the same tokens.
type sqlStatementTokens struct {
	tokens []sqlToken
	// truncated is true when the statement ends inside a literal or an open
	// parenthesis: a log cut it, and it is not understood.
	truncated bool
}

// lexSQLStatements lexes text into its statements. A literal keeps its
// length and never its bytes (spec section 8), so no later step can leak one.
func lexSQLStatements(text string, dialect sqlDialect) []sqlStatementTokens {
	lexer := newSQLLexer(strings.NewReader(text), dialect)
	// Logs come from servers that have standard_conforming_strings on, which
	// is the PostgreSQL default since 9.1; E'..' strings still take escapes.
	lexer.backslash = dialect == sqlMySQL
	var statements []sqlStatementTokens
	var current []sqlToken
	depth, broken := 0, false
	finish := func() {
		if len(current) > 0 {
			statements = append(statements, sqlStatementTokens{tokens: sqlCollapseLists(current), truncated: broken || depth > 0})
		}
		current, depth, broken = nil, 0, false
		lexer.keepBit = false
	}
	for {
		token := lexer.next()
		switch {
		case token.Kind == sqlTokEOF:
			finish()
			return statements
		case token.Kind == sqlTokEnd:
			finish()
			continue
		case token.Kind == sqlTokBad:
			broken = true
		case token.isPunct("("):
			depth++
		case token.isPunct(")"):
			depth--
		}
		current = append(current, token)
		// The only value a log statement keeps is the 0 or 1 after SET autocommit =.
		lexer.keepBit = len(current) > 2 && current[0].is("set") && token.isPunct("=") && sqlIsAutocommitName(current[len(current)-2])
	}
}

// sqlColumnRef names a column of a schema table; table is empty when the
// column could not be resolved to one.
type sqlColumnRef struct{ table, column string }

// sqlPredicate is one condition on a column. class is eq, in, range, like,
// null, subquery, or, or other; only eq and in pin a value.
type sqlPredicate struct {
	ref   sqlColumnRef
	class string
}

// sqlJoinEdge is a condition that equates a column of one table with a column
// of another. far is the table joined later, or the one inside a subquery.
type sqlJoinEdge struct {
	near, far sqlColumnRef
	outer     bool
}

// sqlSortKey is one ORDER BY item; an expression has an empty ref.
type sqlSortKey struct {
	ref  sqlColumnRef
	desc bool
}

// sqlInnerSelect is a SELECT nested inside a statement, with the parts that
// make a claim: a lock, a limit and an order.
type sqlInnerSelect struct {
	table string
	lock  string
	limit bool
	sorts []sqlSortKey
}

// sqlShape is what one normalised statement reads and writes. It holds table
// and column names from the schema and no literal.
type sqlShape struct {
	// kind is select, insert, replace, update or delete, or the first word of
	// any other statement.
	kind string
	text string
	// selectText is the select list of a SELECT, normalised.
	selectText string
	main       string
	mainKnown  bool
	tables     []string
	preds      []sqlPredicate
	joins      []sqlJoinEdge
	sorts      []sqlSortKey
	groups     []sqlColumnRef
	inner      []sqlInnerSelect
	limit      bool
	lock       string
	upsert     bool
	substring  bool
	aggregate  bool
	multiTable bool
	union      bool
	// innerUnion is a UNION inside a subquery, which a family must not hide.
	innerUnion bool
	setCols    []string
	incCols    []string
	// unsupported names what the reader does not model, such as a window function.
	unsupported string
}

// sqlSchemaIndex answers the shape reader's questions about the schema.
type sqlSchemaIndex struct {
	dialect    sqlDialect
	tables     map[string]*sqlTable
	views      map[string]*sqlView
	viewShapes map[string]*sqlShape
	expanding  map[string]bool
	// words are the lower-cased names of every table, view and column.
	words map[string]bool
}

func newSQLSchemaIndex(schema *sqlSchema) *sqlSchemaIndex {
	index := &sqlSchemaIndex{dialect: schema.dialect, tables: map[string]*sqlTable{}, views: map[string]*sqlView{},
		viewShapes: map[string]*sqlShape{}, expanding: map[string]bool{}, words: map[string]bool{}}
	for _, table := range schema.tables {
		index.tables[strings.ToLower(table.name)] = table
		index.words[strings.ToLower(table.name)] = true
		for _, column := range table.columns {
			index.words[strings.ToLower(column.name)] = true
		}
	}
	for _, view := range schema.views {
		index.views[strings.ToLower(view.name)] = view
		index.words[strings.ToLower(view.name)] = true
	}
	return index
}

func (index *sqlSchemaIndex) hasColumn(table, column string) bool {
	found, ok := index.tables[table]
	if !ok {
		return false
	}
	return slices.ContainsFunc(found.columns, func(candidate sqlColumn) bool { return strings.EqualFold(candidate.name, column) })
}

// knows reports a table or a view of the schema.
func (index *sqlSchemaIndex) knows(name string) bool {
	_, table := index.tables[name]
	_, view := index.views[name]
	return table || view
}

// viewShape reads a view's body once. A view that reads itself, directly or
// through another view, has no shape.
func (index *sqlSchemaIndex) viewShape(name string) *sqlShape {
	if shape, done := index.viewShapes[name]; done {
		return shape
	}
	if index.expanding[name] {
		return nil
	}
	index.expanding[name] = true
	defer delete(index.expanding, name)
	shape := &sqlShape{kind: "select"}
	parser := &sqlShapeParser{index: index, shape: shape}
	parser.readQuery(sqlCollapseLists(index.views[name].body), nil, sqlQueryTop)
	parser.finish()
	index.viewShapes[name] = shape
	return shape
}

type sqlScopeEntry struct{ alias, table string }

// sqlScope is the tables one SELECT can name, with the scopes around it.
type sqlScope struct {
	parent  *sqlScope
	entries []sqlScopeEntry
	// views maps a view's alias to the tables it stands for.
	views map[string][]string
	ctes  map[string]bool
}

func (scope *sqlScope) level() int {
	level := 0
	for at := scope.parent; at != nil; at = at.parent {
		level++
	}
	return level
}

func (scope *sqlScope) add(alias, table string) {
	scope.entries = append(scope.entries, sqlScopeEntry{alias: strings.ToLower(alias), table: table})
}

func (scope *sqlScope) isCTE(name string) bool {
	for at := scope; at != nil; at = at.parent {
		if at.ctes[name] {
			return true
		}
	}
	return false
}

// sqlRank orders the entries of nested scopes: an outer table before an inner one.
func sqlRank(level, position int) int { return level*1000 + position }

// resolve finds the table a column belongs to and the rank of that table's
// entry. An unqualified name is searched through the schema, innermost scope
// first; an ambiguous one goes to the first table, as the spec says.
func (index *sqlSchemaIndex) resolve(scope *sqlScope, qualifier, column string) (sqlColumnRef, int, bool) {
	column = strings.ToLower(column)
	qualifier = strings.ToLower(qualifier)
	for at := scope; at != nil; at = at.parent {
		level := at.level()
		if qualifier != "" {
			if tables, isView := at.views[qualifier]; isView {
				for position, entry := range at.entries {
					if slices.Contains(tables, entry.table) && index.hasColumn(entry.table, column) {
						return sqlColumnRef{entry.table, column}, sqlRank(level, position), true
					}
				}
				continue
			}
			for position, entry := range at.entries {
				if entry.alias == qualifier || (entry.table == qualifier && !strings.Contains(entry.alias, "\x00")) {
					return sqlColumnRef{entry.table, column}, sqlRank(level, position), entry.table != ""
				}
			}
			continue
		}
		for position, entry := range at.entries {
			if entry.table != "" && index.hasColumn(entry.table, column) {
				return sqlColumnRef{entry.table, column}, sqlRank(level, position), true
			}
		}
	}
	if qualifier == "" {
		for position, entry := range scope.entries {
			if entry.table != "" {
				return sqlColumnRef{entry.table, column}, sqlRank(scope.level(), position), len(scope.entries) == 1
			}
		}
	}
	return sqlColumnRef{column: column}, 0, false
}

// sqlShapeParser reads one statement into a shape.
type sqlShapeParser struct {
	index *sqlSchemaIndex
	shape *sqlShape
	// nesting bounds the depth of subqueries so a hostile statement cannot recurse without end.
	nesting int
	// outerEdge marks the edges of the ON clause being read as outer joins.
	outerEdge bool
}

const sqlMaxNesting = 16

// readShape reads a statement whose lists are collapsed.
func (index *sqlSchemaIndex) readShape(tokens []sqlToken) sqlShape {
	shape := sqlShape{text: index.normalize(tokens), kind: "other"}
	if len(tokens) == 0 {
		return shape
	}
	parser := &sqlShapeParser{index: index, shape: &shape}
	switch {
	case tokens[0].is("select") || tokens[0].is("with") || tokens[0].isPunct("("):
		shape.kind = "select"
		parser.readQuery(tokens, nil, sqlQueryTop)
	case tokens[0].is("insert") || tokens[0].is("replace"):
		shape.kind = strings.ToLower(tokens[0].Text)
		parser.readInsert(tokens)
	case tokens[0].is("update"):
		shape.kind = "update"
		parser.readUpdate(tokens)
	case tokens[0].is("delete"):
		shape.kind = "delete"
		parser.readDelete(tokens)
	case tokens[0].Kind == sqlTokIdent:
		shape.kind = strings.ToLower(tokens[0].Text)
	}
	parser.finish()
	return shape
}

// finish fixes the main table and removes repeated tables.
func (p *sqlShapeParser) finish() {
	shape := p.shape
	if shape.main == "" && len(shape.tables) > 0 {
		shape.main = shape.tables[0]
	}
	shape.mainKnown = shape.main != "" && p.index.knows(shape.main)
	shape.tables = uniqueNames(shape.tables)
}

// uniqueNames drops repeated names and keeps the first-seen order.
func uniqueNames(names []string) []string {
	var seen []string
	for _, name := range names {
		if !slices.Contains(seen, name) {
			seen = append(seen, name)
		}
	}
	return seen
}

func (p *sqlShapeParser) addTable(name string) {
	p.shape.tables = append(p.shape.tables, name)
}

// sqlArm is what a subquery hands back to the condition that holds it.
type sqlArm struct {
	main        string
	firstColumn sqlColumnRef
}

// sqlQueryMode says what a query expression is to the statement around it.
type sqlQueryMode uint8

const (
	// sqlQueryTop is the statement itself.
	sqlQueryTop sqlQueryMode = iota
	// sqlQuerySub is a subquery in a condition or a derived table: its order,
	// limit and lock are kept as an inner select.
	sqlQuerySub
	// sqlQueryBody is a CTE body or a later UNION arm: only its tables count.
	sqlQueryBody
)

// readQuery reads a query expression: WITH, UNION arms and the SELECT of each.
func (p *sqlShapeParser) readQuery(tokens []sqlToken, parent *sqlScope, mode sqlQueryMode) sqlArm {
	if p.nesting > sqlMaxNesting {
		p.shape.unsupported = "deeply nested query"
		return sqlArm{}
	}
	p.nesting++
	defer func() { p.nesting-- }()
	tokens = sqlStripParens(tokens)
	cteScope := &sqlScope{parent: parent, ctes: map[string]bool{}}
	if len(tokens) > 0 && tokens[0].is("with") {
		tokens = p.readWith(tokens, cteScope)
	}
	arms := sqlSplitSetOperation(tokens)
	if len(arms) > 1 && mode == sqlQueryTop {
		p.shape.union = true
	} else if len(arms) > 1 && mode == sqlQuerySub {
		p.shape.innerUnion = true
	}
	var first sqlArm
	for index, arm := range arms {
		armMode := mode
		if index > 0 && mode == sqlQueryTop {
			armMode = sqlQueryBody
		}
		result := p.readArm(sqlStripParens(arm), cteScope, armMode)
		if index == 0 {
			first = result
		}
	}
	return first
}

// readWith reads the WITH clause into the scope's CTE names and returns the
// tokens after it. Each body is read as a subquery so its tables count.
func (p *sqlShapeParser) readWith(tokens []sqlToken, scope *sqlScope) []sqlToken {
	at := 1
	if at < len(tokens) && tokens[at].is("recursive") {
		p.shape.unsupported = "recursive query"
		at++
	}
	for at < len(tokens) {
		if !tokens[at].isName() {
			break
		}
		name := strings.ToLower(tokens[at].Text)
		at++
		if at < len(tokens) && tokens[at].isPunct("(") {
			at = sqlMatchParen(tokens, at) + 1
		}
		if at >= len(tokens) || !tokens[at].is("as") {
			break
		}
		at++
		for at < len(tokens) && (tokens[at].is("materialized") || tokens[at].is("not")) {
			at++
		}
		if at >= len(tokens) || !tokens[at].isPunct("(") {
			break
		}
		closeAt := sqlMatchParen(tokens, at)
		scope.ctes[name] = true
		p.readQuery(tokens[at+1:min(closeAt, len(tokens))], scope.parent, sqlQueryBody)
		at = closeAt + 1
		if at < len(tokens) && tokens[at].isPunct(",") {
			at++
			continue
		}
		break
	}
	if at > len(tokens) {
		return nil
	}
	return tokens[at:]
}

// sqlStripParens removes parentheses that wrap the whole of tokens.
func sqlStripParens(tokens []sqlToken) []sqlToken {
	for len(tokens) >= 2 && tokens[0].isPunct("(") && sqlMatchParen(tokens, 0) == len(tokens)-1 {
		tokens = tokens[1 : len(tokens)-1]
	}
	return tokens
}

// sqlSplitSetOperation splits at UNION, INTERSECT and EXCEPT outside parentheses.
func sqlSplitSetOperation(tokens []sqlToken) [][]sqlToken {
	var arms [][]sqlToken
	depth, from := 0, 0
	for at, token := range tokens {
		switch {
		case token.isPunct("("):
			depth++
		case token.isPunct(")"):
			depth--
		case depth == 0 && (token.is("union") || token.is("intersect") || token.is("except")):
			arms = append(arms, tokens[from:at])
			from = at + 1
			for from < len(tokens) && (tokens[from].is("all") || tokens[from].is("distinct")) {
				from++
			}
		}
	}
	return append(arms, tokens[from:])
}

// sqlClauseWords start the clauses of a SELECT.
var sqlClauseWords = []string{"from", "where", "group", "having", "window", "order", "limit", "offset", "fetch", "for", "lock"}

// sqlClauses holds the tokens of each clause of a SELECT, after its keyword.
type sqlClauses struct {
	selectList []sqlToken
	byWord     map[string][]sqlToken
}

// splitClauses cuts a SELECT at its clause words outside parentheses.
func splitClauses(tokens []sqlToken) sqlClauses {
	clauses := sqlClauses{byWord: map[string][]sqlToken{}}
	depth, word, start := 0, "", 1
	cut := func(end int) {
		if word == "" {
			clauses.selectList = tokens[min(1, end):end]
		} else if start <= end {
			clauses.byWord[word] = tokens[start:end]
		}
	}
	for at := 1; at < len(tokens); at++ {
		token := tokens[at]
		switch {
		case token.isPunct("(") || token.isPunct("["):
			depth++
		case token.isPunct(")") || token.isPunct("]"):
			depth--
		case depth == 0 && token.Kind == sqlTokIdent && slices.ContainsFunc(sqlClauseWords, token.is):
			if !sqlStartsClause(tokens, at) {
				continue
			}
			cut(at)
			word, start = strings.ToLower(token.Text), at+1
			if (word == "group" || word == "order") && at+1 < len(tokens) && tokens[at+1].is("by") {
				start = at + 2
				at++
			}
		}
	}
	cut(len(tokens))
	return clauses
}

// sqlStartsClause reports whether a clause word at depth 0 really starts a
// clause: group and order need BY, lock needs IN.
func sqlStartsClause(tokens []sqlToken, at int) bool {
	next := func() sqlToken {
		if at+1 < len(tokens) {
			return tokens[at+1]
		}
		return sqlToken{}
	}
	switch {
	case tokens[at].is("group") || tokens[at].is("order"):
		return next().is("by")
	case tokens[at].is("lock"):
		return next().is("in")
	}
	return true
}

// readArm reads one SELECT.
func (p *sqlShapeParser) readArm(tokens []sqlToken, outer *sqlScope, mode sqlQueryMode) sqlArm {
	top := mode == sqlQueryTop
	if len(tokens) == 0 || !tokens[0].is("select") {
		p.shape.unsupported = "query form"
		return sqlArm{}
	}
	clauses := splitClauses(tokens)
	scope := &sqlScope{parent: outer.parent, views: map[string][]string{}, ctes: outer.ctes}
	p.readFrom(clauses.byWord["from"], scope)
	arm := sqlArm{main: p.firstTable(scope)}
	p.readSelectList(clauses.selectList, scope, top, &arm)
	p.readCondition(clauses.byWord["where"], scope)
	if having, ok := clauses.byWord["having"]; ok {
		p.readCondition(having, scope)
	}
	sorts := p.readOrder(clauses.byWord["order"], scope)
	_, limited := clauses.byWord["limit"]
	_, fetched := clauses.byWord["fetch"]
	limited = limited || fetched
	lock := sqlLockOf(clauses.byWord["for"], clauses.byWord["lock"])
	if top {
		p.shape.sorts, p.shape.limit, p.shape.lock = sorts, limited, lock
		p.shape.groups = append(p.shape.groups, p.readGroup(clauses.byWord["group"], scope)...)
		if p.shape.main == "" {
			p.shape.main = arm.main
		}
		return arm
	}
	if mode == sqlQuerySub {
		p.shape.inner = append(p.shape.inner, sqlInnerSelect{table: arm.main, lock: lock, limit: limited, sorts: sorts})
	}
	return arm
}

// sqlLockOf reads FOR UPDATE [SKIP LOCKED] and LOCK IN SHARE MODE.
func sqlLockOf(forClause, lockClause []sqlToken) string {
	switch {
	case len(forClause) > 0 && (forClause[0].is("update") || len(forClause) > 1 && forClause[0].is("no") && forClause[1].is("key")):
		if slices.ContainsFunc(forClause, func(token sqlToken) bool { return token.is("skip") }) {
			return "skip locked"
		}
		return "update"
	case len(forClause) > 0 && (forClause[0].is("share") || forClause[0].is("key")), len(lockClause) > 0:
		return "share"
	}
	return ""
}

func (p *sqlShapeParser) firstTable(scope *sqlScope) string {
	for _, entry := range scope.entries {
		if entry.table != "" {
			return entry.table
		}
	}
	return ""
}

// sqlAggregates are the functions that make a SELECT an aggregate.
var sqlAggregates = []string{"count", "sum", "avg", "min", "max", "group_concat", "string_agg", "array_agg", "json_agg",
	"jsonb_agg", "json_arrayagg", "json_objectagg", "bool_and", "bool_or", "stddev", "variance"}

// readSelectList notes aggregates and window functions and the first column.
func (p *sqlShapeParser) readSelectList(tokens []sqlToken, scope *sqlScope, top bool, arm *sqlArm) {
	for len(tokens) > 0 && (tokens[0].is("distinct") || tokens[0].is("all") || tokens[0].is("straight_join") ||
		strings.HasPrefix(strings.ToLower(tokens[0].Text), "sql_") || tokens[0].is("high_priority")) {
		tokens = tokens[1:]
	}
	if top {
		p.shape.selectText = p.index.normalize(tokens)
	}
	for at, token := range tokens {
		if token.Kind != sqlTokIdent {
			continue
		}
		followedByParen := at+1 < len(tokens) && tokens[at+1].isPunct("(")
		switch {
		case token.is("over") && (followedByParen || at+1 < len(tokens) && tokens[at+1].isName()):
			p.shape.unsupported = "window function"
		case followedByParen && slices.ContainsFunc(sqlAggregates, token.is):
			if top {
				p.shape.aggregate = true
			}
		}
	}
	if items := sqlSplitTop(tokens); len(items) > 0 {
		if qualifier, column, ok := sqlColumnName(items[0]); ok {
			arm.firstColumn, _, _ = p.index.resolve(scope, qualifier, column)
		}
	}
}

// readGroup reads GROUP BY items that are columns.
func (p *sqlShapeParser) readGroup(tokens []sqlToken, scope *sqlScope) []sqlColumnRef {
	var refs []sqlColumnRef
	for _, item := range sqlSplitTop(tokens) {
		if qualifier, column, ok := sqlColumnName(item); ok {
			ref, _, _ := p.index.resolve(scope, qualifier, column)
			refs = append(refs, ref)
		}
	}
	return refs
}

// readOrder reads ORDER BY items; an item that is not a column is kept as an
// empty key, so a sort by an expression is still a sort.
func (p *sqlShapeParser) readOrder(tokens []sqlToken, scope *sqlScope) []sqlSortKey {
	var keys []sqlSortKey
	for _, item := range sqlSplitTop(tokens) {
		desc := false
		for len(item) > 0 {
			last := item[len(item)-1]
			switch {
			case last.is("desc"):
				desc = true
			case last.is("asc"), last.is("first"), last.is("last"), last.is("nulls"):
			default:
				goto trimmed
			}
			item = item[:len(item)-1]
		}
	trimmed:
		key := sqlSortKey{desc: desc}
		if qualifier, column, ok := sqlColumnName(item); ok {
			key.ref, _, _ = p.index.resolve(scope, qualifier, column)
		}
		keys = append(keys, key)
	}
	return keys
}

// sqlNotColumns are bare words that look like names and are not columns.
var sqlNotColumns = []string{"null", "true", "false", "current_timestamp", "current_date", "current_time", "now", "default", "unknown"}

// sqlColumnName reads tokens that are one column: name, alias.name or
// schema.table.name, with a trailing cast or collation dropped.
func sqlColumnName(tokens []sqlToken) (qualifier, column string, ok bool) {
	for at, token := range tokens {
		if token.isPunct("::") || token.is("collate") {
			tokens = tokens[:at]
			break
		}
	}
	if len(tokens) == 0 || len(tokens)%2 == 0 || len(tokens) > 5 {
		return "", "", false
	}
	for at, token := range tokens {
		switch {
		case at%2 == 0 && !token.isName():
			return "", "", false
		case at%2 == 1 && !token.isPunct("."):
			return "", "", false
		}
	}
	last := tokens[len(tokens)-1]
	if len(tokens) == 1 && last.Kind == sqlTokIdent && (sqlKeywords[strings.ToLower(last.Text)] || slices.ContainsFunc(sqlNotColumns, last.is)) {
		return "", "", false
	}
	if len(tokens) >= 3 {
		qualifier = tokens[len(tokens)-3].Text
	}
	return qualifier, last.Text, true
}

// sqlIsAutocommitName matches the exact variable names of the autocommit
// setting; @myautocommit is a user variable and is not it.
func sqlIsAutocommitName(token sqlToken) bool {
	switch strings.ToLower(token.Text) {
	case "autocommit", "@@autocommit", "@@session.autocommit", "@@local.autocommit", "@@global.autocommit":
		return token.Kind == sqlTokIdent
	}
	return false
}

// sqlMoreKeywords are words that are SQL and not data but are not in the lexer's
// list: type names, interval units and clause words. They are written in lower case.
var sqlMoreKeywords = map[string]bool{
	"interval": true, "day": true, "days": true, "hour": true, "minute": true, "second": true, "month": true, "year": true,
	"week": true, "over": true, "partition": true, "cast": true, "collate": true, "nulls": true, "first": true, "last": true,
	"escape": true, "any": true, "some": true, "unsigned": true, "signed": true, "char": true, "varchar": true, "int": true,
	"integer": true, "bigint": true, "smallint": true, "text": true, "date": true, "datetime": true, "timestamp": true,
	"numeric": true, "decimal": true, "boolean": true, "bool": true, "json": true, "jsonb": true, "uuid": true, "time": true,
	"natural": true, "straight_join": true, "ignore": true, "low_priority": true, "delayed": true, "high_priority": true,
	"quick": true, "share": true, "mode": true, "nowait": true, "no": true, "of": true, "lateral": true, "recursive": true,
	"materialized": true, "fetch": true, "next": true, "rows": true, "row": true, "window": true, "filter": true, "within": true,
	"current_timestamp": true, "current_date": true, "current_time": true, "div": true, "mod": true, "regexp": true,
	"rlike": true, "similar": true, "to": true, "at": true, "zone": true, "match": true, "against": true, "natural_join": true,
	"if": true, "intersect": true, "except": true, "ties": true, "first_value": true, "returning": true, "using": true,
	"with": true, "of_": true, "rollup": true, "range": true, "unbounded": true, "preceding": true, "following": true,
	"current": true, "ascending": true, "conflict": true, "excluded": true, "values": true, "value": true, "into": true,
}

// sqlKnownFunctions are the call names a shape may keep. A name that is not
// here, such as one a literal became inside a comment body, is written as ?.
var sqlKnownFunctions = func() map[string]bool {
	known := map[string]bool{}
	for _, name := range sqlAggregates {
		known[name] = true
	}
	for _, name := range []string{"coalesce", "ifnull", "nullif", "now", "date", "lower", "upper", "concat", "concat_ws", "length",
		"char_length", "substr", "substring", "trim", "ltrim", "rtrim", "replace", "abs", "round", "floor", "ceil", "ceiling",
		"greatest", "least", "date_sub", "date_add", "adddate", "subdate", "date_format", "datediff", "timestampdiff", "extract",
		"date_trunc", "to_char", "to_timestamp", "unix_timestamp", "from_unixtime", "curdate", "curtime", "current_timestamp",
		"row_number", "rank", "dense_rank", "lag", "lead", "ntile", "values", "values_", "json_extract", "json_object",
		"json_array", "jsonb_build_object", "to_tsvector", "to_tsquery", "plainto_tsquery", "websearch_to_tsquery", "match",
		"against", "cast", "convert", "if", "isnull", "left", "right", "mod", "uuid", "gen_random_uuid", "random", "rand",
		"version", "database", "schema", "user", "current_user", "last_insert_id", "found_rows", "row_count", "in", "exists",
		"unnest", "array_agg", "any", "all", "some", "lower_", "strpos", "position", "locate", "instr", "md5", "sha1", "sha2"} {
		known[name] = true
	}
	return known
}()

// normalize writes the shape text of collapsed tokens. It is built from tokens
// and from words the reader can vouch for: a keyword, a name of the schema, an
// alias the statement introduces and uses, a known function. Any other bare
// word is written as ?, so a literal that survives as an identifier (a MySQL
// /*! ... */ body, or a quote a session reads differently) cannot be printed.
func (index *sqlSchemaIndex) normalize(tokens []sqlToken) string {
	aliases := index.aliasWords(tokens)
	safe := make([]sqlToken, len(tokens))
	for at, token := range tokens {
		safe[at] = token
		if !token.isName() {
			continue
		}
		lower := strings.ToLower(token.Text)
		call := at+1 < len(tokens) && tokens[at+1].isPunct("(")
		switch {
		case token.Kind == sqlTokIdent && (sqlKeywords[lower] || sqlMoreKeywords[lower]):
			safe[at].Text = lower
		case token.Kind == sqlTokIdent && call && sqlKnownFunctions[lower]:
			safe[at].Text = lower
		case token.Kind == sqlTokIdent && strings.HasPrefix(token.Text, "@@"):
		case strings.HasPrefix(token.Text, "@"), call && !index.words[lower], !index.words[lower] && !aliases[lower]:
			safe[at].Text = "?"
		}
	}
	return sqlNormalizeTokens(safe)
}

// aliasWords finds the aliases a statement introduces (after AS, after a table
// of the schema, or after a derived table's parenthesis) and then uses as a qualifier.
func (index *sqlSchemaIndex) aliasWords(tokens []sqlToken) map[string]bool {
	qualifiers := map[string]bool{}
	for at, token := range tokens {
		if !token.isName() {
			continue
		}
		lower := strings.ToLower(token.Text)
		if at+1 < len(tokens) && tokens[at+1].isPunct(".") {
			qualifiers[lower] = true
		}
	}
	aliases := map[string]bool{}
	for at, token := range tokens {
		lower := strings.ToLower(token.Text)
		if at == 0 || !token.isName() || !qualifiers[lower] {
			continue
		}
		before := tokens[at-1]
		if before.is("as") || before.isPunct(")") || before.isName() && index.knows(strings.ToLower(before.Text)) || index.words[lower] {
			aliases[lower] = true
		}
	}
	return aliases
}
