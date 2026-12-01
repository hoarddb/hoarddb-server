package cli

import (
	"slices"
	"strings"
)

// sqlAliasStops are the words that end a table reference, so they are never an alias.
var sqlAliasStops = []string{"join", "inner", "left", "right", "full", "cross", "natural", "straight_join", "on", "using",
	"where", "group", "order", "limit", "union", "set", "use", "force", "ignore", "partition", "tablesample", "for",
	"window", "having", "returning", "outer", "values", "select", "from"}

// readFrom reads a FROM clause, or the table list of UPDATE and DELETE, into
// the scope. Conditions of ON clauses become predicates and join edges.
func (p *sqlShapeParser) readFrom(tokens []sqlToken, scope *sqlScope) {
	if len(tokens) == 0 {
		return
	}
	at := p.readTableRef(tokens, 0, scope)
	for at < len(tokens) {
		if tokens[at].isPunct(",") {
			at = p.readTableRef(tokens, at+1, scope)
			continue
		}
		afterJoin, outer, isJoin := sqlJoinWord(tokens, at)
		if !isJoin {
			at++
			continue
		}
		at = p.readTableRef(tokens, afterJoin, scope)
		switch {
		case at < len(tokens) && tokens[at].is("on"):
			end := sqlJoinConditionEnd(tokens, at+1)
			p.outerEdge = outer
			p.readCondition(tokens[at+1:end], scope)
			p.outerEdge = false
			at = end
		case at+1 < len(tokens) && tokens[at].is("using") && tokens[at+1].isPunct("("):
			closeAt := sqlMatchParen(tokens, at+1)
			p.readUsing(tokens[at+2:min(closeAt, len(tokens))], scope, outer)
			at = closeAt + 1
		}
	}
}

// sqlJoinWord reads [NATURAL] [INNER|CROSS|LEFT|RIGHT|FULL] [OUTER] JOIN at
// tokens[at] and returns the index after JOIN and whether it is an outer join.
func sqlJoinWord(tokens []sqlToken, at int) (next int, outer, ok bool) {
	next = at
	for next < len(tokens) && slices.ContainsFunc([]string{"natural", "inner", "cross", "left", "right", "full", "outer"}, tokens[next].is) {
		outer = outer || tokens[next].is("left") || tokens[next].is("right") || tokens[next].is("full")
		next++
	}
	if next < len(tokens) && (tokens[next].is("join") || tokens[next].is("straight_join")) {
		return next + 1, outer, true
	}
	return at, false, false
}

// sqlJoinConditionEnd finds where an ON condition stops: at the next join or comma outside parentheses.
func sqlJoinConditionEnd(tokens []sqlToken, from int) int {
	depth := 0
	for at := from; at < len(tokens); at++ {
		switch {
		case tokens[at].isPunct("("):
			depth++
		case tokens[at].isPunct(")"):
			depth--
		case depth == 0 && tokens[at].isPunct(","):
			return at
		case depth == 0:
			if _, _, isJoin := sqlJoinWord(tokens, at); isJoin {
				return at
			}
		}
	}
	return len(tokens)
}

// readUsing turns JOIN ... USING (a, b) into edges between the table before
// and the table just joined.
func (p *sqlShapeParser) readUsing(columns []sqlToken, scope *sqlScope, outer bool) {
	if len(scope.entries) < 2 {
		return
	}
	last := len(scope.entries) - 1
	for _, token := range columns {
		if !token.isName() {
			continue
		}
		name := strings.ToLower(token.Text)
		for position := range last {
			if scope.entries[position].table != "" && p.index.hasColumn(scope.entries[position].table, name) {
				p.shape.joins = append(p.shape.joins, sqlJoinEdge{
					near:  sqlColumnRef{scope.entries[position].table, name},
					far:   sqlColumnRef{scope.entries[last].table, name},
					outer: outer,
				})
				break
			}
		}
	}
}

// readTableRef reads one table, view, derived table or parenthesised join
// group at tokens[at], with its alias, and returns the index after it.
func (p *sqlShapeParser) readTableRef(tokens []sqlToken, at int, scope *sqlScope) int {
	for at < len(tokens) && (tokens[at].is("only") || tokens[at].is("lateral")) {
		if tokens[at].is("lateral") {
			p.shape.unsupported = "lateral join"
		}
		at++
	}
	if at >= len(tokens) {
		return at
	}
	if tokens[at].isPunct("(") {
		closeAt := min(sqlMatchParen(tokens, at), len(tokens))
		inner := tokens[at+1 : closeAt]
		alias, next := "", closeAt+1
		if len(inner) > 0 && (inner[0].is("select") || inner[0].is("with") || inner[0].isPunct("(")) {
			p.readQuery(inner, scope.parent, sqlQuerySub)
			alias, next = p.readAlias(tokens, next)
			scope.add(alias, "")
			return next
		}
		p.readFrom(inner, scope)
		return next
	}
	_, name, next, ok := sqlQualifiedParts(tokens, at)
	if !ok {
		return at + 1
	}
	table := strings.ToLower(name)
	if next < len(tokens) && tokens[next].isPunct("(") {
		// A table function: nothing in the schema to resolve it against.
		closeAt := min(sqlMatchParen(tokens, next), len(tokens))
		alias, after := p.readAlias(tokens, closeAt+1)
		scope.add(alias, "")
		return after
	}
	alias, next := p.readAlias(tokens, next)
	next = sqlSkipIndexHints(tokens, next)
	if alias == "" {
		alias = name
	}
	switch {
	case scope.isCTE(table):
		scope.add(alias, "")
	case p.index.views[table] != nil && p.index.tables[table] == nil:
		p.expandView(table, alias, scope)
	default:
		scope.add(alias, table)
		p.addTable(table)
	}
	return next
}

// readAlias reads [AS] alias at tokens[at]; alias is empty when none follows.
func (p *sqlShapeParser) readAlias(tokens []sqlToken, at int) (string, int) {
	if at < len(tokens) && tokens[at].is("as") {
		at++
	}
	if at < len(tokens) && tokens[at].isName() && (tokens[at].Kind != sqlTokIdent || !slices.ContainsFunc(sqlAliasStops, tokens[at].is)) {
		alias := tokens[at].Text
		at++
		if at < len(tokens) && tokens[at].isPunct("(") {
			at = sqlMatchParen(tokens, at) + 1
		}
		return alias, at
	}
	return "", at
}

// sqlSkipIndexHints passes MySQL USE INDEX (...), FORCE KEY (...) and the like.
func sqlSkipIndexHints(tokens []sqlToken, at int) int {
	for at+1 < len(tokens) && (tokens[at].is("use") || tokens[at].is("force") || tokens[at].is("ignore")) &&
		(tokens[at+1].is("index") || tokens[at+1].is("key")) {
		at += 2
		for at < len(tokens) && !tokens[at].isPunct("(") {
			at++
		}
		at = min(sqlMatchParen(tokens, at)+1, len(tokens))
	}
	return at
}

// expandView puts a view's tables into the scope and its joins and conditions
// into the shape, which is how a permission join hidden in a view is seen.
func (p *sqlShapeParser) expandView(name, alias string, scope *sqlScope) {
	view := p.index.viewShape(name)
	if view == nil {
		scope.add(alias, "")
		return
	}
	scope.views[strings.ToLower(alias)] = view.tables
	for _, table := range view.tables {
		scope.add(alias+"\x00"+table, table)
		p.addTable(table)
	}
	p.shape.preds = append(p.shape.preds, view.preds...)
	p.shape.joins = append(p.shape.joins, view.joins...)
	p.shape.substring = p.shape.substring || view.substring
}

// readCondition reads a boolean expression: its AND-ed conjuncts, each as a
// predicate, a join edge or a subquery.
func (p *sqlShapeParser) readCondition(tokens []sqlToken, scope *sqlScope) {
	for _, conjunct := range sqlSplitWord(tokens, "and") {
		p.readConjunct(conjunct, scope)
	}
}

// sqlSplitWord splits at a word outside parentheses; the AND of a BETWEEN stays.
func sqlSplitWord(tokens []sqlToken, word string) [][]sqlToken {
	var parts [][]sqlToken
	depth, from, between := 0, 0, 0
	for at, token := range tokens {
		switch {
		case token.isPunct("("):
			depth++
		case token.isPunct(")"):
			depth--
		case depth == 0 && token.is("between"):
			between++
		case depth == 0 && token.is(word):
			if word == "and" && between > 0 {
				between--
				continue
			}
			parts = append(parts, tokens[from:at])
			from = at + 1
		}
	}
	if from < len(tokens) {
		parts = append(parts, tokens[from:])
	}
	return parts
}

// sqlOperatorClass maps a comparison to the class of predicate it makes.
var sqlOperatorClass = map[string]string{
	"=": "eq", "<=>": "eq", "<": "range", ">": "range", "<=": "range", ">=": "range", "between": "range",
	"in": "in", "like": "like", "ilike": "like", "rlike": "like", "regexp": "like", "~": "like", "~*": "like", "@@": "like",
	"is": "null",
}

// readConjunct reads one condition with no AND at its top.
func (p *sqlShapeParser) readConjunct(tokens []sqlToken, scope *sqlScope) {
	tokens = sqlStripParens(tokens)
	if len(tokens) == 0 {
		return
	}
	if parts := sqlSplitWord(tokens, "or"); len(parts) > 1 {
		for _, ref := range p.columnsIn(tokens, scope) {
			p.shape.preds = append(p.shape.preds, sqlPredicate{ref: ref, class: "or"})
		}
		return
	}
	negated := tokens[0].is("not")
	if negated {
		tokens = tokens[1:]
	}
	switch {
	case len(tokens) > 1 && tokens[0].is("exists") && tokens[1].isPunct("("):
		p.readQuery(tokens[2:min(sqlMatchParen(tokens, 1), len(tokens))], scope, sqlQuerySub)
		return
	case len(tokens) > 1 && tokens[0].is("match") && tokens[1].isPunct("("):
		p.shape.substring = true
		for _, ref := range p.columnsIn(tokens[:min(sqlMatchParen(tokens, 1)+1, len(tokens))], scope) {
			p.shape.preds = append(p.shape.preds, sqlPredicate{ref: ref, class: "like"})
		}
		return
	}
	operatorAt, operator := sqlFindOperator(tokens)
	if operatorAt < 0 {
		for _, ref := range p.columnsIn(tokens, scope) {
			p.shape.preds = append(p.shape.preds, sqlPredicate{ref: ref, class: "other"})
		}
		return
	}
	left := tokens[:operatorAt]
	if operatorAt > 0 && tokens[operatorAt-1].is("not") {
		negated, left = true, tokens[:operatorAt-1]
	}
	p.readComparison(left, operator, tokens[operatorAt+1:], negated, scope)
}

// sqlFindOperator finds the first comparison outside parentheses.
func sqlFindOperator(tokens []sqlToken) (int, string) {
	depth := 0
	for at, token := range tokens {
		switch {
		case token.isPunct("(") || token.isPunct("["):
			depth++
		case token.isPunct(")") || token.isPunct("]"):
			depth--
		case depth == 0 && token.Kind == sqlTokPunct && (sqlOperatorClass[token.Text] != "" || token.Text == "<>" || token.Text == "!=" || token.Text == "!~" || token.Text == "!~*"):
			return at, token.Text
		case depth == 0 && token.Kind == sqlTokIdent && sqlOperatorClass[strings.ToLower(token.Text)] != "":
			return at, strings.ToLower(token.Text)
		}
	}
	return -1, ""
}

// readComparison classifies left OPERATOR right.
func (p *sqlShapeParser) readComparison(left []sqlToken, operator string, right []sqlToken, negated bool, scope *sqlScope) {
	class := sqlOperatorClass[operator]
	if class == "" || negated {
		class = "other"
	}
	isNullTest := len(right) == 1 && right[0].is("null") || len(right) == 2 && right[0].is("not") && right[1].is("null")
	if class == "null" && !isNullTest {
		class = "other"
	}
	leftRef, leftRank, leftIsColumn := p.columnOf(left, scope)
	rightRef, rightRank, rightIsColumn := p.columnOf(right, scope)
	switch {
	case leftIsColumn && rightIsColumn && class == "eq" && leftRank != rightRank:
		p.addEdge(leftRef, leftRank, rightRef, rightRank)
		return
	case !leftIsColumn && rightIsColumn && class != "null":
		leftRef, leftIsColumn, rightIsColumn = rightRef, true, false
	case !leftIsColumn:
		for _, ref := range p.columnsIn(left, scope) {
			p.shape.preds = append(p.shape.preds, sqlPredicate{ref: ref, class: "other"})
		}
		return
	}
	if class == "like" {
		p.shape.substring = true
	}
	if len(right) > 1 && right[0].isPunct("(") && (right[1].is("select") || right[1].is("with")) {
		p.shape.preds = append(p.shape.preds, sqlPredicate{ref: leftRef, class: "subquery"})
		arm := p.readQuery(right[1:min(sqlMatchParen(right, 0), len(right))], scope, sqlQuerySub)
		if arm.firstColumn.table != "" && leftRef.table != "" && arm.firstColumn.table != leftRef.table {
			p.shape.joins = append(p.shape.joins, sqlJoinEdge{near: leftRef, far: arm.firstColumn, outer: p.outerEdge})
		}
		return
	}
	if !leftIsColumn || leftRef.column == "" {
		return
	}
	if !rightIsColumn || class == "null" {
		p.shape.preds = append(p.shape.preds, sqlPredicate{ref: leftRef, class: class})
		return
	}
	p.shape.preds = append(p.shape.preds, sqlPredicate{ref: leftRef, class: "other"})
}

// addEdge records an equality between two tables' columns; far is the one
// that comes later in the statement, or sits inside a subquery.
func (p *sqlShapeParser) addEdge(left sqlColumnRef, leftRank int, right sqlColumnRef, rightRank int) {
	near, far := left, right
	if leftRank > rightRank {
		near, far = right, left
	}
	if near.table == "" || far.table == "" {
		return
	}
	p.shape.joins = append(p.shape.joins, sqlJoinEdge{near: near, far: far, outer: p.outerEdge})
}

// columnOf resolves tokens that are exactly one column of the scope.
func (p *sqlShapeParser) columnOf(tokens []sqlToken, scope *sqlScope) (sqlColumnRef, int, bool) {
	qualifier, column, ok := sqlColumnName(tokens)
	if !ok {
		return sqlColumnRef{}, 0, false
	}
	ref, rank, resolved := p.index.resolve(scope, qualifier, column)
	return ref, rank, resolved
}

// columnsIn lists every column of the scope that tokens name, in order,
// skipping function names and the type after a cast.
func (p *sqlShapeParser) columnsIn(tokens []sqlToken, scope *sqlScope) []sqlColumnRef {
	var refs []sqlColumnRef
	for at := 0; at < len(tokens); at++ {
		if !tokens[at].isName() || (at > 0 && (tokens[at-1].isPunct("::") || tokens[at-1].isPunct("."))) {
			continue
		}
		end := at + 1
		for end+1 < len(tokens) && tokens[end].isPunct(".") && tokens[end+1].isName() {
			end += 2
		}
		if end < len(tokens) && tokens[end].isPunct("(") {
			at = end - 1
			continue
		}
		if qualifier, column, ok := sqlColumnName(tokens[at:end]); ok {
			if ref, _, resolved := p.index.resolve(scope, qualifier, column); resolved {
				refs = append(refs, ref)
			}
		}
		at = end - 1
	}
	return refs
}

// sqlWriteModifiers are the words that may follow INSERT, UPDATE and DELETE.
var sqlWriteModifiers = []string{"low_priority", "delayed", "high_priority", "ignore", "quick", "only"}

// readInsert reads INSERT and REPLACE.
func (p *sqlShapeParser) readInsert(tokens []sqlToken) {
	at := sqlSkipWords(tokens, 1, sqlWriteModifiers...)
	at = sqlSkipWords(tokens, at, "into")
	_, name, next, ok := sqlQualifiedParts(tokens, at)
	if !ok {
		return
	}
	table := strings.ToLower(name)
	p.shape.main = table
	p.addTable(table)
	if next < len(tokens) && tokens[next].is("as") {
		next += 2
	}
	rest := tokens[min(next, len(tokens)):]
	switch {
	case len(rest) > 1 && rest[0].isPunct("(") && !rest[1].is("select"):
		closeAt := min(sqlMatchParen(rest, 0), len(rest))
		for _, item := range sqlSplitTop(rest[1:closeAt]) {
			if _, column, ok := sqlColumnName(item); ok {
				p.shape.setCols = append(p.shape.setCols, strings.ToLower(column))
			}
		}
	case len(rest) > 0 && rest[0].is("set"):
		p.readAssignments(rest[1:], &sqlScope{entries: []sqlScopeEntry{{alias: name, table: table}}})
	}
	if selectAt := slices.IndexFunc(rest, func(token sqlToken) bool { return token.is("select") }); selectAt >= 0 {
		p.readQuery(rest[selectAt:], nil, sqlQueryBody)
	}
	for at, token := range rest {
		if token.is("on") && at+1 < len(rest) && (rest[at+1].is("conflict") || rest[at+1].is("duplicate")) {
			p.shape.upsert = true
		}
	}
}

// readUpdate reads UPDATE, including the MySQL form that joins tables.
func (p *sqlShapeParser) readUpdate(tokens []sqlToken) {
	scope := &sqlScope{views: map[string][]string{}, ctes: map[string]bool{}}
	setAt := slices.IndexFunc(tokens, func(token sqlToken) bool { return token.is("set") })
	if setAt < 0 {
		return
	}
	p.readFrom(tokens[sqlSkipWords(tokens, 1, sqlWriteModifiers...):setAt], scope)
	p.shape.main = p.firstTable(scope)
	p.markMultiTable(scope)
	rest := tokens[setAt+1:]
	clauses := splitClauses(append([]sqlToken{{Kind: sqlTokIdent, Text: "select"}}, rest...))
	assignments := clauses.selectList
	p.readAssignments(assignments, scope)
	p.readFrom(clauses.byWord["from"], scope)
	p.markMultiTable(scope)
	p.readCondition(clauses.byWord["where"], scope)
	p.shape.sorts = p.readOrder(clauses.byWord["order"], scope)
	_, p.shape.limit = clauses.byWord["limit"]
}

// markMultiTable notes an UPDATE or DELETE whose own table list names more
// than one table; a subquery in its WHERE does not make it one.
func (p *sqlShapeParser) markMultiTable(scope *sqlScope) {
	var names []string
	for _, entry := range scope.entries {
		if entry.table != "" {
			names = append(names, entry.table)
		}
	}
	if len(uniqueNames(names)) > 1 {
		p.shape.multiTable = true
	}
}

// readAssignments reads SET col = expr, ...; an expression of the form
// col + ? or col - ? on the same column is a hand-kept counter.
func (p *sqlShapeParser) readAssignments(tokens []sqlToken, scope *sqlScope) {
	for _, item := range sqlSplitTop(tokens) {
		equalsAt := slices.IndexFunc(item, func(token sqlToken) bool { return token.isPunct("=") })
		if equalsAt < 1 {
			continue
		}
		_, column, ok := sqlColumnName(item[:equalsAt])
		if !ok {
			continue
		}
		name := strings.ToLower(column)
		p.shape.setCols = append(p.shape.setCols, name)
		expression := item[equalsAt+1:]
		if len(expression) >= 3 && (expression[1].isPunct("+") || expression[1].isPunct("-")) {
			if _, source, isColumn := sqlColumnName(expression[:1]); isColumn && strings.EqualFold(source, column) {
				p.shape.incCols = append(p.shape.incCols, name)
			}
		}
	}
}

// readDelete reads DELETE, including the MySQL forms that name the tables to delete from.
func (p *sqlShapeParser) readDelete(tokens []sqlToken) {
	scope := &sqlScope{views: map[string][]string{}, ctes: map[string]bool{}}
	at := sqlSkipWords(tokens, 1, sqlWriteModifiers...)
	var targets []string
	for at < len(tokens) && !tokens[at].is("from") {
		if tokens[at].isName() {
			targets = append(targets, strings.ToLower(tokens[at].Text))
		}
		at++
	}
	if at >= len(tokens) {
		return
	}
	clauses := splitClauses(append([]sqlToken{{Kind: sqlTokIdent, Text: "select"}}, tokens[at+1:]...))
	// The table list runs to USING, WHERE, ORDER or LIMIT; the clause splitter
	// takes it as the select list because it has no FROM of its own.
	tableList, usingList := clauses.selectList, []sqlToken(nil)
	if usingAt := slices.IndexFunc(tableList, func(token sqlToken) bool { return token.is("using") }); usingAt >= 0 {
		tableList, usingList = tableList[:usingAt], tableList[usingAt+1:]
	}
	p.readFrom(tableList, scope)
	p.readFrom(usingList, scope)
	p.markMultiTable(scope)
	p.shape.main = p.firstTable(scope)
	if len(targets) > 0 {
		for _, entry := range scope.entries {
			if entry.alias == targets[0] || entry.table == targets[0] {
				p.shape.main = entry.table
				break
			}
		}
	}
	p.readCondition(clauses.byWord["where"], scope)
	p.shape.sorts = p.readOrder(clauses.byWord["order"], scope)
	_, p.shape.limit = clauses.byWord["limit"]
}
