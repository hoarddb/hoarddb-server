package cli

import (
	"container/list"
	"slices"
	"strconv"
	"strings"
)

// The caps of spec section 2: they bound the memory of any log.
const (
	sqlShapeCap     = 5000
	sqlSessionCap   = 4096
	sqlShapeTextCap = 4096
	// sqlTxShapeCap is the most distinct write shapes kept for one open transaction.
	sqlTxShapeCap = 64
)

// sqlShapeStat is one distinct statement shape and how often it ran.
type sqlShapeStat struct {
	id    int
	shape sqlShape
	count int64
	// understood is true when the shape reads a table of the schema and uses
	// only what the shape reader models.
	understood bool
	// housekeeping is a statement the driver sends that reads no table, such as SELECT 1.
	housekeeping bool
	// label is the first keyword, from a fixed list, for what is not understood.
	label string
}

// sqlSession is a connection's open transaction.
type sqlSession struct {
	id            string
	inTx          bool
	autocommitOff bool
	// writes are the ids of the distinct write shapes of the open transaction.
	writes   []int
	overflow bool
}

// sqlTxStat counts one distinct set of write shapes committed together.
type sqlTxStat struct {
	shapes []int
	count  int64
}

// sqlTxGroup is a set of write shapes that committed together, as it goes to the trace.
type sqlTxGroup struct {
	id     string
	count  int64
	shapes []*sqlShapeStat
}

// sqlWorkload accumulates the statements of a log: shapes with their counts,
// what was not understood, and the transactions of each connection.
type sqlWorkload struct {
	index                *sqlSchemaIndex
	format               sqlLogFormat
	facts                sqlLogFacts
	shapeCap, sessionCap int

	shapeByText map[string]*sqlShapeStat
	shapes      []*sqlShapeStat
	// otherShapes counts executions of shapes that came after the cap.
	otherShapes   int64
	notUnderstood map[string]int64
	// truncated counts statements a log or the server cut short.
	truncated int64
	// unreadable counts statements over the size cap or nested past what the reader follows.
	unreadable   int64
	housekeeping int64
	// statements counts executions of every statement that is not housekeeping.
	statements int64
	// tableHits counts executions that name a table of the schema.
	tableHits   int64
	first, last string

	sessions    map[string]*list.Element
	recent      *list.List
	evicted     int64
	evictedOpen int64
	txByKey     map[string]*sqlTxStat
	txOrder     []string
}

func newSQLWorkload(index *sqlSchemaIndex) *sqlWorkload {
	return &sqlWorkload{index: index, shapeCap: sqlShapeCap, sessionCap: sqlSessionCap,
		shapeByText: map[string]*sqlShapeStat{}, notUnderstood: map[string]int64{},
		sessions: map[string]*list.Element{}, recent: list.New(), txByKey: map[string]*sqlTxStat{}}
}

// sqlUnderstoodLabels is the fixed list a statement that is not understood is
// reported by; anything else is "other" and is never echoed (spec section 8).
var sqlUnderstoodLabels = []string{"select", "insert", "replace", "update", "delete", "with", "merge", "call", "copy"}

func sqlLabelOf(word string) string {
	word = strings.ToLower(word)
	if slices.Contains(sqlUnderstoodLabels, word) {
		return word
	}
	return "other"
}

// sqlHousekeepingWords start statements that read or write no table the plan sees.
var sqlHousekeepingWords = []string{"set", "use", "show", "deallocate", "prepare", "execute", "discard", "reset", "listen",
	"unlisten", "notify", "savepoint", "release", "lock", "unlock", "explain", "describe", "desc", "analyze", "vacuum",
	"checkpoint", "flush", "kill", "declare", "fetch", "close", "do", "load", "grant", "revoke"}

// sqlStatementClass says what a statement is to the workload: a transaction
// control word, housekeeping, or a statement to shape.
func sqlStatementClass(tokens []sqlToken) string {
	first := tokens[0]
	switch {
	case first.is("begin") || first.is("start") && len(tokens) > 1 && tokens[1].is("transaction"):
		return "begin"
	case first.is("commit") || first.is("end"):
		return "commit"
	case first.is("rollback") && (len(tokens) < 2 || !tokens[1].is("to")):
		return "rollback"
	case first.is("set"):
		return sqlSetClass(tokens)
	case first.Kind == sqlTokIdent && slices.ContainsFunc(sqlHousekeepingWords, first.is):
		return "housekeeping"
	}
	return "statement"
}

// sqlSetClass finds SET autocommit = 0 or 1 among the SET statements, from the
// one bit the lexer keeps for it; it never reads a number's value.
func sqlSetClass(tokens []sqlToken) string {
	for at, token := range tokens {
		if !sqlIsAutocommitName(token) || at+2 >= len(tokens) || !tokens[at+1].isPunct("=") {
			continue
		}
		switch value := tokens[at+2]; {
		case value.is("off") || value.is("false") || value.Bit == 1:
			return "autocommit0"
		case value.is("on") || value.is("true") || value.Bit == 2:
			return "autocommit1"
		}
	}
	return "housekeeping"
}

// window widens the capture window to include a time.
func (w *sqlWorkload) window(when string) {
	if when == "" {
		return
	}
	if w.first == "" || when < w.first {
		w.first = when
	}
	if when > w.last {
		w.last = when
	}
}

// add counts one statement text of the log.
func (w *sqlWorkload) add(stmt sqlLogStatement) {
	if stmt.count <= 0 {
		stmt.count = 1
	}
	w.window(stmt.when)
	switch {
	case stmt.oversize:
		w.unreadable += stmt.count
		w.statements += stmt.count
		w.notUnderstood["other"] += stmt.count
		return
	case stmt.cut:
		w.statements += stmt.count
		w.truncated += stmt.count
		first, _, _ := strings.Cut(strings.TrimSpace(stmt.text), " ")
		w.notUnderstood[sqlLabelOf(first)] += stmt.count
		return
	}
	for _, statement := range lexSQLStatements(stmt.text, w.index.dialect) {
		w.addStatement(statement, stmt)
	}
}

func (w *sqlWorkload) addStatement(statement sqlStatementTokens, stmt sqlLogStatement) {
	tokens := statement.tokens
	switch class := sqlStatementClass(tokens); class {
	case "statement":
	case "housekeeping":
		w.housekeeping += stmt.count
		return
	default:
		w.housekeeping += stmt.count
		w.control(class, stmt.session)
		return
	}
	if statement.truncated {
		w.statements += stmt.count
		w.truncated += stmt.count
		w.notUnderstood[sqlLabelOf(tokens[0].Text)] += stmt.count
		return
	}
	text := w.index.normalize(tokens)
	stat := w.shapeByText[text]
	if stat == nil {
		if len(w.shapes) >= w.shapeCap {
			w.statements += stmt.count
			w.otherShapes += stmt.count
			return
		}
		if len(text) > sqlShapeTextCap {
			w.statements += stmt.count
			w.notUnderstood["other"] += stmt.count
			return
		}
		stat = w.register(text, tokens)
	}
	if stat.housekeeping {
		w.housekeeping += stmt.count
		return
	}
	w.statements += stmt.count
	if stat.shape.unsupported == "deeply nested query" {
		w.unreadable += stmt.count
	}
	stat.count += stmt.count
	if stat.shape.unsupported != "deeply nested query" && (stat.shape.mainKnown || slices.ContainsFunc(stat.shape.tables, w.index.knows)) {
		w.tableHits += stmt.count
	}
	if !stat.understood {
		w.notUnderstood[stat.label] += stmt.count
		return
	}
	if stmt.session != "" {
		w.touch(stmt.session)
		if sqlIsWrite(stat.shape.kind) {
			w.recordWrite(stmt.session, stat.id)
		}
	}
}

func sqlIsWrite(kind string) bool {
	return kind == "insert" || kind == "replace" || kind == "update" || kind == "delete"
}

func (w *sqlWorkload) register(text string, tokens []sqlToken) *sqlShapeStat {
	shape := w.index.readShape(tokens)
	stat := &sqlShapeStat{id: len(w.shapes), shape: shape, label: sqlLabelOf(tokens[0].Text)}
	stat.housekeeping = shape.kind == "select" && len(shape.tables) == 0 && shape.unsupported == ""
	stat.understood = shape.mainKnown && shape.unsupported == "" && (shape.kind == "select" || sqlIsWrite(shape.kind))
	w.shapeByText[text] = stat
	w.shapes = append(w.shapes, stat)
	return stat
}

// touch finds or opens a connection's record and marks it the most recent,
// evicting the oldest connection past the cap with its open transaction.
func (w *sqlWorkload) touch(id string) *sqlSession {
	if element, ok := w.sessions[id]; ok {
		w.recent.MoveToFront(element)
		return element.Value.(*sqlSession)
	}
	session := &sqlSession{id: id}
	w.sessions[id] = w.recent.PushFront(session)
	if w.recent.Len() > w.sessionCap {
		oldest := w.recent.Back()
		old := oldest.Value.(*sqlSession)
		w.recent.Remove(oldest)
		delete(w.sessions, old.id)
		w.evicted++
		if old.inTx {
			w.evictedOpen++
		}
	}
	return session
}

func (w *sqlWorkload) recordWrite(id string, shapeID int) {
	session := w.touch(id)
	if !session.inTx && session.autocommitOff {
		session.inTx = true
	}
	if !session.inTx || slices.Contains(session.writes, shapeID) {
		return
	}
	if len(session.writes) >= sqlTxShapeCap {
		session.overflow = true
		return
	}
	session.writes = append(session.writes, shapeID)
}

// control applies BEGIN, COMMIT, ROLLBACK and SET autocommit to a connection.
func (w *sqlWorkload) control(class, id string) {
	if id == "" {
		return
	}
	session := w.touch(id)
	switch class {
	case "begin":
		w.closeTx(session)
		session.inTx = true
	case "commit":
		w.closeTx(session)
	case "rollback":
		session.inTx, session.writes, session.overflow = false, nil, false
	case "autocommit0":
		session.autocommitOff = true
	case "autocommit1":
		w.closeTx(session)
		session.autocommitOff = false
	}
}

// closeTx ends a transaction that committed: a set of two or more distinct
// writes is counted as one group.
func (w *sqlWorkload) closeTx(session *sqlSession) {
	if session.inTx && len(session.writes) >= 2 && !session.overflow {
		ids := slices.Clone(session.writes)
		slices.Sort(ids)
		parts := make([]string, len(ids))
		for position, id := range ids {
			parts[position] = strconv.Itoa(id)
		}
		key := strings.Join(parts, ",")
		stat, seen := w.txByKey[key]
		if !seen {
			stat = &sqlTxStat{shapes: ids}
			w.txByKey[key] = stat
			w.txOrder = append(w.txOrder, key)
		}
		stat.count++
	}
	session.inTx, session.writes, session.overflow = false, nil, false
}

// transactions returns the atomic groups, numbered tx1, tx2, ... in the order
// of their shapes' text, so the numbers do not depend on the order of the log.
func (w *sqlWorkload) transactions() []sqlTxGroup {
	groups := make([]sqlTxGroup, 0, len(w.txOrder))
	for _, key := range w.txOrder {
		stat := w.txByKey[key]
		group := sqlTxGroup{count: stat.count}
		for _, id := range stat.shapes {
			group.shapes = append(group.shapes, w.shapes[id])
		}
		slices.SortFunc(group.shapes, func(a, b *sqlShapeStat) int { return strings.Compare(a.shape.text, b.shape.text) })
		groups = append(groups, group)
	}
	slices.SortFunc(groups, func(a, b sqlTxGroup) int { return strings.Compare(sqlTxGroupKey(a), sqlTxGroupKey(b)) })
	for position := range groups {
		groups[position].id = "tx" + strconv.Itoa(position+1)
	}
	return groups
}

func sqlTxGroupKey(group sqlTxGroup) string {
	texts := make([]string, len(group.shapes))
	for position, stat := range group.shapes {
		texts[position] = stat.shape.text
	}
	return strings.Join(texts, "\x00")
}
