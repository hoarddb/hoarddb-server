package cli

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"strings"
)

// sqlDialect names the SQL a file is written in. The two dialects differ in
// what a double quote means and in which comments exist, and that is all the
// lexer needs to know.
type sqlDialect string

const (
	sqlMySQL    sqlDialect = "mysql"
	sqlPostgres sqlDialect = "postgres"
)

// sqlTokenKind is the class of one token. Every literal kind has its own
// class so the reader can tell a number from a string without keeping either.
type sqlTokenKind uint8

const (
	sqlTokEOF sqlTokenKind = iota
	// sqlTokIdent is a bare word: a keyword or an unquoted name.
	sqlTokIdent
	// sqlTokQuoted is a quoted identifier, its text without the quotes.
	sqlTokQuoted
	// The literal classes carry a length and never their bytes (spec section 8).
	sqlTokString
	sqlTokNumber
	sqlTokHex
	sqlTokBit
	sqlTokDollar
	// sqlTokBad is a literal or comment that ran to the end of the input.
	sqlTokBad
	// sqlTokPlaceholder is ?, $1 or :name.
	sqlTokPlaceholder
	sqlTokPunct
	// sqlTokEnd is the statement delimiter.
	sqlTokEnd
)

// sqlToken is one lexed token. For a literal, Text is empty by construction
// and Length is the byte length of its body: the guarantee that no literal
// byte can reach a plan, a model or a refusal is that the lexer never stores one.
//
// Small is the one exception, and the lexer fills it only while keepSmall is
// set: the width in a column type such as tinyint(1) is a number the schema
// reader must read. The DDL reader sets keepSmall for CREATE and ALTER
// statements and never for INSERT bodies, logs or the shape normaliser.
//
// Bit is the other exception, and the only one a log statement has: the lexer
// fills it for the number after "SET autocommit =", as 1 for 0 and 2 for 1.
// No other number, in a SET or elsewhere, keeps anything but its length.
type sqlToken struct {
	Kind   sqlTokenKind
	Text   string
	Length int
	Small  int
	Bit    int8
}

func (token sqlToken) isLiteral() bool {
	switch token.Kind {
	case sqlTokString, sqlTokNumber, sqlTokHex, sqlTokBit, sqlTokDollar:
		return true
	}
	return false
}

// is reports a bare word equal to word, ignoring case. word is lower case.
func (token sqlToken) is(word string) bool {
	return token.Kind == sqlTokIdent && strings.EqualFold(token.Text, word)
}

func (token sqlToken) isPunct(text string) bool {
	return token.Kind == sqlTokPunct && token.Text == text
}

// isName reports a token that can be a table or column name.
func (token sqlToken) isName() bool { return token.Kind == sqlTokIdent || token.Kind == sqlTokQuoted }

// sqlLexer turns a stream of SQL into tokens without holding more than one
// buffer of it, so a dump of any size is read in one pass.
type sqlLexer struct {
	in      *bufio.Reader
	dialect sqlDialect
	// delimiter ends a statement; a MySQL dump changes it with DELIMITER.
	delimiter string
	// backslash is true while a PostgreSQL string treats \ as an escape, which
	// is the case until the dump says standard_conforming_strings is on.
	backslash bool
	// versioned counts the open /*! ... */ bodies, which are lexed as SQL.
	versioned int
	consumed  int64
	atStart   bool
	keepSmall bool
	// keepBit makes the next small number keep whether it is 0 or 1.
	keepBit bool
	// ansiQuotes makes a MySQL double quote start an identifier.
	ansiQuotes bool
}

func newSQLLexer(source io.Reader, dialect sqlDialect) *sqlLexer {
	lexer := &sqlLexer{in: bufio.NewReaderSize(source, 64*1024), dialect: dialect, delimiter: ";", atStart: true}
	// Until a PostgreSQL dump says standard_conforming_strings is on, a
	// backslash escapes: that is the setting older servers dumped under.
	lexer.backslash = true
	if head := lexer.peek(3); bytes.Equal(head, []byte{0xef, 0xbb, 0xbf}) {
		lexer.discard(3)
	}
	return lexer
}

func (l *sqlLexer) peek(count int) []byte {
	// A short read at the end of input is the answer, not a failure.
	head, _ := l.in.Peek(count)
	return head
}

func (l *sqlLexer) discard(count int) {
	skipped, _ := l.in.Discard(count)
	l.consumed += int64(skipped)
}

func (l *sqlLexer) readByte() (byte, bool) {
	next, err := l.in.ReadByte()
	if err != nil {
		return 0, false
	}
	l.consumed++
	return next, true
}

func (l *sqlLexer) unreadByte() {
	if l.in.UnreadByte() == nil {
		l.consumed--
	}
}

// skipLine discards the rest of the current line, newline included.
func (l *sqlLexer) skipLine() {
	for {
		next, more := l.readByte()
		if !more || next == '\n' {
			return
		}
	}
}

// skipCopyData discards the rows of a PostgreSQL COPY ... FROM stdin up to the
// line that holds only \. and returns how many bytes it passed over. The rows
// are never tokenised: they are values, and values stay unread.
func (l *sqlLexer) skipCopyData() int64 {
	start := l.consumed
	for {
		line, err := l.in.ReadSlice('\n')
		l.consumed += int64(len(line))
		if errors.Is(err, bufio.ErrBufferFull) {
			continue
		}
		if string(bytes.TrimRight(line, "\r\n")) == `\.` || err != nil {
			return l.consumed - start
		}
	}
}

func isSQLSpace(next byte) bool {
	return next == ' ' || next == '\t' || next == '\n' || next == '\r' || next == '\f' || next == '\v'
}

func isSQLIdentStart(next byte) bool {
	return next == '_' || next >= 0x80 || (next >= 'a' && next <= 'z') || (next >= 'A' && next <= 'Z')
}

func isSQLDigit(next byte) bool { return next >= '0' && next <= '9' }

func isSQLIdentPart(next byte) bool { return isSQLIdentStart(next) || isSQLDigit(next) || next == '$' }

// next returns the next token; sqlTokEOF repeats at the end of the input.
func (l *sqlLexer) next() sqlToken {
	for {
		if !l.skipBlanks() {
			return sqlToken{Kind: sqlTokEOF}
		}
		head := l.peek(len(l.delimiter))
		if bytes.Equal(head, []byte(l.delimiter)) {
			l.discard(len(l.delimiter))
			l.atStart = true
			return sqlToken{Kind: sqlTokEnd}
		}
		if l.atStart && l.dialect == sqlPostgres && head[0] == '\\' {
			// psql meta-commands (\connect, \restrict) are lines, not SQL.
			l.skipLine()
			continue
		}
		token := l.lexToken()
		if l.atStart && l.dialect == sqlMySQL && token.is("delimiter") {
			l.readDelimiter()
			continue
		}
		l.atStart = false
		return token
	}
}

// readDelimiter takes the rest of a DELIMITER line as the new statement end.
func (l *sqlLexer) readDelimiter() {
	var line []byte
	for {
		next, more := l.readByte()
		if !more || next == '\n' {
			break
		}
		line = append(line, next)
	}
	if replacement := strings.TrimSpace(string(line)); replacement != "" {
		l.delimiter = replacement
	}
}

// skipBlanks passes whitespace and comments and reports whether input remains.
func (l *sqlLexer) skipBlanks() bool {
	for {
		head := l.peek(3)
		if len(head) == 0 {
			return false
		}
		switch {
		case isSQLSpace(head[0]):
			l.discard(1)
		case l.startsLineComment(head):
			l.skipLine()
		case head[0] == '/' && len(head) > 1 && head[1] == '*':
			l.skipBlockComment(head)
		case l.versioned > 0 && head[0] == '*' && len(head) > 1 && head[1] == '/':
			l.discard(2)
			l.versioned--
		default:
			return true
		}
	}
}

func (l *sqlLexer) startsLineComment(head []byte) bool {
	switch {
	case head[0] == '#':
		return l.dialect == sqlMySQL
	case head[0] == '-' && len(head) > 1 && head[1] == '-':
		if l.dialect == sqlPostgres {
			return true
		}
		return len(head) == 2 || isSQLSpace(head[2]) || head[2] < 0x20
	}
	return false
}

// skipBlockComment passes a comment, except a MySQL /*! ... */ body, whose
// content is SQL and is lexed.
func (l *sqlLexer) skipBlockComment(head []byte) {
	if l.dialect == sqlMySQL && len(head) > 2 && (head[2] == '!' || head[2] == 'M') {
		skip := 3
		if head[2] == 'M' {
			if marker := l.peek(4); len(marker) == 4 && marker[3] == '!' {
				skip = 4
			} else {
				l.skipPlainBlock()
				return
			}
		}
		l.discard(skip)
		for {
			digit := l.peek(1)
			if len(digit) == 0 || !isSQLDigit(digit[0]) {
				break
			}
			l.discard(1)
		}
		l.versioned++
		return
	}
	l.skipPlainBlock()
}

func (l *sqlLexer) skipPlainBlock() {
	l.discard(2)
	depth := 1
	for depth > 0 {
		head := l.peek(2)
		switch {
		case len(head) == 0:
			return
		case head[0] == '*' && len(head) == 2 && head[1] == '/':
			l.discard(2)
			depth--
		case l.dialect == sqlPostgres && head[0] == '/' && len(head) == 2 && head[1] == '*':
			l.discard(2)
			depth++
		default:
			l.discard(1)
		}
	}
}

// lexToken reads one token; the caller has skipped blanks and checked the delimiter.
func (l *sqlLexer) lexToken() sqlToken {
	first, _ := l.readByte()
	switch {
	case isSQLIdentStart(first):
		return l.lexWord(first)
	case isSQLDigit(first), first == '.' && l.peekDigit():
		return l.lexNumber(first)
	case first == '\'':
		return l.lexString(l.backslash)
	case first == '`':
		return l.lexQuoted('`')
	case first == '"':
		if l.dialect == sqlMySQL && !l.ansiQuotes {
			return l.lexQuotedBody('"', true)
		}
		return l.lexQuoted('"')
	case first == '?':
		return sqlToken{Kind: sqlTokPlaceholder}
	case first == '$' && l.dialect == sqlPostgres:
		return l.lexDollar()
	case first == ':':
		return l.lexColon()
	case first == '@' && l.dialect == sqlMySQL:
		return l.lexUserVariable()
	}
	return l.lexPunct(first)
}

func (l *sqlLexer) peekDigit() bool {
	head := l.peek(1)
	return len(head) == 1 && isSQLDigit(head[0])
}

// lexWord reads a bare word, or the literal it introduces: X'..', B'..',
// N'..', E'..' and a MySQL _charset'..' introducer.
func (l *sqlLexer) lexWord(first byte) sqlToken {
	word := []byte{first}
	for {
		next, more := l.readByte()
		if !more {
			break
		}
		if !isSQLIdentPart(next) {
			l.unreadByte()
			break
		}
		word = append(word, next)
	}
	quote := l.peek(1)
	if len(quote) == 1 && quote[0] == '\'' {
		switch {
		case len(word) == 1 && (word[0] == 'x' || word[0] == 'X'):
			l.discard(1)
			return l.asLiteral(l.lexString(false), sqlTokHex)
		case len(word) == 1 && (word[0] == 'b' || word[0] == 'B'):
			l.discard(1)
			return l.asLiteral(l.lexString(false), sqlTokBit)
		case len(word) == 1 && (word[0] == 'n' || word[0] == 'N'):
			l.discard(1)
			return l.lexString(l.backslash)
		case len(word) == 1 && (word[0] == 'e' || word[0] == 'E') && l.dialect == sqlPostgres:
			l.discard(1)
			return l.lexString(true)
		case word[0] == '_' && l.dialect == sqlMySQL:
			l.discard(1)
			return l.lexString(true)
		}
	}
	return sqlToken{Kind: sqlTokIdent, Text: string(word)}
}

// asLiteral keeps the length of a lexed string under a different literal class.
func (l *sqlLexer) asLiteral(token sqlToken, kind sqlTokenKind) sqlToken {
	if token.Kind == sqlTokString {
		token.Kind = kind
	}
	return token
}

func (l *sqlLexer) lexNumber(first byte) sqlToken {
	length := 1
	small, plain := int(first-'0'), isSQLDigit(first)
	hex := false
	if first == '0' {
		if marker := l.peek(1); len(marker) == 1 && (marker[0] == 'x' || marker[0] == 'X') {
			hex = true
		}
	}
	previous := first
	for {
		next, more := l.readByte()
		if !more {
			break
		}
		exponentSign := (next == '+' || next == '-') && !hex && (previous == 'e' || previous == 'E')
		if !isSQLIdentPart(next) && next != '.' && !exponentSign {
			l.unreadByte()
			break
		}
		length++
		previous = next
		plain = plain && isSQLDigit(next) && length <= 5
		if plain {
			small = small*10 + int(next-'0')
		}
	}
	if hex {
		return sqlToken{Kind: sqlTokHex, Length: length}
	}
	token := sqlToken{Kind: sqlTokNumber, Length: length}
	if l.keepSmall && plain {
		token.Small = small
	}
	if l.keepBit && plain && length == 1 && small <= 1 {
		token.Bit = int8(small) + 1
	}
	return token
}

// lexString reads the body of a quoted string, the opening quote already
// taken. A doubled quote is one quote; with escapes, \ takes the next byte.
func (l *sqlLexer) lexString(escapes bool) sqlToken {
	return l.lexQuotedBody('\'', escapes)
}

func (l *sqlLexer) lexQuotedBody(quote byte, escapes bool) sqlToken {
	length := 0
	for {
		next, more := l.readByte()
		if !more {
			return sqlToken{Kind: sqlTokBad, Length: length}
		}
		switch {
		case escapes && next == '\\':
			if _, more := l.readByte(); !more {
				return sqlToken{Kind: sqlTokBad, Length: length}
			}
			length += 2
		case next == quote:
			if following := l.peek(1); len(following) == 1 && following[0] == quote {
				l.discard(1)
				length += 2
				continue
			}
			return sqlToken{Kind: sqlTokString, Length: length}
		default:
			length++
		}
	}
}

// lexQuoted reads a quoted identifier; a doubled quote inside is one quote.
func (l *sqlLexer) lexQuoted(quote byte) sqlToken {
	var name []byte
	for {
		next, more := l.readByte()
		if !more {
			return sqlToken{Kind: sqlTokBad}
		}
		if next != quote {
			name = append(name, next)
			continue
		}
		if following := l.peek(1); len(following) == 1 && following[0] == quote {
			l.discard(1)
			name = append(name, quote)
			continue
		}
		return sqlToken{Kind: sqlTokQuoted, Text: string(name)}
	}
}

// lexDollar reads $1, a $tag$ ... $tag$ body, or a lone $.
func (l *sqlLexer) lexDollar() sqlToken {
	head := l.peek(128)
	if len(head) > 0 && isSQLDigit(head[0]) {
		for len(head) > 0 && isSQLDigit(head[0]) {
			l.discard(1)
			head = l.peek(1)
		}
		return sqlToken{Kind: sqlTokPlaceholder}
	}
	tagLength := 0
	for tagLength < len(head) && (isSQLIdentStart(head[tagLength]) || (tagLength > 0 && isSQLDigit(head[tagLength]))) {
		tagLength++
	}
	if tagLength >= len(head) || head[tagLength] != '$' {
		return sqlToken{Kind: sqlTokPunct, Text: "$"}
	}
	closer := "$" + string(head[:tagLength]) + "$"
	l.discard(tagLength + 1)
	length := 0
	for {
		next, more := l.readByte()
		if !more {
			return sqlToken{Kind: sqlTokBad, Length: length}
		}
		if next == '$' && bytes.HasPrefix(l.peek(len(closer)-1), []byte(closer[1:])) {
			l.discard(len(closer) - 1)
			return sqlToken{Kind: sqlTokDollar, Length: length}
		}
		length++
	}
}

// lexColon reads ::, := or a :name placeholder.
func (l *sqlLexer) lexColon() sqlToken {
	head := l.peek(1)
	switch {
	case len(head) == 1 && head[0] == ':':
		l.discard(1)
		return sqlToken{Kind: sqlTokPunct, Text: "::"}
	case len(head) == 1 && head[0] == '=':
		l.discard(1)
		return sqlToken{Kind: sqlTokPunct, Text: ":="}
	case len(head) == 1 && isSQLIdentStart(head[0]):
		for {
			next, more := l.readByte()
			if !more {
				break
			}
			if !isSQLIdentPart(next) {
				l.unreadByte()
				break
			}
		}
		return sqlToken{Kind: sqlTokPlaceholder}
	}
	return sqlToken{Kind: sqlTokPunct, Text: ":"}
}

// lexUserVariable reads @name and @@name as a word.
func (l *sqlLexer) lexUserVariable() sqlToken {
	name := []byte{'@'}
	for {
		next, more := l.readByte()
		if !more {
			break
		}
		if !isSQLIdentPart(next) && next != '@' && next != '.' {
			l.unreadByte()
			break
		}
		name = append(name, next)
	}
	return sqlToken{Kind: sqlTokIdent, Text: string(name)}
}

// sqlOperators are the multi-byte operators, longest first.
var sqlOperators = []string{"->>", "<=>", "!~*", "<=", ">=", "<>", "!=", "||", "&&", "->", "<<", ">>", "@>", "<@", "~*", "!~", "=>", "#>", "@@"}

func (l *sqlLexer) lexPunct(first byte) sqlToken {
	rest := l.peek(2)
	text := string(append([]byte{first}, rest...))
	for _, operator := range sqlOperators {
		if strings.HasPrefix(text, operator) {
			l.discard(len(operator) - 1)
			return sqlToken{Kind: sqlTokPunct, Text: operator}
		}
	}
	return sqlToken{Kind: sqlTokPunct, Text: string(first)}
}

// sqlKeywords are the words sqlNormalize writes in lower case; every other
// bare word is an identifier and keeps its spelling.
var sqlKeywords = map[string]bool{
	"select": true, "from": true, "where": true, "and": true, "or": true, "not": true, "in": true, "exists": true,
	"join": true, "left": true, "right": true, "inner": true, "outer": true, "cross": true, "on": true, "using": true,
	"as": true, "order": true, "by": true, "group": true, "having": true, "limit": true, "offset": true, "union": true,
	"all": true, "insert": true, "into": true, "values": true, "update": true, "set": true, "delete": true,
	"returning": true, "like": true, "ilike": true, "between": true, "is": true, "null": true, "asc": true,
	"desc": true, "distinct": true, "case": true, "when": true, "then": true, "else": true, "end": true,
	"with": true, "for": true, "skip": true, "locked": true, "duplicate": true, "key": true, "conflict": true,
	"do": true, "nothing": true, "replace": true, "begin": true, "commit": true, "rollback": true,
	"start": true, "transaction": true, "create": true, "table": true, "view": true, "index": true,
	"unique": true, "primary": true, "foreign": true, "references": true, "alter": true, "add": true,
	"constraint": true, "default": true, "only": true, "true": true, "false": true,
}

// sqlNormalize writes the shape text of a statement: comments dropped,
// literals, placeholders and IN lists reduced to ?, keywords in lower case,
// identifiers kept. It is built from tokens only, so no literal byte can be in it.
func sqlNormalize(text string, dialect sqlDialect) string {
	lexer := newSQLLexer(strings.NewReader(text), dialect)
	var tokens []sqlToken
	for {
		token := lexer.next()
		if token.Kind == sqlTokEOF || token.Kind == sqlTokEnd {
			break
		}
		tokens = append(tokens, token)
	}
	return sqlNormalizeTokens(sqlCollapseLists(tokens))
}

// sqlNormalizeTokens writes the shape text of tokens that sqlCollapseLists
// has already reduced.
func sqlNormalizeTokens(tokens []sqlToken) string {
	var out strings.Builder
	for index, token := range tokens {
		piece := sqlShapeText(token)
		if index > 0 && sqlNeedsSpace(tokens[:index], token) {
			out.WriteByte(' ')
		}
		out.WriteString(piece)
	}
	return out.String()
}

func sqlShapeText(token sqlToken) string {
	switch {
	case token.isLiteral(), token.Kind == sqlTokPlaceholder, token.Kind == sqlTokBad:
		return "?"
	case token.Kind == sqlTokIdent && sqlKeywords[strings.ToLower(token.Text)]:
		return strings.ToLower(token.Text)
	}
	return token.Text
}

// sqlNeedsSpace says whether token is written apart from the tokens before it.
// An opening parenthesis hugs a function name but not a table name.
func sqlNeedsSpace(before []sqlToken, token sqlToken) bool {
	previous := before[len(before)-1]
	switch {
	case token.isPunct(",") || token.isPunct(")") || token.isPunct(".") || token.isPunct("::"):
		return false
	case previous.isPunct("(") || previous.isPunct(".") || previous.isPunct("::"):
		return false
	case token.isPunct("("):
		return !sqlIsCallName(before)
	}
	return true
}

// sqlIsCallName reports that the last token before a parenthesis is a
// function name, not a table or an alias that a column list follows.
func sqlIsCallName(before []sqlToken) bool {
	last := before[len(before)-1]
	if last.Kind != sqlTokIdent && last.Kind != sqlTokQuoted {
		return false
	}
	if last.Kind == sqlTokIdent && sqlKeywords[strings.ToLower(last.Text)] {
		return false
	}
	if len(before) > 1 {
		owner := before[len(before)-2]
		for _, word := range []string{"into", "from", "join", "update", "table", "as", "on", "exists"} {
			if owner.is(word) {
				return false
			}
		}
	}
	return true
}

// sqlCollapseLists reduces IN (?, ?, ?) to IN (?) and a multi-row VALUES to
// one row, so the same statement with a different list length is one shape.
func sqlCollapseLists(tokens []sqlToken) []sqlToken {
	out := make([]sqlToken, 0, len(tokens))
	for index := 0; index < len(tokens); index++ {
		out = append(out, tokens[index])
		if !tokens[index].is("in") && !tokens[index].is("values") {
			continue
		}
		next := index + 1
		for written := false; ; {
			closeAt, ok := sqlLiteralTuple(tokens, next)
			if !ok {
				break
			}
			if !written {
				out = append(out, tokens[next], sqlToken{Kind: sqlTokPlaceholder}, tokens[closeAt])
				written = true
			}
			next = closeAt + 1
			if tokens[index].is("in") || next >= len(tokens) || !tokens[next].isPunct(",") {
				break
			}
			next++
		}
		index = next - 1
	}
	return out
}

// sqlLiteralTuple reports a parenthesised run of literals, placeholders and
// commas starting at open, and the index of its closing parenthesis.
func sqlLiteralTuple(tokens []sqlToken, open int) (int, bool) {
	if open >= len(tokens) || !tokens[open].isPunct("(") {
		return 0, false
	}
	for at := open + 1; at < len(tokens); at++ {
		switch {
		case tokens[at].isPunct(")"):
			return at, at > open+1
		case tokens[at].isLiteral() || tokens[at].Kind == sqlTokPlaceholder || tokens[at].isPunct(",") || tokens[at].is("null"):
		default:
			return 0, false
		}
	}
	return 0, false
}
