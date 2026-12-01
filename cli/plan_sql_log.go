package cli

import (
	"bufio"
	"bytes"
	"encoding/csv"
	"errors"
	"fmt"
	"io"
	"os"
	"regexp"
	"strconv"
	"strings"
)

// sqlLogFormat names a query-log format the plan reads.
type sqlLogFormat string

const (
	sqlLogSlow       sqlLogFormat = "MySQL slow log"
	sqlLogGeneral    sqlLogFormat = "MySQL general log"
	sqlLogPostgres   sqlLogFormat = "PostgreSQL text log"
	sqlLogStatements sqlLogFormat = "pg_stat_statements export"
	sqlLogDigest     sqlLogFormat = "MySQL digest export"
)

// The capture commands, in the words of the refusals that name them.
const (
	planPGSSCopy  = `\copy (SELECT calls, query FROM pg_stat_statements WHERE dbid = (SELECT oid FROM pg_database WHERE datname = current_database())) TO 'pgss.csv' WITH (FORMAT csv, HEADER)`
	planDigestSQL = `mysql -B -e "SELECT COUNT_STAR, DIGEST_TEXT FROM performance_schema.events_statements_summary_by_digest WHERE SCHEMA_NAME = DATABASE() AND DIGEST_TEXT IS NOT NULL" <db> > digest.tsv`
)

// sqlLogStatement is one statement text a log holds, with how often it ran,
// the connection that ran it and when. A statement-statistics export has a
// count and no session; the other formats have one run each.
type sqlLogStatement struct {
	text    string
	session string
	when    string
	count   int64
	// oversize is a statement over the cap: its text was not kept.
	oversize bool
	// cut is a statement the server's own limit cut short.
	cut bool
}

// sqlLogFacts are what a log says about itself, apart from its statements.
type sqlLogFacts struct {
	// sessions is true when statements carry a connection id.
	sessions bool
	// fastestSeconds is the shortest Query_time of a slow log.
	fastestSeconds float64
	hasFastest     bool
	statements     int64
}

// sqlLineCap bounds one line; a longer one keeps its first bytes.
const sqlLineCap = 4 << 20

// sqlLineReader yields lines without their terminator.
type sqlLineReader struct {
	in  *bufio.Reader
	err error
}

func newSQLLineReader(source io.Reader) *sqlLineReader {
	return &sqlLineReader{in: bufio.NewReaderSize(source, 256*1024)}
}

func (r *sqlLineReader) next() (string, bool) {
	var line []byte
	for {
		fragment, more, err := r.in.ReadLine()
		if err != nil {
			if !errors.Is(err, io.EOF) {
				r.err = err
			}
			return string(line), len(line) > 0
		}
		if len(line) < sqlLineCap {
			line = append(line, fragment...)
		}
		if !more {
			return string(line), true
		}
	}
}

// sqlEntryText collects the lines of one statement under the statement cap.
type sqlEntryText struct {
	text strings.Builder
	over bool
}

func (e *sqlEntryText) add(line string) {
	if e.over {
		return
	}
	if e.text.Len()+len(line) > sqlStatementCap {
		e.over = true
		e.text.Reset()
		return
	}
	if e.text.Len() > 0 {
		e.text.WriteByte('\n')
	}
	e.text.WriteString(line)
}

func (e *sqlEntryText) empty() bool { return e.text.Len() == 0 && !e.over }

func (e *sqlEntryText) reset() { e.text.Reset(); e.over = false }

// readSQLLog reads every statement of a log of the given format and calls
// emit for each. Lines that carry no statement are dropped before any lexing:
// connection lines, user and host, parameters and errors (spec section 8).
func readSQLLog(source io.Reader, format sqlLogFormat, emit func(sqlLogStatement)) (sqlLogFacts, error) {
	var facts sqlLogFacts
	counted := func(statement sqlLogStatement) {
		facts.statements++
		facts.sessions = facts.sessions || statement.session != ""
		emit(statement)
	}
	var err error
	switch format {
	case sqlLogSlow:
		err = readSlowLog(source, counted, &facts)
	case sqlLogGeneral:
		err = readGeneralLog(source, counted)
	case sqlLogPostgres:
		err = readPostgresLog(source, counted)
	case sqlLogStatements:
		err = readStatementsCSV(source, counted)
	case sqlLogDigest:
		err = readDigestExport(source, counted)
	default:
		err = fmt.Errorf("log format %q is not one this version reads", format)
	}
	return facts, err
}

// sqlLogTime turns the time of a log line into "2006-01-02 15:04:05", which
// sorts as text; it returns "" for a time it does not know.
func sqlLogTime(text string) string {
	text = strings.TrimSpace(text)
	switch {
	case len(text) >= 19 && text[4] == '-' && text[7] == '-' && (text[10] == 'T' || text[10] == ' ') && text[13] == ':':
		return text[:10] + " " + text[11:19]
	case len(text) >= 15 && text[6] == ' ':
		fields := strings.Fields(text)
		if len(fields) == 2 && len(fields[0]) == 6 && len(fields[1]) >= 7 {
			clock := fields[1]
			if len(clock) == 7 {
				clock = "0" + clock
			}
			return "20" + fields[0][:2] + "-" + fields[0][2:4] + "-" + fields[0][4:] + " " + clock
		}
	}
	return ""
}

func readSlowLog(source io.Reader, emit func(sqlLogStatement), facts *sqlLogFacts) error {
	lines := newSQLLineReader(source)
	var body sqlEntryText
	var when, session string
	var seconds float64
	inBody, administrator := false, false
	flush := func() {
		if inBody && !administrator && !body.empty() {
			if !facts.hasFastest || seconds < facts.fastestSeconds {
				facts.fastestSeconds, facts.hasFastest = seconds, true
			}
			emit(sqlLogStatement{text: body.text.String(), session: session, when: when, count: 1, oversize: body.over})
		}
		body.reset()
		inBody, administrator = false, false
	}
	for {
		line, more := lines.next()
		if !more {
			break
		}
		switch {
		case strings.HasPrefix(line, "# Time:"):
			flush()
			when = sqlLogTime(strings.TrimPrefix(line, "# Time:"))
		case strings.HasPrefix(line, "# User@Host:"):
			flush()
			session = ""
			if _, id, found := strings.Cut(line, "Id:"); found {
				session = strings.TrimSpace(id)
			}
		case strings.HasPrefix(line, "# Query_time:"):
			inBody = true
			fields := strings.Fields(strings.TrimPrefix(line, "# Query_time:"))
			seconds = 0
			if len(fields) > 0 {
				seconds, _ = strconv.ParseFloat(fields[0], 64)
			}
		case !inBody && strings.HasPrefix(line, "# Thread_id:") && session == "":
			if fields := strings.Fields(strings.TrimPrefix(line, "# Thread_id:")); len(fields) > 0 {
				session = fields[0]
			}
		case inBody && strings.HasPrefix(line, "# administrator command:"):
			administrator = true
		case inBody:
			body.add(line)
		}
	}
	flush()
	return lines.err
}

// sqlGeneralEntry matches the first line of a general-log entry: an optional
// time, the connection id, the command, and its argument. The 5.x layout
// leaves the time out when it repeats the line before.
var sqlGeneralEntry = regexp.MustCompile(`^(?:(\d{4}-\d\d-\d\dT[0-9:.]+(?:Z|[+-]\d\d:?\d\d)?|\d{6} +\d{1,2}:\d\d:\d\d))?\t\s*(\d+) ([A-Za-z][A-Za-z ]*?)(?:\t(.*))?$`)

func readGeneralLog(source io.Reader, emit func(sqlLogStatement)) error {
	lines := newSQLLineReader(source)
	var body sqlEntryText
	var session, when, lastWhen string
	active := false
	flush := func() {
		if active && !body.empty() {
			emit(sqlLogStatement{text: body.text.String(), session: session, when: when, count: 1, oversize: body.over})
		}
		body.reset()
		active = false
	}
	for {
		line, more := lines.next()
		if !more {
			break
		}
		if match := sqlGeneralEntry.FindStringSubmatch(line); match != nil {
			flush()
			if match[1] != "" {
				lastWhen = sqlLogTime(match[1])
			}
			session, when = match[2], lastWhen
			active = match[3] == "Query" || match[3] == "Execute"
			if active {
				body.add(match[4])
			}
			continue
		}
		if active {
			body.add(line)
		}
	}
	flush()
	return lines.err
}

// sqlPostgresLine splits a log line at its severity: what the prefix holds
// before it, the severity, and the message.
var sqlPostgresLine = regexp.MustCompile(`^(.*?)\b(LOG|ERROR|FATAL|PANIC|WARNING|NOTICE|INFO|DEBUG[1-5]?|DETAIL|HINT|STATEMENT|CONTEXT|QUERY|LOCATION):  (.*)$`)

// sqlPostgresBracket finds a [pid] or a [session id] in a log line prefix.
var sqlPostgresBracket = regexp.MustCompile(`\[(\d+|[0-9a-f]+\.[0-9a-f]+)\]`)

// postgresStatementText returns the statement a LOG message carries, or "".
func postgresStatementText(message string) (string, bool) {
	switch {
	case strings.HasPrefix(message, "statement: "):
		return strings.TrimPrefix(message, "statement: "), true
	case strings.HasPrefix(message, "execute "):
		_, text, found := strings.Cut(message, ": ")
		return text, found
	case strings.HasPrefix(message, "duration: "):
		if _, text, found := strings.Cut(message, "  statement: "); found {
			return text, true
		}
		if _, rest, found := strings.Cut(message, "  execute "); found {
			_, text, found := strings.Cut(rest, ": ")
			return text, found
		}
	}
	return "", false
}

func readPostgresLog(source io.Reader, emit func(sqlLogStatement)) error {
	lines := newSQLLineReader(source)
	var body sqlEntryText
	var session, when string
	active := false
	flush := func() {
		if active {
			emit(sqlLogStatement{text: body.text.String(), session: session, when: when, count: 1, oversize: body.over})
		}
		body.reset()
		active = false
	}
	for {
		line, more := lines.next()
		if !more {
			break
		}
		if strings.HasPrefix(line, "\t") {
			if active {
				body.add(strings.TrimPrefix(line, "\t"))
			}
			continue
		}
		flush()
		match := sqlPostgresLine.FindStringSubmatch(line)
		if match == nil || match[2] != "LOG" {
			continue
		}
		text, isStatement := postgresStatementText(match[3])
		if !isStatement {
			continue
		}
		active = true
		body.add(text)
		session, when = "", sqlLogTime(match[1])
		if bracket := sqlPostgresBracket.FindStringSubmatch(match[1]); bracket != nil {
			session = bracket[1]
		}
	}
	flush()
	return lines.err
}

// csvColumn finds a column by name, ignoring case; -1 when it is missing.
func csvColumn(header []string, name string) int {
	for index, column := range header {
		if strings.EqualFold(strings.TrimSpace(column), name) {
			return index
		}
	}
	return -1
}

func readStatementsCSV(source io.Reader, emit func(sqlLogStatement)) error {
	reader := csv.NewReader(bufio.NewReaderSize(skipBOM(source), 256*1024))
	reader.FieldsPerRecord = -1
	reader.LazyQuotes = true
	header, err := reader.Read()
	if err != nil {
		return fmt.Errorf("read the CSV header: %w", err)
	}
	queryAt, callsAt := csvColumn(header, "query"), csvColumn(header, "calls")
	if queryAt < 0 || callsAt < 0 {
		return errors.New("the CSV has no query and calls columns")
	}
	for {
		record, err := reader.Read()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			var parseErr *csv.ParseError
			if errors.As(err, &parseErr) {
				continue
			}
			return fmt.Errorf("read the CSV: %w", err)
		}
		if queryAt >= len(record) || callsAt >= len(record) {
			continue
		}
		calls, err := strconv.ParseInt(strings.TrimSpace(record[callsAt]), 10, 64)
		if err != nil || calls <= 0 {
			continue
		}
		text := record[queryAt]
		emit(sqlLogStatement{text: text, count: calls, oversize: len(text) > sqlStatementCap})
	}
}

// skipBOM drops a UTF-8 byte order mark at the start of a stream.
func skipBOM(source io.Reader) io.Reader {
	buffered := bufio.NewReader(source)
	if head, _ := buffered.Peek(3); bytes.Equal(head, []byte{0xef, 0xbb, 0xbf}) {
		_, _ = buffered.Discard(3)
	}
	return buffered
}

// sqlDigestList finds the (...) and (?, ...) that the digest table writes for a list.
var sqlDigestList = regexp.MustCompile(`\(\s*(?:\?\s*,\s*)?\.\.\.\s*\)`)

// sqlDigestCut is the length at which the digest table has cut a statement
// (performance_schema_max_digest_length is 1024 by default).
const sqlDigestCut = 1024

// mysqlBatchUnescape undoes the escapes mysql -B writes in a value.
func mysqlBatchUnescape(value string) string {
	var out strings.Builder
	for at := 0; at < len(value); at++ {
		if value[at] != '\\' || at+1 >= len(value) {
			out.WriteByte(value[at])
			continue
		}
		at++
		switch value[at] {
		case 'n', 't', 'r':
			out.WriteByte(' ')
		default:
			out.WriteByte(value[at])
		}
	}
	return out.String()
}

func readDigestExport(source io.Reader, emit func(sqlLogStatement)) error {
	lines := newSQLLineReader(skipBOM(source))
	headerLine, more := lines.next()
	if !more {
		return errors.New("the digest export is empty")
	}
	header := strings.Split(headerLine, "\t")
	textAt, countAt := csvColumn(header, "DIGEST_TEXT"), csvColumn(header, "COUNT_STAR")
	if textAt < 0 || countAt < 0 {
		return errors.New("the digest export has no COUNT_STAR and DIGEST_TEXT columns")
	}
	for {
		line, more := lines.next()
		if !more {
			return lines.err
		}
		fields := strings.Split(line, "\t")
		if textAt >= len(fields) || countAt >= len(fields) || fields[textAt] == "NULL" {
			continue
		}
		count, err := strconv.ParseInt(strings.TrimSpace(fields[countAt]), 10, 64)
		if err != nil || count <= 0 {
			continue
		}
		text := mysqlBatchUnescape(fields[textAt])
		emit(sqlLogStatement{text: sqlDigestList.ReplaceAllString(text, "(?)"), count: count, cut: len(text) >= sqlDigestCut})
	}
}

var (
	sqlMySQLBinlog   = regexp.MustCompile(`(?m)^(?:#\d{6} +\d+:\d\d:\d\d server id \d+|BINLOG ')`)
	sqlCSVLogLine    = regexp.MustCompile(`^\d{4}-\d\d-\d\d \d\d:\d\d:\d\d(?:\.\d+)? [A-Za-z0-9+-]+,`)
	sqlGeneralHeader = regexp.MustCompile(`(?m)^Time +Id Command +Argument|^(?:\d{4}-\d\d-\d\dT\S+|\d{6} +\d+:\d\d:\d\d)?\t\s*\d+ (?:Query|Connect|Quit|Init DB|Execute|Prepare)(?:\t|$)`)
	sqlHeaderWord    = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_ ]*$`)
)

// planClassifySQLLog decides the format of a log from its first 64 KiB, or
// refuses with the command that captures a log this version reads.
func planClassifySQLLog(path string, head []byte) (sqlLogFormat, error) {
	text := string(head)
	first, _, _ := strings.Cut(strings.TrimPrefix(text, "\xef\xbb\xbf"), "\n")
	first = strings.TrimRight(first, "\r")
	switch {
	case bytes.HasPrefix(head, []byte{0x1f, 0x8b}):
		return "", refuse(path+": this version reads uncompressed query logs only",
			fmt.Sprintf("Run 'gunzip -k %s' and pass %s to --log", path, strings.TrimSuffix(path, ".gz")))
	case sqlMySQLBinlog.MatchString(text):
		return "", refuse(path+" is decoded binary log output, which records writes only, so the plan would see no reads",
			`Capture the general log instead: "SET GLOBAL general_log = ON;"`)
	case strings.Contains(text, "\n# Query_time:") || strings.HasPrefix(text, "# Query_time:") || strings.Contains(text, "# User@Host:"):
		return sqlLogSlow, nil
	case strings.HasPrefix(first, "{") && strings.Contains(first, `"error_severity"`):
		return "", planCSVLogRefusal(path, "jsonlog")
	case sqlCSVLogLine.MatchString(first):
		return "", planCSVLogRefusal(path, "csvlog")
	case sqlPostgresLine.MatchString(first) || strings.Contains(text, "LOG:  "):
		return sqlLogPostgres, nil
	case sqlGeneralHeader.MatchString(text):
		return sqlLogGeneral, nil
	case strings.Contains(first, "\t") && csvColumn(strings.Split(first, "\t"), "DIGEST_TEXT") >= 0:
		if csvColumn(strings.Split(first, "\t"), "COUNT_STAR") < 0 {
			return "", refuse(path+": a MySQL digest export needs the columns COUNT_STAR and DIGEST_TEXT", "Run: "+planDigestSQL)
		}
		return sqlLogDigest, nil
	case planLooksLikeCSVHeader(first):
		header := strings.Split(first, ",")
		if csvColumn(header, "query") < 0 || csvColumn(header, "calls") < 0 {
			return "", refuse(path+": a pg_stat_statements export needs the columns query and calls", "Run: "+planPGSSCopy)
		}
		return sqlLogStatements, nil
	}
	return "", refuse(path+": not a query log this version reads (MySQL slow, general or digest log, PostgreSQL text log, pg_stat_statements CSV)",
		`Capture one with "SET GLOBAL general_log = ON;" (MySQL) or "ALTER SYSTEM SET log_min_duration_statement = 0; SELECT pg_reload_conf();" (PostgreSQL)`)
}

// planLooksLikeCSVHeader reports a first line of two or more plain column names.
func planLooksLikeCSVHeader(line string) bool {
	columns := strings.Split(strings.TrimPrefix(line, "\xef\xbb\xbf"), ",")
	if len(columns) < 2 {
		return false
	}
	for _, column := range columns {
		if !sqlHeaderWord.MatchString(strings.Trim(strings.TrimSpace(column), `"`)) {
			return false
		}
	}
	return true
}

func planCSVLogRefusal(path, kind string) error {
	return refuse(fmt.Sprintf("%s is a PostgreSQL %s; this version reads the text log", path, kind),
		`Run "ALTER SYSTEM SET log_destination = 'stderr'; SELECT pg_reload_conf();", or export pg_stat_statements: `+planPGSSCopy)
}

// planReadSQLLogs reads the log files into one workload: it checks each file's
// format, reads them in order, and refuses a log that holds no statement or
// none that names a table of the schema.
func planReadSQLLogs(paths []string, index *sqlSchemaIndex, schemaPath string) (*sqlWorkload, error) {
	formats := make([]sqlLogFormat, len(paths))
	for position, path := range paths {
		head, err := planReadSQLHead(path)
		if err != nil {
			return nil, err
		}
		format, err := planClassifySQLLog(path, head)
		if err != nil {
			return nil, err
		}
		if position > 0 && format != formats[0] {
			return nil, refuse(fmt.Sprintf("%s is a %s, but %s is a %s", path, format, paths[0], formats[0]),
				"Pass rotated files of one log together, and run the other formats as separate plans")
		}
		formats[position] = format
	}
	workload := newSQLWorkload(index)
	workload.format = formats[0]
	for _, path := range paths {
		if err := workload.readFile(path, formats[0]); err != nil {
			return nil, err
		}
	}
	if err := workload.refuseIfEmpty(paths[0], schemaPath); err != nil {
		return nil, err
	}
	return workload, nil
}

func (w *sqlWorkload) readFile(path string, format sqlLogFormat) error {
	file, err := os.Open(path)
	if err != nil {
		return refuse(fmt.Sprintf("cannot open %s: %v", path, describeFSError(err)), "Check the path")
	}
	defer closeQuietly(file)
	facts, err := readSQLLog(file, format, w.add)
	if err != nil {
		return fmt.Errorf("read the log %s: %w", path, err)
	}
	w.facts.statements += facts.statements
	w.facts.sessions = w.facts.sessions || facts.sessions
	if facts.hasFastest && (!w.facts.hasFastest || facts.fastestSeconds < w.facts.fastestSeconds) {
		w.facts.fastestSeconds, w.facts.hasFastest = facts.fastestSeconds, true
	}
	return nil
}

// refuseIfEmpty is R6, R7 and R12: a log with no statement, and a log whose
// statements are about some other database.
func (w *sqlWorkload) refuseIfEmpty(path, schemaPath string) error {
	if w.facts.statements == 0 {
		switch w.format {
		case sqlLogSlow:
			return refuse(path+" is a MySQL slow log with no statements: it records only queries slower than long_query_time",
				`Run "SET GLOBAL long_query_time = 0;", reconnect the application (open sessions keep the old value), capture, then set it back`)
		case sqlLogPostgres:
			return refuse(path+" is a PostgreSQL log with no statements",
				`Run "ALTER SYSTEM SET log_min_duration_statement = 0; SELECT pg_reload_conf();", capture, then "ALTER SYSTEM RESET log_min_duration_statement; SELECT pg_reload_conf();"`)
		}
	}
	if w.facts.statements == 0 {
		switch w.format {
		case sqlLogStatements:
			return refuse(path+" is a pg_stat_statements export with no rows", "Export it again after the application has run: "+planPGSSCopy)
		case sqlLogDigest:
			return refuse(path+" is a MySQL digest export with no rows", "Export it again after the application has run: "+planDigestSQL)
		}
		return refuse(path+" is a MySQL general log with no statements: it records only what runs while general_log is ON",
			`Run "SET GLOBAL general_log = ON;", exercise the application, capture, then "SET GLOBAL general_log = OFF;"`)
	}
	if w.tableHits == 0 && w.unreadable > 0 && w.unreadable == w.statements {
		return refuse(fmt.Sprintf("%s: its %d statements are too large (over 1 MiB) or too deeply nested to read, so none could be matched to a table of %s", path, w.statements, schemaPath),
			"Capture a log of the application's own statements, which are shorter")
	}
	if w.tableHits == 0 {
		return refuse(fmt.Sprintf("%s: none of its %d statements names a table of %s", path, w.statements, schemaPath),
			"Check that the log and the schema come from the same database")
	}
	return nil
}
