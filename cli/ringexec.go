package cli

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"
	"github.com/hoarddb/hoarddb-bson/bson/primitive"

	"github.com/hoarddb/hoarddb-go/hoarddbwire/trust"
	"github.com/hoarddb/hoarddb-go/ring"
	ringwire "github.com/hoarddb/hoarddb-wire"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// RingSession runs ring statements against a RingAPI. It holds the database
// 'use' selected, nothing else: every effect is
// one request to the server.
type RingSession struct {
	api      RingAPI
	selected string
	mintID   func() (string, error)
	// pretty, extJSON and noPager are the output settings 'set' changes and the
	// -pretty, -extjson and -no-pager flags start with, as in v1.0.
	pretty, extJSON, noPager bool
	continueOnError          bool
	theme                    *Theme
	// script reads the next line of a piped run, where a new password follows its statement; nil at a terminal.
	script func() (string, error)
	// newPassword is where a user statement takes a new password from besides the script;
	// promptPassword asks for one at the terminal, twice, with no echo.
	newPassword    ringPasswordSource
	promptPassword func() (string, error)
	// tookPassword is set by a statement that read a new password, for the line after it.
	tookPassword bool
	input        io.Reader
	interactive  bool
	// address and user are the connection's own facts, shown in the banner; clock is time.Now except in tests.
	address, user string
	clock         func() time.Time
	// warnings is where the deprecation line of a statement goes (stderr in the CLI); nil prints none.
	warnings io.Writer
	// secrets collects each new password the moment it is read, so the run's stderr and slog
	// redact it before any later output; nil outside a one-shot run.
	secrets *secretSet
	// jsonMode is set by a --json run: a get of an absent key answers {"found": false}, not an error.
	jsonMode bool
}

// RingOption sets up a session at construction.
type RingOption func(*RingSession)

// WithRingPretty starts the session with documents printed on several lines (-pretty).
func WithRingPretty(on bool) RingOption { return func(s *RingSession) { s.pretty = on } }

// WithRingExtJSON starts the session printing documents as Extended JSON (-extjson).
func WithRingExtJSON(on bool) RingOption { return func(s *RingSession) { s.extJSON = on } }

// WithRingNoPager starts the session with paging off (-no-pager).
func WithRingNoPager() RingOption { return func(s *RingSession) { s.noPager = true } }

// WithRingContinueOnError keeps a piped run going after a failed statement.
func WithRingContinueOnError(on bool) RingOption {
	return func(s *RingSession) { s.continueOnError = on }
}

// WithRingTheme gives the session the prompt theme and error label of v1.0.
func WithRingTheme(theme *Theme) RingOption { return func(s *RingSession) { s.theme = theme } }

// WithRingWarnings names the writer that gets the one-line warning when a statement the deprecation table
// lists is used. The statement still runs, and the line never enters its result.
func WithRingWarnings(warnings io.Writer) RingOption {
	return func(s *RingSession) { s.warnings = warnings }
}

// WithRingSecrets gives the session the run's secret set; every new password it reads is added to it.
func WithRingSecrets(secrets *secretSet) RingOption {
	return func(s *RingSession) { s.secrets = secrets }
}

// WithRingInput names the terminal input the pager takes its keys from.
func WithRingInput(input io.Reader) RingOption { return func(s *RingSession) { s.input = input } }

// NewRingSession returns a session on api with no database selected. Without
// WithRingTheme the prompt is the plain one, so tests do not depend on a home directory.
func NewRingSession(api RingAPI, options ...RingOption) *RingSession {
	s := &RingSession{api: api, mintID: ringMintID, theme: resolveTheme("plain", false), promptPassword: ringPromptPassword,
		newPassword: ringPasswordSource{warnings: io.Discard}}
	for _, option := range options {
		option(s)
	}
	return s
}

// Selected is the database 'use' chose, or empty.
func (s *RingSession) Selected() string { return s.selected }

// ringMintID makes a document id for an insert that has none: a random UUID
// (version 4) in text, so two clients never collide and the id sorts nowhere
// in particular (the client mints, the server only checks).
func ringMintID() (string, error) {
	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", fmt.Errorf("making a document id: reading random bytes: %w. Give the insert an id yourself: db.<bucket>.insert({_id_: \"<id>\", …})", err)
	}
	raw[6] = raw[6]&0x0f | 0x40
	raw[8] = raw[8]&0x3f | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", raw[0:4], raw[4:6], raw[6:8], raw[8:10], raw[10:]), nil
}

// Execute parses and runs one statement. A failure is a *RingError carrying
// the text and the exit status; 'exit' and 'quit' return ErrExit.
func (s *RingSession) Execute(ctx context.Context, line string) (RingOutput, error) {
	switch strings.ToLower(strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(line), ";"))) {
	case "exit", "quit":
		return RingOutput{}, ErrExit
	}
	afterPassword := s.tookPassword
	s.tookPassword = false
	statement, err := Parse(line, s.selected)
	if err != nil {
		if afterPassword && s.script != nil {
			return RingOutput{}, s.strayPasswordLine()
		}
		return RingOutput{}, ringParseFailure(line, err)
	}
	s.warnIfDeprecated(statement)
	out, err := s.run(ctx, statement)
	if err != nil {
		if errors.Is(err, errSessionEnded) {
			return out, err
		}
		return out, ringFailure(err)
	}
	return out, nil
}

// ringParseFailure renders a refused statement. A line the legacy engine
// would have taken gets the sentence that says where it went.
func ringParseFailure(line string, err error) *RingError {
	message := err.Error()
	if _, legacy := ParseCommand(line); legacy == nil && !ringStartsStatement(line) {
		message += " (the CLI does not run this; 'help' lists the statements it runs)"
	}
	return &RingError{Code: "PARSE_ERROR", Message: message, Exit: ExitRefused, Err: err}
}

// ringStartsStatement reports whether the line's first word begins a ring statement.
func ringStartsStatement(line string) bool {
	first := strings.ToLower(strings.TrimRight(strings.Fields(line + " x")[0], ".["))
	if cut := strings.IndexAny(first, ".["); cut >= 0 {
		first = first[:cut]
	}
	// db.<bucket>... is spelled in both engines, so a refused db line may be a
	// legacy spelling and still gets the hint; every other shared word is a
	// ring statement the user mistyped.
	for _, form := range ringForms {
		if form.Pattern[0].text == first && first != "db" {
			return true
		}
	}
	return false
}

// ringFailure turns any error of a statement into a *RingError: a server
// refusal keeps its code, text and its exit status; a lost connection or a
// timeout is ExitUnavailable (the outcome is unknown); everything else the
// client refused before sending is ExitRefused.
func ringFailure(err error) *RingError {
	var failed *RingError
	if errors.As(err, &failed) {
		return failed
	}
	if refusal, isRefusal := ringRefusalOf(err); isRefusal {
		return &RingError{Code: refusal.Code.String(), Message: refusal.Message, Exit: refusal.Code.Exit(), Err: err}
	}
	var mismatch *trust.MismatchError
	if errors.As(err, &mismatch) {
		return &RingError{Message: pinMismatchText(mismatch, ""), Exit: ExitConnect, Err: err}
	}
	message := driverAdviceText(err.Error())
	var network net.Error
	if ringFrameUnknown(err) {
		// The driver declares this frame's outcome unknown: it was written and never confirmed,
		// so it may have been applied, and 8 tells a script not to resend it blindly. The
		// sentence to read the document back is added by the predicate, never by the words: an
		// error that merely says "may or may not have applied it" is a refusal.
		if !strings.Contains(message, unknownWriteReadBack) {
			message = strings.TrimSuffix(message, ".") + ". " + unknownWriteReadBack
		}
		return &RingError{Message: message, Exit: ExitUnavailable, Err: err}
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, io.EOF) ||
		errors.Is(err, io.ErrUnexpectedEOF) || errors.As(err, &network) {
		return &RingError{Message: message, Exit: ExitUnavailable, Err: err}
	}
	return &RingError{Message: message, Exit: ExitRefused, Err: err}
}

// refusal builds a local refusal that names the fix.
func ringRefusal(code, format string, args ...any) *RingError {
	return &RingError{Code: code, Message: fmt.Sprintf(format, args...), Exit: ExitRefused}
}

func (s *RingSession) run(ctx context.Context, st Statement) (RingOutput, error) {
	switch st.Verb {
	case "create database":
		return s.createDatabase(ctx, st)
	case "create bucket":
		return s.createBucket(ctx, st)
	case "alter database":
		return s.alterDatabase(ctx, st)
	case "alter bucket":
		return s.alterBucket(ctx, st)
	case "drop bucket":
		return s.dropBucket(ctx, st)
	case "describe bucket":
		return s.describeBucket(ctx, st)
	case "show buckets":
		return s.showBuckets(ctx, st)
	case "use":
		return s.use(ctx, st)
	case "help":
		return ringHelp(st)
	case "set":
		return s.set(st)
	case "show databases":
		return s.showDatabases(ctx, st)
	case "show banner":
		return s.showBanner(ctx)
	case "nodes":
		return s.nodes(ctx)
	case "status":
		return s.clusterStatus(ctx)
	case "describe database":
		return s.describeDatabase(ctx, st)
	case "status upgrade":
		return s.statusUpgrade(ctx)
	case "finalize to":
		return s.finalize(ctx, st)
	case "status seeding":
		return s.statusSeeding(ctx, st)
	case "seeding retry", "seeding forget":
		return s.seedingAction(ctx, st)
	case "join", "promote":
		return s.membership(ctx, st)
	case "replace-node":
		return s.replaceNode(ctx, st)
	case "create user", "alter user", "alter user roles", "drop user", "grant role", "revoke role", "show users", "user list", "user describe":
		return s.userStatement(ctx, st)
	case "get", "insert", "upsert", "update", "delete", "list", "count", "field":
		return s.keyed(ctx, st)
	case "alter cluster":
		return RingOutput{}, ringRefusal("", "alter cluster is not available in this shell yet: the server takes it, and the shell sends it once its Go client does. Nothing was sent. "+
			"Until then one read can ask a ready copy to answer: 'db.<bucket>[\"<id>\"].get({local: true})'")
	}
	return RingOutput{}, ringRefusal("", "%s is not available yet: the ring wire carries create database, create bucket, "+
		"the show and describe statements for databases and buckets, the document and store statements, the user and role statements and the seeding statements, and has no request for it. Run 'help' to list what runs",
		st.Verb)
}

// membership runs join and promote: the server's own line is the output, because it alone knows
// whether the node voted, was refused a slot or was already a member.
func (s *RingSession) membership(ctx context.Context, st Statement) (RingOutput, error) {
	var outcome ring.MembershipResult
	var err error
	if st.Verb == "join" {
		outcome, err = s.api.Join(ctx, ringText(st, "node"), ringText(st, "addr"), ringText(st, "key_id"), false)
	} else {
		outcome, err = s.api.Promote(ctx, ringText(st, "node"))
	}
	if err != nil {
		return RingOutput{}, err
	}
	return ringLines(outcome.Result), nil
}

// replaceNode runs replace-node (BUG-0870). This release gives a node its own identity back at its
// own address, so --with must name the node itself; anything else is refused here, before a
// request the server could only refuse.
func (s *RingSession) replaceNode(ctx context.Context, st Statement) (RingOutput, error) {
	node, with, addr := ringText(st, "node"), ringText(st, "with"), ringText(st, "addr")
	if with != node {
		return RingOutput{}, ringRefusal("INVALID_ARGUMENT", "%s", strings.NewReplacer("<node>", node, "<with>", with, "<addr>", addr).Replace(
			"replace-node gives <node> its own identity back, so --with names <node> too: this release does not move an identity to another node id, and <with> is not <node>. Nothing was sent. "+
				"Start <node> again on an empty ring directory and run 'replace-node <node> --with <node>@<addr>'"))
	}
	_, acceptLoss := st.Arg("accept_loss")
	outcome, err := s.api.ReplaceNode(ctx, node, addr, ringText(st, "key_id"), acceptLoss)
	if err != nil {
		return RingOutput{}, err
	}
	return ringLines(outcome.Result), nil
}

func ringText(st Statement, name string) string {
	arg, _ := st.Arg(name)
	return arg.Text
}

func ringLines(lines ...string) RingOutput { return RingOutput{Lines: lines} }

func ringHelp(st Statement) (RingOutput, error) {
	var text string
	if topic, ok := st.Arg("topic"); ok {
		found, err := HelpFor(topic.Text)
		if err != nil {
			return RingOutput{}, ringRefusal("", "%s", err.Error())
		}
		text = found
	} else {
		text = Help()
	}
	return RingOutput{Lines: strings.Split(strings.TrimRight(text, "\n"), "\n")}, nil
}

// ringCopiesOutOfRange names the range a replication factor must fall in. The wire carries it as
// an int32, so a larger number must be refused rather than narrowed to another copy count.
func ringCopiesOutOfRange(text string) string {
	return fmt.Sprintf("replication_factor %s is out of range: write a whole number from 1 to %d", text, math.MaxInt32)
}

func (s *RingSession) createDatabase(ctx context.Context, st Statement) (RingOutput, error) {
	name := ringText(st, "database")
	var factor int32
	rfArg, explicit := st.Arg("rf")
	if explicit {
		// An explicit 0 is refused too: the wire reads 0 as "omit", so it would take the server default.
		if rfArg.Int < 1 || rfArg.Int > math.MaxInt32 {
			return RingOutput{}, ringRefusal("INVALID_ARGUMENT", "%s", ringCopiesOutOfRange(strconv.FormatInt(rfArg.Int, 10)))
		}
		factor = int32(rfArg.Int)
	}
	if ringText(st, "durability") == cluster.DurabilityWordBuffered {
		return s.createBufferedDatabase(ctx, name, factor, ringText(st, "storage"))
	}
	info, err := s.api.CreateDatabaseWithStorage(ctx, name, factor, ringText(st, "storage"))
	if err != nil {
		return RingOutput{}, err
	}
	created := fmt.Sprintf("OK  created database %s (replication factor %d)", name, info.RF)
	switch {
	case info.Storage == "memory":
		// The one line a developer reads must say what the word costs: the documents are lost on restart.
		created = fmt.Sprintf("OK  created database %s (replication factor %d, storage memory; the data is lost on restart, the buckets stay)", name, info.RF)
	case !explicit:
		created = fmt.Sprintf("OK  created database %s (replication factor %d, this node's default)", name, info.RF)
	}
	return RingOutput{Lines: []string{
		created,
		"Next: use " + name,
		"Then: create bucket <name> { Name string, Purchases fifoStore }   (declare every field)"}, Result: createdDatabaseResult(name, info)}, nil
}

// createdDatabaseResult is the --json result of create database: storage is left out when the server did not say.
func createdDatabaseResult(name string, info ring.DatabaseInfo) map[string]any {
	result := map[string]any{"database": name, "id": fmt.Sprintf("%016x", info.ID), "replication_factor": info.RF, "durability": databaseDurability(info.Durability)}
	if info.Storage != "" {
		result["storage"] = info.Storage
	}
	return result
}

// createBufferedDatabase creates a database that answers a write before its fsync and says what that
// costs and which statement ends it, because a developer who reads only the first line should still
// learn that a crash can lose the last second of writes.
func (s *RingSession) createBufferedDatabase(ctx context.Context, name string, factor int32, storage string) (RingOutput, error) {
	info, err := s.api.CreateDatabaseBuffered(ctx, name, factor, storage)
	if err != nil {
		return RingOutput{}, err
	}
	lines := []string{fmt.Sprintf("OK  created database %s (replication factor %d, durability: %s)", name, info.RF, info.Durability)}
	if info.Durability == cluster.DurabilityWordBuffered {
		lines = append(lines, fmt.Sprintf("Writes are answered before they reach disk: a crash can lose up to about 1 s of them. When the load is done run 'alter database %s { durability: durable }'", name))
	}
	return RingOutput{Lines: append(lines,
		"Next: use "+name,
		"Then: create bucket <name> { Name string, Purchases fifoStore }   (declare every field)"), Result: createdDatabaseResult(name, info)}, nil
}

// alterDatabaseDurable makes a buffered database durable. Making a durable database buffered is
// refused here, because no alter sends it, and an alter that sets a factor as well is refused, because
// one alter changes one of the two.
func (s *RingSession) alterDatabaseDurable(ctx context.Context, database string, st Statement) (RingOutput, error) {
	if _, factor := st.Arg("rf"); factor {
		return RingOutput{}, ringRefusal("INVALID_ARGUMENT", `Database "%s": this alter sets both replication_factor and durability, and one alter changes one of them. `+
			`Nothing was changed. Run 'alter database %s { durability: durable }' first, then 'alter database %s { replication_factor: <n> }'`, database, database, database)
	}
	if ringText(st, "durability") == cluster.DurabilityWordBuffered {
		return RingOutput{}, ringRefusal("INVALID_ARGUMENT", `Database "%s" keeps every acknowledged write durable, and making it buffered is not supported in this release. `+
			`Nothing was changed. Create a new database with 'create database <name> { replication_factor: 1, durability: buffered }' and load it with the restore or ingest command's --buffered flag`, database)
	}
	synced, err := s.api.AlterDatabaseDurable(ctx, database)
	if err != nil {
		return RingOutput{}, err
	}
	return RingOutput{Lines: []string{fmt.Sprintf("OK  database %s is durable: writes answered while it was buffered are on disk on %d nodes, and every later write is on disk before it is answered",
		database, synced.SyncedNodes)}, Result: map[string]any{"database": database, "durability": "durable", "synced_nodes": synced.SyncedNodes}}, nil
}

// alterDatabase raises a database's replication factor and prints what followed: the OK line with
// the factor before it, then how much copying is left and where to follow it. A storage member is
// refused first, because a database keeps the store it was created with; a factor outside the
// wire's int32 is refused before the request, as create database refuses it; a lower factor is the
// server's own refusal, which names the fix, so it is passed on unchanged.
func (s *RingSession) alterDatabase(ctx context.Context, st Statement) (RingOutput, error) {
	database := ringText(st, "database")
	if _, storage := st.Arg("storage"); storage {
		return RingOutput{}, ringRefusal("", "%s", alterStorageRefusal(database))
	}
	if _, durability := st.Arg("durability"); durability {
		return s.alterDatabaseDurable(ctx, database, st)
	}
	// The grammar requires the braces and refuses them empty, so a statement that reaches here names
	// a factor; a 0 would read as "omit" on the wire and take the server's default instead.
	rfArg, _ := st.Arg("rf")
	if rfArg.Int < 1 || rfArg.Int > math.MaxInt32 {
		return RingOutput{}, ringRefusal("INVALID_ARGUMENT", "%s", ringCopiesOutOfRange(strconv.FormatInt(rfArg.Int, 10)))
	}
	altered, err := s.api.AlterDatabase(ctx, database, int32(rfArg.Int))
	if err != nil {
		return RingOutput{}, err
	}
	result := map[string]any{"database": database, "replication_factor": altered.RF, "was_replication_factor": altered.WasRF, "changed": altered.RF != altered.WasRF}
	if altered.CopiesTotal > 0 {
		result["copies_ready"], result["copies_total"] = altered.CopiesReady, altered.CopiesTotal
	}
	if altered.RF == altered.WasRF {
		return RingOutput{Lines: []string{fmt.Sprintf("OK  database %s already has replication_factor %d", database, altered.RF)}, Result: result}, nil
	}
	lines := []string{fmt.Sprintf("OK  altered database %s: replication_factor %d (was %d)", database, altered.RF, altered.WasRF)}
	if altered.CopiesTotal > 0 {
		lines = append(lines, fmt.Sprintf("Copying in the background: %d of %d slot copies ready. Run 'describe database %s' to follow it.",
			altered.CopiesReady, altered.CopiesTotal, database))
	} else {
		lines = append(lines, fmt.Sprintf("Copying in the background. Run 'describe database %s' to follow it.", database))
	}
	return RingOutput{Lines: lines, Result: result}, nil
}

// alterStorageRefusal names the fix for a storage member of alter database: a database keeps the store
// it was created with, so the fix is a new database and the data moved by hand.
func alterStorageRefusal(database string) string {
	return fmt.Sprintf(`storage of database "%s" cannot be changed: its data lives in a different store. `+
		`Create a new database with 'create database <name> { storage: disk }', then move the data with dump and restore`, database)
}

func ringFieldList(fields []ring.FieldInfo) (text string, count int) {
	parts := make([]string, 0, len(fields))
	for _, field := range fields {
		if field.Name != "_id_" {
			part := field.Name + " " + field.Type
			if field.Of != "" {
				part += " of " + field.Of
			}
			parts = append(parts, part)
		}
	}
	if len(parts) == 0 {
		return "(none)", 0
	}
	return strings.Join(parts, ", "), len(parts)
}

// ringUnbuiltRefusal is the refusal of an index: the grammar parses it so a statement can be
// read back, but the ring wire does not carry it, and a statement that printed OK while dropping
// it would leave a bucket the developer did not ask for.
func ringUnbuiltRefusal(outcome, clause string) *RingError {
	return ringRefusal("INVALID_ARGUMENT", "Indexes are parsed but not built in this build; nothing was %s. "+
		"%s without the index entry", outcome, clause)
}

func (s *RingSession) createBucket(ctx context.Context, st Statement) (RingOutput, error) {
	fieldsArg, _ := st.Arg("fields")
	if len(fieldsArg.Indexes) > 0 {
		return RingOutput{}, ringUnbuiltRefusal("created", "Create the bucket")
	}
	declared := make([]ring.FieldDecl, len(fieldsArg.Fields))
	for i, field := range fieldsArg.Fields {
		declared[i] = ring.FieldDecl{Name: field.Name, Type: field.Type, ExpirePath: field.ExpirePath, Of: field.Of}
		for _, aggregate := range field.Aggregates {
			declared[i].Aggregates = append(declared[i].Aggregates, ring.AggregateDecl{Kind: aggregate.Kind, Field: aggregate.Field, By: aggregate.By})
		}
	}
	database, name := ringText(st, "database"), ringText(st, "bucket")
	info, err := s.api.CreateBucketExpiring(ctx, database, name, fieldsArg.ExpireField, declared)
	if err != nil {
		return RingOutput{}, err
	}
	text, count := ringFieldList(info.Fields)
	return RingOutput{Lines: []string{fmt.Sprintf("OK  created bucket %s.%s (%d fields)", database, name, count), "Fields: " + text}, Result: bucketResult(withBucketName(info, database, name))}, nil
}

// alterBucket adds and drops the fields the statement names and prints what changed. It reads
// the declaration first, for two reasons: a name to drop that the bucket does not declare is
// almost always a typo, and the server (which treats it as already dropped, so that a repeated
// alter finishes) would say nothing; and the lines below are the difference between the table
// before and the table after.
func (s *RingSession) alterBucket(ctx context.Context, st Statement) (RingOutput, error) {
	changes, _ := st.Arg("changes")
	if len(changes.Indexes) > 0 || len(changes.DropIndexes) > 0 {
		return RingOutput{}, ringUnbuiltRefusal("changed", "Alter the bucket")
	}
	database, name := ringText(st, "database"), ringText(st, "bucket")
	before, err := s.api.DescribeBucket(ctx, database, name)
	if err != nil {
		return RingOutput{}, err
	}
	change := ring.AlterChange{SetExpire: changes.ExpireField, DropExpire: changes.DropExpire}
	hasAdd := slices.ContainsFunc(changes.Changes, func(edit FieldChange) bool { return edit.Add })
	for _, edit := range changes.Changes {
		if edit.Add {
			change.Add = append(change.Add, ring.FieldDecl{Name: edit.Name, Type: edit.Type})
			continue
		}
		// Only a statement that drops and adds nothing is checked for a typo: one that also adds
		// may be the repeat of an alter that finished, which the server answers as a no-op.
		if !hasAdd && !slices.ContainsFunc(before.Fields, func(field ring.FieldInfo) bool { return field.Name == edit.Name }) {
			text, _ := ringFieldList(before.Fields)
			return RingOutput{}, ringRefusal("INVALID_ARGUMENT", "field %q is not declared in %s.%s, so there is nothing to drop (declared: %s). Nothing was changed. "+
				"Run 'describe bucket %s in %s' to see the fields; if an earlier drop of %s finished, it is already gone",
				edit.Name, database, name, text, name, database, edit.Name)
		}
		change.Drop = append(change.Drop, edit.Name)
	}
	after, err := s.api.AlterBucket(ctx, database, name, change)
	if err != nil {
		return RingOutput{}, err
	}
	var added, dropped []string
	addedNames, droppedNames := []any{}, []any{}
	for _, field := range after.Fields {
		if !slices.ContainsFunc(before.Fields, func(old ring.FieldInfo) bool { return old.ID == field.ID }) {
			addedNames = append(addedNames, field.Name)
			added = append(added, terminalSafe(field.Name)+" "+terminalSafe(field.Type))
		}
	}
	for _, field := range before.Fields {
		if !slices.ContainsFunc(after.Fields, func(now ring.FieldInfo) bool { return now.ID == field.ID }) {
			droppedNames = append(droppedNames, field.Name)
			dropped = append(dropped, terminalSafe(field.Name))
		}
	}
	_, count := ringFieldList(after.Fields)
	result := bucketResult(withBucketName(after, database, name))
	result["added"], result["dropped"] = addedNames, droppedNames
	expiryChanged := after.ExpireField != before.ExpireField
	result["changed"] = len(added) > 0 || len(dropped) > 0 || expiryChanged
	if len(added) == 0 && len(dropped) == 0 && !expiryChanged {
		return RingOutput{Lines: []string{fmt.Sprintf("OK  bucket %s.%s already has these fields (%d fields), so nothing changed", database, name, count)}, Result: result}, nil
	}
	if len(added) == 0 && len(dropped) == 0 {
		if after.ExpireField == "" {
			return RingOutput{Lines: []string{fmt.Sprintf("OK  altered bucket %s.%s: expiry removed", database, name)}, Result: result}, nil
		}
		return RingOutput{Lines: []string{fmt.Sprintf("OK  altered bucket %s.%s: expires at %s", database, name, terminalSafe(after.ExpireField))}, Result: result}, nil
	}
	lines := []string{fmt.Sprintf("OK  altered bucket %s.%s (%d fields)", database, name, count)}
	if len(added) > 0 {
		lines = append(lines, "Added: "+strings.Join(added, ", "))
	}
	if len(dropped) > 0 {
		lines = append(lines, "Dropped: "+strings.Join(dropped, ", ")+" (its values are deleted in the background)")
	}
	return RingOutput{Lines: lines, Result: result}, nil
}

// dropBucket starts the drop of a bucket and its documents and prints that it is dropping: the
// node deletes the documents in the background and the name is free when that is done. It asks nothing first, as the drop bucket of v1.0
// does not: no prompt, no --yes, the same for a terminal and a pipe. The server refuses a bucket
// that is not there with the commands to list or create it, and a drop cut short is finished by
// running the same statement again. The name the statement carries is sent as the confirmation the
// server requires, so a typed statement and a piped one confirm alike.
func (s *RingSession) dropBucket(ctx context.Context, st Statement) (RingOutput, error) {
	database, name := ringText(st, "database"), ringText(st, "bucket")
	if err := s.api.DropBucket(ctx, database, name, name); err != nil {
		return RingOutput{}, err
	}
	return RingOutput{Lines: []string{fmt.Sprintf("OK  dropping bucket %s.%s; its documents are deleted in the background", terminalSafe(database), terminalSafe(name))},
		Result: map[string]any{"database": database, "bucket": name, "state": "dropping"}}, nil
}

func (s *RingSession) describeBucket(ctx context.Context, st Statement) (RingOutput, error) {
	database, name := ringText(st, "database"), ringText(st, "bucket")
	info, err := s.api.DescribeBucket(ctx, database, name)
	if err != nil {
		return RingOutput{}, err
	}
	rows := []fact{{"Id", fmt.Sprintf("%016x", info.ID)}, {"State", info.State}, {"Declaration version", fmt.Sprint(info.DeclVersion)}}
	lines := []string{fmt.Sprintf("BUCKET %s.%s", terminalSafe(database), terminalSafe(name)), "---"}
	declared := make([]ring.FieldInfo, 0, len(info.Fields))
	for _, field := range info.Fields {
		if field.Name != "_id_" {
			declared = append(declared, field)
		}
	}
	if len(declared) == 0 {
		rows = append(rows, fact{"Fields", "(none)"})
	} else {
		rows = append(rows, fact{"Fields", "(in declaration order)"})
	}
	lines = append(lines, strings.Split(strings.TrimRight(formatFacts(rows), "\n"), "\n")...)
	width := 12
	for _, field := range declared {
		width = max(width, len(terminalSafe(field.Name)))
	}
	for _, field := range declared {
		line := fmt.Sprintf("  %-*s %s", width, terminalSafe(field.Name), terminalSafe(field.Type))
		if clause := ringAggregateClause(info.Aggregates, field.Name); clause != "" {
			line += " " + clause
		}
		lines = append(lines, line)
	}
	lines = append(lines, ringExpireLines(info, declared)...)
	return RingOutput{Lines: lines, Result: bucketResult(withBucketName(info, database, name))}, nil
}

// ringExpireLines is the Expires block of describe bucket: the datetime field the bucket expires its
// documents at, then each queue field with the element path it expires at. Nothing when the bucket
// declares no expiry. The last line counts what is past its time and not yet removed.
func ringExpireLines(described ring.BucketInfo, declared []ring.FieldInfo) []string {
	if described.ExpireField == "" && len(described.ExpireStores) == 0 {
		return nil
	}
	var lines []string
	if described.ExpireField != "" {
		lines = append(lines, "Expires:             at "+terminalSafe(described.ExpireField))
	} else {
		lines = append(lines, "Expires:             (queue elements only)")
	}
	for _, store := range described.ExpireStores {
		typeWord := ""
		for _, field := range declared {
			if field.Name == store.Field {
				typeWord = field.Type
			}
		}
		lines = append(lines, fmt.Sprintf("  %-12s %-11s expire at %q", terminalSafe(store.Field), terminalSafe(typeWord), store.Path))
	}
	pending := strconv.FormatInt(described.ExpirePending, 10)
	if described.ExpirePendingMore {
		pending += "+"
	}
	return append(lines, "Past their time:     "+pending+" (hidden from reads, removed on the next retention tick)")
}

// ringAggregateClause renders the with (...) clause of one store field the way the create
// grammar writes it, so a describe line parses back; "" when the field keeps none.
func ringAggregateClause(aggregates []ring.AggregateInfo, store string) string {
	var parts []string
	for _, aggregate := range aggregates {
		if aggregate.Store != store {
			continue
		}
		text := ringAggregateText(AggregateDecl{Kind: aggregate.Kind, Field: aggregate.Field, By: aggregate.By})
		if aggregate.State == "building" {
			text += " (building)"
		}
		parts = append(parts, text)
	}
	if len(parts) == 0 {
		return ""
	}
	return "with (" + strings.Join(parts, ", ") + ")"
}

func (s *RingSession) showBuckets(ctx context.Context, st Statement) (RingOutput, error) {
	database := ringText(st, "database")
	page, limit, hasLimit, err := ringPageOf(st)
	if err != nil {
		return RingOutput{}, err
	}
	listed, err := s.api.ShowBuckets(ctx, database, page)
	if err != nil {
		return RingOutput{}, err
	}
	lines := []string{fmt.Sprintf("BUCKETS in %s", terminalSafe(database)), "---"}
	rows := make([]map[string]any, 0, len(listed.Buckets))
	for _, bucket := range listed.Buckets {
		rows = append(rows, map[string]any{"name": bucket.Name, "id": fmt.Sprintf("%016x", bucket.ID), "state": bucket.State})
	}
	result := pageResult(map[string]any{"database": database, "buckets": rows}, listed.More, listed.Cursor)
	if len(listed.Buckets) == 0 && !listed.More && len(page.Cursor) == 0 {
		lines = append(lines, fmt.Sprintf("(no buckets yet — create one with 'create bucket <name> in %s { Name string }')", terminalSafe(database)))
		return RingOutput{Lines: lines, Result: result}, nil
	}
	width := len("NAME")
	for _, bucket := range listed.Buckets {
		width = max(width, len(terminalSafe(bucket.Name)))
	}
	lines = append(lines, fmt.Sprintf("%-*s  %-16s  %s", width, "NAME", "ID", "STATE"))
	for _, bucket := range listed.Buckets {
		lines = append(lines, fmt.Sprintf("%-*s  %016x  %s", width, terminalSafe(bucket.Name), bucket.ID, bucket.State))
	}
	if listed.More {
		lines = append(lines, ringMoreHint("show buckets in "+database, limit, hasLimit, listed.Cursor))
	}
	return RingOutput{Lines: lines, Result: result}, nil
}

// ringOwnerDown reports whether err is the server's OWNER_DOWN refusal. For use it
// is an answer, not a failure: the server resolves the database (existence and the
// session's permission) before it reads any owner of the buckets catalog, so
// OWNER_DOWN from that listing means the database exists and may be used. The
// listing itself stays all-or-nothing for show buckets (BUG-0765).
func ringOwnerDown(err error) bool {
	var refused *ring.Error
	return errors.As(err, &refused) && refused.Code == ringwire.CodeOwnerDown
}

func (s *RingSession) use(ctx context.Context, st Statement) (RingOutput, error) {
	database := ringText(st, "database")
	if _, err := s.api.ShowBuckets(ctx, database, ring.PageRequest{Limit: 1}); err != nil && !ringOwnerDown(err) {
		return RingOutput{}, err
	}
	s.selected = database
	return RingOutput{Lines: []string{fmt.Sprintf("Switched to database '%s'", database)}, Result: map[string]any{"database": database}}, nil
}

// ringBSON turns a literal into the value the driver marshals.
func ringBSON(v Value) any {
	switch v.Kind {
	case ValueString:
		return v.Text
	case ValueInt:
		return v.Int
	case ValueFloat:
		return v.Float
	case ValueBool:
		return v.Bool
	case ValueArray:
		elements := make(bson.A, len(v.Elems))
		for i, element := range v.Elems {
			elements[i] = ringBSON(element)
		}
		return elements
	case ValueDoc:
		doc := make(bson.D, len(v.Entries))
		for i, entry := range v.Entries {
			doc[i] = bson.E{Key: entry.Key, Value: ringBSON(entry.Value)}
		}
		return doc
	case ValueBinary:
		return primitive.Binary{Subtype: v.Subtype, Data: v.Bytes}
	case ValueWrapped:
		return v.Wrapped
	}
	return nil
}

func ringDecodeCursor(text string) ([]byte, error) {
	cursor, err := hex.DecodeString(text)
	if err != nil {
		return nil, ringRefusal("PARSE_ERROR", "cursor %q is not hex: pass the digits the last page printed after 'cursor'", text)
	}
	return cursor, nil
}

func ringPage(cursor []byte) ring.PageRequest { return ring.PageRequest{Cursor: cursor} }
