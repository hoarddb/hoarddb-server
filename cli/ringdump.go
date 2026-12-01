package cli

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/hoarddb/hoarddb-server/ringclient"
	"github.com/hoarddb/hoarddb-server/version"
)

// ringDumpNoDatabasesText is the refusal of a ring that holds no database the session may
// see (section 3.2 item 1): an empty file would restore into nothing and look like a
// backup, so the run stops before the writer opens.
const ringDumpNoDatabasesText = `The ring on this server holds no databases that user %q may see. Check the user's permissions, or create one with 'create database <name>'.`

// ringDumpDatabasePageSize is how many databases one ShowDatabases page asks for. The dump
// compares the page against the names it was asked for and keeps no other name, so the page
// size is the only thing this figure trades: fewer round trips for more memory in one page.
const ringDumpDatabasePageSize = 500

// dumpToolName is the header's tool member: this build's release word and nothing else.
// version.String() is the machine-readable "version=... commit=... build_date=..." line -v
// prints, which is not what a reader of a dump wants to see beside the file's format.
func dumpToolName() string {
	return "hoarddb " + version.Version
}

// ringDefaultDumpName is the --out default: one file in the current directory, named for
// the moment the run started so two dumps do not collide.
func ringDefaultDumpName(now time.Time) string {
	return fmt.Sprintf("hoarddb-%s.hoarddump", now.UTC().Format("20060102T150405Z"))
}

// ringDumpUsage is the help text of the verb. The not-point-in-time statement and the
// queue sentence are the constants every run prints, so the help cannot drift from what
// the tool does (section 3.1, "What the tool prints", rev 7.1).
func ringDumpUsage() string {
	return fmt.Sprintf(`Usage: hoarddb dump [flags]

Writes one file that holds every database, bucket, entity and store element this session
may see. It writes a new file and refuses an existing one, so a dump never overwrites a backup.
Check a file with 'hoarddb restore --verify <file>'; it needs no server.
Restore a dump into an empty ring with 'hoarddb restore <file>'.

%s

%s

For a copy of one moment: stop the writers (or dump during a quiet period), then run the
same command again.

Examples:
  hoarddb dump
  hoarddb dump --out app.hoarddump
  hoarddb dump --db app --out app.hoarddump
  hoarddb dump --db app --bucket users --out users.hoarddump
  hoarddb dump --db app --db audit --out two-databases.hoarddump
  hoarddb dump --db app --parallel 4 --out app-four-at-once.hoarddump
  hoarddb dump --settle-queues --out upgrade.hoarddump

Flags:
`, dumpStartStatement, dumpQueueLeftOutLine)
}

// ringDumpEnv is what the verb touches outside its arguments, so a test can run it without
// a process.
type ringDumpEnv struct {
	stdout, stderr io.Writer
}

// ringDumpDatabases is the repeatable --db flag: every name given, in the order given.
type ringDumpDatabases []string

func (d *ringDumpDatabases) String() string { return strings.Join(*d, ",") }

// Set adds one database name, so --db may be repeated.
func (d *ringDumpDatabases) Set(value string) error {
	*d = append(*d, value)
	return nil
}

// ringDumpFlags are the parsed flags. There is no positional argument: the scope is named
// with --db and --bucket.
type ringDumpFlags struct {
	connection *connectionFlags
	flagSet    *flag.FlagSet
	out        string
	databases  ringDumpDatabases
	bucket     string
	// jsonOut writes the one --json object to stdout: the summary of a run that wrote a
	// file, or the failure object of one that did not (section 3.1).
	jsonOut bool
	// parallel is how many entities of one List page are read at once (section 3.3). 1
	// reads them one at a time, straight into the file, with no buffer.
	parallel int
	// members are the --member client addresses of cluster members that publish none.
	members ringMemberAddresses
	// leaveLegacyStoreData lets a dump go on when a node also holds data in its earlier
	// single-node store, which a ring dump does not carry; the run then says so at its start
	// and its end.
	leaveLegacyStoreData bool
	// settleQueues returns the messages of abandoned leases before each queue field is listed
	// (spec 4.1). It writes to the ring, so it needs the writer role.
	settleQueues bool
}

// dumpUsageError is a flag, an argument or a file problem the dump refused before it wrote
// anything: exit 1, and the text names the fix (AGENTS.md rule 3).
type dumpUsageError struct{ Message string }

func (e *dumpUsageError) Error() string { return terminalSafeText(e.Message) }

// RunRingDumpCommand implements the standalone 'hoarddb dump' verb on the ring. Progress
// and every message go to stderr; --json's one object goes to stdout, so a script can read
// the result without parsing the report. The exit code is the shared table of
// cli/exitcodes.go.
func RunRingDumpCommand(args []string) int {
	installClientLogger(false)
	// SIGINT and SIGTERM end the run alike; see verbStopContext.
	ctx, stop := verbStopContext()
	defer stop()
	return runRingDump(ctx, args, ringDumpEnv{stdout: os.Stdout, stderr: os.Stderr})
}

// ringDumpJSON is the one object --json prints after the text lines of a run that wrote
// its file (section 3.1, "What the tool prints").
type ringDumpJSON struct {
	File        string                  `json:"file"`
	Databases   int64                   `json:"databases"`
	Buckets     int64                   `json:"buckets"`
	Entities    int64                   `json:"entities"`
	Elements    int64                   `json:"elements"`
	Consistency ringDumpJSONConsistency `json:"consistency"`
	// QueueMessagesLeftOut is true when the dump held a fifoStore or lifoStore field: the
	// claimed and dead-lettered messages of such a field are in no list reply, so they are
	// not in the file (section 3.1, rev 7). The text is the sentence the run printed.
	QueueMessagesLeftOut     bool   `json:"queue_messages_left_out,omitempty"`
	QueueMessagesLeftOutText string `json:"queue_messages_left_out_text,omitempty"`
	// EarlierStoreLeftOut holds the lines the run printed for members whose earlier single-node
	// store holds buckets this file does not carry.
	EarlierStoreLeftOut []string `json:"earlier_store_left_out,omitempty"`
	// Users is the source record's users word and how many accounts the file holds.
	Users ringDumpJSONUsers `json:"users"`
	// LeftOut is the totals record's list of what the file does not carry, never null.
	LeftOut []dumpLeftOut `json:"left_out"`
}

// ringDumpJSONUsers is what became of the user accounts: the source record's word and the
// number of user records.
type ringDumpJSONUsers struct {
	Word  string `json:"word"`
	Count int64  `json:"count"`
}

// ringDumpJSONConsistency is the header's consistency word and the statement it maps to,
// so a script can say what the file is without reading the header record.
type ringDumpJSONConsistency struct {
	Word      string `json:"word"`
	Statement string `json:"statement"`
}

// ringDumpJSONFailure is the one object --json prints for a run that wrote no file: a
// script reading stdout always gets one object, and exit says which kind of failure it
// was. File is always empty, because the final name never exists on a failed run.
type ringDumpJSONFailure struct {
	File  string `json:"file"`
	Error string `json:"error"`
	Exit  int    `json:"exit"`
}

// writeRingDumpJSON prints one object on stdout. A stdout that cannot take it is reported
// on stderr and does not change the run's exit: the file is what the run is for.
func writeRingDumpJSON(env ringDumpEnv, object any) {
	encoded, err := json.Marshal(object)
	if err != nil {
		_, _ = fmt.Fprintf(env.stderr, "dump: cannot encode the --json result: %v\n", err)
		return
	}
	_, _ = fmt.Fprintln(env.stdout, string(encoded))
}

// runRingDump is the verb: flags first (exit 1, nothing dialled), then the dial (6, 7),
// then what the session may see (2), then the file.
func runRingDump(ctx context.Context, args []string, env ringDumpEnv) int {
	return runRingDumpWithSource(ctx, args, env, nil, "")
}

// runRingDumpWithSource is runRingDump with the ring replaced by source and the session
// named by user, which a test supplies so it can script the answers and count the calls.
// A nil source dials the ring itself and takes the user from the dial. The flags, the
// checks and the file are the same on both paths.
func runRingDumpWithSource(ctx context.Context, args []string, env ringDumpEnv, source ringDumpSource, user string) int {
	flags, err := parseRingDumpArgs(args, env)
	if errors.Is(err, flag.ErrHelp) {
		return ExitOK
	}
	if err != nil {
		return refuseRingDump(env, flags, err)
	}
	if err := flags.validate(); err != nil {
		return refuseRingDump(env, flags, err)
	}
	var members *ringMemberSet
	var earlierStore, earlierHolders []string
	if source == nil {
		client, dialedUser, options, _, exit := dialRingForMembers(ctx, env.stderr, flags.flagSet, flags.connection)
		if client == nil {
			return exit
		}
		defer func() { _ = client.Close() }()
		// Every member answers for the slots it owns, so the dump reads all of them (BUG-0903).
		opened, err := openRingMembers(ctx, ringMemberDial{entry: client, options: options, addresses: flags.members, notice: env.stderr, verb: "dump"}, flags.databases)
		if err != nil {
			run := &ringDumpRun{ctx: ctx, stderr: inertWriter{env.stderr}, flags: flags}
			return run.fail(env, err)
		}
		defer opened.close()
		members = opened
		var holders []string
		earlierStore, holders = earlierStoreNotes(ctx, opened)
		if len(holders) > 0 && !flags.leaveLegacyStoreData {
			// Owner ruling 2026-11-23: refuse, so a backup that leaves data behind is a choice
			// the operator makes with the flag, not something a log line reports afterwards.
			run := &ringDumpRun{ctx: ctx, stderr: inertWriter{env.stderr}, flags: flags}
			return run.fail(env, &RingError{Exit: ExitRefused, Message: earlierStoreRefusal(holders, earlierStore)})
		}
		source, user = ringFanoutSource{ringClientSource: ringClientSource{client: client}, members: opened}, dialedUser
		earlierHolders = holders
	}
	// Every call is guarded: a server of another release that does not know a request is
	// refused by name, not with the server's own text (spec 2.1).
	source = ringDumpOldServerGuard{inner: source, versions: new(string)}
	run := &ringDumpRun{
		members:        members,
		earlierStore:   earlierStore,
		earlierHolders: earlierHolders,
		ctx:            ctx,
		source:         source,
		stderr:         inertWriter{env.stderr},
		flags:          flags,
		user:           user,
		parallel:       flags.parallel,
	}
	return run.execute(env)
}

// refuseRingDump prints a usage refusal and returns exit 1: a flag, an argument or a file
// problem that ended the run before a file was written. It keeps its own text, because
// running the same command again cannot fix a flag or an existing --out. Every failure
// after the dial goes through ringDumpRun.fail instead (section 3.5).
func refuseRingDump(env ringDumpEnv, flags *ringDumpFlags, err error) int {
	_, _ = fmt.Fprintf(env.stderr, "dump: %s\n", terminalSafeText(err.Error()))
	if flags != nil && flags.jsonOut {
		writeRingDumpJSON(env, ringDumpJSONFailure{Error: terminalSafeText(err.Error()), Exit: ExitUsage})
	}
	return ExitUsage
}

// parseRingDumpArgs reads the flags. An unknown flag, a value that does not parse and a
// positional argument are all usage errors that end with the line naming the help.
func parseRingDumpArgs(args []string, env ringDumpEnv) (*ringDumpFlags, error) {
	var usage strings.Builder
	fs := flag.NewFlagSet("hoarddb dump", flag.ContinueOnError)
	fs.SetOutput(&usage)
	parsed := &ringDumpFlags{connection: registerConnectionFlags(fs), flagSet: fs}
	// The ring pins a fingerprint (ringdial.go), which the legacy flag text still calls
	// unsupported.
	fs.Lookup("fingerprint").Usage = "pin a server's certificate fingerprint, SHA256:<64 hex>; each server prints its own when it starts. On a cluster the dump reads every member, so repeat it once per member (or pass -insecure for nodes you started yourself)"
	fs.Var(&parsed.members, "member", ringMemberFlagUsage)
	fs.BoolVar(&parsed.leaveLegacyStoreData, leaveLegacyStoreFlag, false, "dump the ring even when a node also holds data in its earlier single-node store; that data is not in the file, and the run says so")
	fs.BoolVar(&parsed.settleQueues, "settle-queues", false, "give back the messages of queue leases that ran out before each queue field is read, so they are normally in the file (some may still be missing). Stop consumers first and wait out the longest lease. It writes to the ring (needs the writer role on every database) and costs one replicated write per queue field per round; for an upgrade run, not nightly backups")
	fs.StringVar(&parsed.out, "out", ringDefaultDumpName(time.Now()), "the file to write; a plain name goes in the current directory")
	fs.Var(&parsed.databases, "db", "dump only this database; repeat for more than one")
	fs.StringVar(&parsed.bucket, "bucket", "", "dump only this bucket; needs exactly one --db")
	// The --json object is written once, after the run: the summary of a file that was
	// completed, or the failure object of one that was not (section 3.1).
	fs.BoolVar(&parsed.jsonOut, "json", false, "print one JSON result object to stdout as well as the text summary on stderr")
	fs.IntVar(&parsed.parallel, "parallel", ringDumpDefaultParallel, "how many entities of a bucket are read at once, from 1 to 64; for a database nobody writes to, the file is the same whatever the number. One reader holds up to about 170 MiB with maximum-size elements (measured), and the total is not linear in the number (8 readers measured about 290 MiB); a worst case at 64 was not measured")

	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			_, _ = io.WriteString(env.stdout, ringDumpUsage())
			fs.SetOutput(env.stdout)
			fs.PrintDefaults()
			return nil, flag.ErrHelp
		}
		return parsed, &dumpUsageError{Message: fmt.Sprintf("%s. Run 'hoarddb dump --help' for the flags and examples.", firstLine(usage.String(), err))}
	}
	if positionals := fs.Args(); len(positionals) > 0 {
		return parsed, &dumpUsageError{Message: fmt.Sprintf("dump takes no positional arguments, and got %d (%s). Name the scope with --db and --bucket and the file with --out: hoarddb dump --db app --out app.hoarddump. Run 'hoarddb dump --help' for the flags and examples.",
			len(positionals), strings.Join(positionals, " "))}
	}
	return parsed, nil
}

// validate applies the flag rules before anything is dialled: a bucket is scoped by exactly
// one database (section 3.1).
func (f *ringDumpFlags) validate() error {
	if f.out == "" {
		return &dumpUsageError{Message: "dump has no --out, so it has no file to write. Example: hoarddb dump --out app.hoarddump. Run 'hoarddb dump --help' for the flags and examples."}
	}
	if f.bucket != "" && len(f.databases) != 1 {
		return &dumpUsageError{Message: "--bucket needs exactly one --db. Example: hoarddb dump --db app --bucket users. Run 'hoarddb dump --help' for the flags and examples."}
	}
	if f.parallel < 1 || f.parallel > ringDumpMaxParallel {
		return &dumpUsageError{Message: fmt.Sprintf("--parallel must be a number from 1 to %d, and got %d. Example: hoarddb dump --parallel %d. Run 'hoarddb dump --help' for the flags and examples.",
			ringDumpMaxParallel, f.parallel, ringDumpDefaultParallel)}
	}
	return nil
}

// ringDumpRun is one dump: the calls it may make (source), the file it writes and what it
// has counted so far. Later steps add their enumerators to the source and their writes to
// this struct; nothing here keeps a list of database, bucket or entity names.
type ringDumpRun struct {
	ctx      context.Context
	source   ringDumpSource
	writer   *dumpWriter
	counters dumpCounters
	stderr   io.Writer
	flags    *ringDumpFlags
	// user is the name the session authenticated as, from the dial: the header records it
	// and the final report says the file holds that user's view.
	user string
	// heldQueueField is true once the run has written a bucket that declares a fifoStore or
	// lifoStore field. Claimed and dead-lettered messages of such a field are in no list
	// reply, so the closing lines say they are not in the file (section 3.1).
	heldQueueField bool
	// parallel is how many entities of one List page are read at once, from the flag (3.3).
	parallel int
	// spiller makes and counts the spill files of the entity buffers, one per run. It is
	// created with the writer, before the first buffer, and it holds no file until an
	// entity is large enough to need one.
	spiller *dumpSpiller
	// members is the cluster's member set the source reads, nil for a source a test supplies.
	// The run checks at its end that no member's view changed (ringmembers.go).
	members *ringMemberSet
	// earlierStore is one line per member whose earlier single-node store holds buckets: that
	// data is not read by any ring request, so it is not in the file, and the run says so at its
	// start and its end. earlierHolders are those members' ids, the earlier-store entry's places.
	earlierStore, earlierHolders []string
	// servers is every member the run reads, from describe_node, for the source record.
	servers []dumpServer
	// leftOut is what the file does not carry, written in the totals record, printed at the
	// end and repeated by every restore of the file (spec 3.2).
	leftOut leftOutList
	// linkTargets are the buckets some written field links to that the run has not yet seen
	// written, one entry per distinct target (spec 4.3); resolveLinks answers them.
	linkTargets map[linkBucketKey]struct{}
}

// execute is the run after the dial: what the session may see, then the file. Every
// failure ends in fail, which says no file was written and how to recover (section 3.5).
func (r *ringDumpRun) execute(env ringDumpEnv) int {
	// The members are asked first, so a later refusal of an unknown request can name the
	// release they run.
	servers, err := r.source.DescribeServers(r.ctx)
	if err != nil {
		return r.fail(env, fmt.Errorf("reading which members the dump reads: %w", err))
	}
	r.servers = servers
	if err := r.checkDatabases(); err != nil {
		// A ring with nothing to dump can still hold the earlier store's data: say so.
		for _, line := range r.earlierStore {
			_, _ = fmt.Fprintln(r.stderr, line)
		}
		return r.fail(env, err)
	}
	if err := r.writeFile(); err != nil {
		return r.fail(env, err)
	}
	r.printJSON(env)
	return ExitOK
}

// fail is the one failure path after the dial. An interrupted run says so and exits 4; a
// usage refusal keeps its own text and exit 1, because running the command again cannot fix
// it; every other failure names its reason, says the file was not written, tells the
// operator to run the same command again, and exits with the failure's own class. Whatever
// the error was - a ring refusal, a lost connection, a full disk - the operator reads the
// same closing sentence, so nobody has to guess whether a file was left behind.
func (r *ringDumpRun) fail(env ringDumpEnv, err error) int {
	if r.ctx.Err() != nil {
		const interrupted = "interrupted"
		_, _ = fmt.Fprintf(r.stderr, "dump: %s. No dump file was written. Run the same command again.\n", interrupted)
		if r.flags.jsonOut {
			writeRingDumpJSON(env, ringDumpJSONFailure{Error: interrupted, Exit: ExitInterrupted})
		}
		return ExitInterrupted
	}
	var usage *dumpUsageError
	if errors.As(err, &usage) {
		return refuseRingDump(env, r.flags, err)
	}
	failed := ringFailure(err)
	// One trailing period is the format's: the sentence below adds it back, so a message
	// that already ends in one does not print two.
	reason := terminalSafeText(strings.TrimSuffix(failed.Message, "."))
	_, _ = fmt.Fprintf(r.stderr, "dump: %s. %s\n", reason, closingSentence(failed.Exit))
	if r.flags.jsonOut {
		writeRingDumpJSON(env, ringDumpJSONFailure{Error: reason, Exit: failed.Exit})
	}
	return failed.Exit
}

// closingSentence is what a failed run says after its reason, by the failure's class. A
// refusal (exit 2) repeats identically, so it gives no advice to run again: its reason
// already names the fix. Any other class (a lost connection, an unknown outcome) is a
// state that can pass, so the sentence says that no complete file exists, which is always
// true because the final name is written only after the footer, and that a new run is safe.
func closingSentence(exit int) string {
	if exit == ExitRefused {
		return "No dump file was written."
	}
	return "No complete dump file was written. You can start the dump again."
}

// printJSON writes the one --json object of a completed run, after the text lines, so a
// script gets the path, the counters and the consistency word in one read (section 3.1).
func (r *ringDumpRun) printJSON(env ringDumpEnv) {
	if !r.flags.jsonOut {
		return
	}
	object := ringDumpJSON{
		File:      r.writer.finalPath,
		Databases: r.counters.Databases,
		Buckets:   r.counters.Buckets,
		Entities:  r.counters.Entities,
		Elements:  r.counters.Elements,
		Consistency: ringDumpJSONConsistency{
			Word:      dumpConsistencyWord,
			Statement: dumpStartStatement,
		},
	}
	if r.heldQueueField {
		object.QueueMessagesLeftOut = true
		object.QueueMessagesLeftOutText = dumpQueueLeftOutLine
	}
	object.EarlierStoreLeftOut = r.earlierStore
	object.Users = ringDumpJSONUsers{Word: dumpUsersNotAsked}
	object.LeftOut = r.leftOut.list()
	writeRingDumpJSON(env, object)
}

// checkDatabases pages the databases the session may see and refuses the run before the
// writer opens: a --db the session cannot see is a refusal that names what exists, and a
// ring with no database at all is an error rather than an empty file (section 3.2 item 1).
// It compares each listed name against the requested ones and keeps nothing else, so its
// memory is the flag list and never the ring's size.
func (r *ringDumpRun) checkDatabases() error {
	wanted := make(map[string]bool, len(r.flags.databases))
	for _, name := range r.flags.databases {
		wanted[name] = true
	}
	seen := make(map[string]bool, len(wanted))
	sawAny := false
	var cursor []byte
	for {
		page, err := r.source.ShowDatabases(r.ctx, ringclient.PageRequest{Limit: ringDumpDatabasePageSize, Cursor: cursor})
		if err != nil {
			return fmt.Errorf("listing the databases this session may see: %w", err)
		}
		for _, database := range page.Databases {
			sawAny = true
			if wanted[database.Name] {
				seen[database.Name] = true
			}
		}
		if !page.More {
			break
		}
		cursor = page.Cursor
	}
	if len(wanted) == 0 && !sawAny {
		return &RingError{Message: fmt.Sprintf(ringDumpNoDatabasesText, r.user), Exit: ExitRefused}
	}
	missing := make([]string, 0, len(r.flags.databases))
	for _, name := range r.flags.databases {
		if !seen[name] {
			missing = append(missing, fmt.Sprintf("Database %q not found. Run 'show databases' to list what exists.", name))
		}
	}
	if len(missing) > 0 {
		return &RingError{Message: strings.Join(missing, "\n"), Exit: ExitRefused}
	}
	return nil
}

// writeFile opens the file, writes the header, enumerates the databases and buckets
// and completes the file. Any failure after the writer opened aborts it, so a cut-off
// file never lies under the name an operator would restore from (section 3.5).
func (r *ringDumpRun) writeFile() error {
	directory := filepath.Dir(r.flags.out)
	if info, statErr := os.Stat(directory); errors.Is(statErr, fs.ErrNotExist) {
		return &dumpUsageError{Message: fmt.Sprintf("The directory %s does not exist. Create it (mkdir -p %s) or pick another --out.", directory, directory)}
	} else if statErr == nil && !info.IsDir() {
		return &dumpUsageError{Message: fmt.Sprintf("%s is a file, not a directory, so --out cannot go inside it. Pick another --out.", directory)}
	}
	writer, err := openDumpWriter(directory, filepath.Base(r.flags.out))
	if err != nil {
		return &dumpUsageError{Message: err.Error()}
	}
	r.writer = writer
	// One spiller per run, beside the file it feeds (section 3.3): a spill file is then in
	// the directory an operator already cleans up in, and the count never grows with the
	// ring.
	r.spiller = newDumpSpiller(directory, filepath.Base(r.flags.out))
	if dumpSpillerCreated != nil {
		dumpSpillerCreated(r.spiller)
	}
	// The statement goes before the first progress line, and the end line repeats it after
	// the last one (section 3.1, "What the tool prints").
	_, _ = fmt.Fprintln(r.stderr, dumpStartStatement)
	for _, line := range r.earlierStore {
		_, _ = fmt.Fprintln(r.stderr, line)
	}
	if err := r.writeHeader(); err != nil {
		return r.abandon(err)
	}
	// The databases and buckets go between the header and the summary; the documents and
	// store elements follow in the later steps of the slice (Da3 and Da4).
	if err := r.enumerate(); err != nil {
		return r.abandon(err)
	}
	if r.members != nil {
		if err := r.members.checkUnchanged(r.ctx, "dump", r.flags.databases); err != nil {
			return r.abandon(err)
		}
	}
	if err := r.resolveLinks(); err != nil {
		return r.abandon(err)
	}
	if err := r.writeTotals(); err != nil {
		return r.abandon(err)
	}
	if err := r.writer.Close(r.counters); err != nil {
		return r.abandon(err)
	}
	r.printEnd()
	return nil
}

// abandon aborts a file that is not complete and returns the error it was given, so the
// caller's exit is the failure's own and not the abort's.
func (r *ringDumpRun) abandon(err error) error {
	if abortErr := r.writer.Abort(); abortErr != nil {
		return errors.Join(err, abortErr)
	}
	return err
}

// writeHeader writes the first two records: the header (what wrote the file, which user's
// view it holds, which scope was asked for and the one consistency promise), and the source
// record (the members read, whether the dump is whole, and what became of the accounts).
func (r *ringDumpRun) writeHeader() error {
	header := &dumpHeader{
		T:           dumpKindHeader,
		V:           dumpWriteFormatVersion,
		Created:     time.Now().UTC(),
		Tool:        dumpToolName(),
		User:        r.user,
		Scope:       ringDumpScope(r.flags.databases, r.flags.bucket),
		Consistency: dumpConsistencyWord,
	}
	if err := r.writer.WriteRecord(header); err != nil {
		return fmt.Errorf("writing the dump header: %w", err)
	}
	whole := len(r.flags.databases) == 0 && r.flags.bucket == ""
	source := &dumpSource{T: dumpKindSource, Servers: r.servers, Whole: whole, Settled: r.flags.settleQueues, Users: dumpUsersNotAsked}
	if err := r.writer.WriteRecord(source); err != nil {
		return fmt.Errorf("writing the dump's source record: %w", err)
	}
	for _, holder := range r.earlierHolders {
		r.leftOut.add(leftOutEarlierStore, leftOutEarlierStoreWhy, leftOutEarlierStoreFix, holder)
	}
	if whole {
		// A whole dump is the backup of a cluster, and its accounts are not in it: the file
		// says so rather than letting a restore look complete (spec 3.2, the users entry).
		r.leftOut.add(leftOutUsers, leftOutUsersWhy, leftOutUsersFix, "")
	}
	return nil
}

// writeTotals writes the totals record, the last before the summary: the accounts the file
// holds and the list of what it left out.
func (r *ringDumpRun) writeTotals() error {
	totals := &dumpTotals{T: dumpKindTotals, LeftOut: r.leftOut.list()}
	if err := r.writer.WriteRecord(totals); err != nil {
		return fmt.Errorf("writing the dump's totals record: %w", err)
	}
	return nil
}

// ringDumpScope is the header's scope member: all, db:<name>, db:a,db:b for more than one
// database, or db:<name>/bucket:<name> (section 3.1).
func ringDumpScope(databases []string, bucket string) string {
	if len(databases) == 0 {
		return "all"
	}
	if len(databases) == 1 && bucket != "" {
		return "db:" + databases[0] + "/bucket:" + bucket
	}
	return "db:" + strings.Join(databases, ",db:")
}

// printEnd writes the closing lines: what the file does not hold (the databases the user
// may not see), and the end
// line that repeats the not-point-in-time statement with the counters.
func (r *ringDumpRun) printEnd() {
	_, _ = fmt.Fprintf(r.stderr, "Dumped what user %q may see. Databases that user may not see are not in this file.\n", r.user)
	_, _ = fmt.Fprintf(r.stderr, dumpEndStatementFormat+"\n", r.writer.finalPath, r.counters.Entities, r.counters.Elements)
	for _, line := range r.earlierStore {
		_, _ = fmt.Fprintln(r.stderr, line)
	}
	// The list follows the end line: every entry the totals record holds, the queue sentence
	// among them for a dump that holds a queue field (spec 4.5).
	entries := r.leftOut.list()
	if len(entries) == 0 {
		_, _ = fmt.Fprintln(r.stderr, leftOutNothingLine)
		return
	}
	printLeftOut(r.stderr, leftOutHeading, entries)
}

// earlierStoreLineFormat says that a member's earlier single-node store holds data this file
// does not (review F5): the legacy opcodes write there, and no ring request reads it.
const earlierStoreLineFormat = "Node %s also holds %s in its earlier single-node store, which programs using the earlier driver interface write to (the public Node and Python drivers, the Go driver's root package). A dump reads only the ring, so that data is NOT in this file, and no command in this release copies it into the ring. Keep that node's data directory until you have moved the data yourself."

// earlierStoreUncheckedFormat is the line for a member that did not answer the question.
const earlierStoreUncheckedFormat = "Could not ask node %s whether its earlier single-node store holds data (%s); if programs using the earlier driver interface wrote to it, that data is not in this file."

// leaveLegacyStoreFlag is the flag that lets a dump leave the earlier store's data behind.
const leaveLegacyStoreFlag = "leave-legacy-store-data"

// earlierStoreRefusal is the refusal of a dump that found data in a node's earlier store: it
// names the nodes, says the data is not carried, and names the flag that proceeds.
func earlierStoreRefusal(holders, lines []string) string {
	subject := "Node " + holders[0] + " holds data in its earlier single-node store, or could not say whether it does."
	if len(holders) > 1 {
		subject = "Nodes " + strings.Join(holders, ", ") + " hold data in their earlier single-node stores, or could not say whether they do."
	}
	return fmt.Sprintf("%s %s "+
		"That data is not part of a ring dump: dump and restore do not carry it, so this file would not be a whole backup of these nodes. "+
		"To dump the ring and leave that data behind, run the same command again with --%s, and keep the data directory of each node named here until you have moved that data yourself",
		subject, strings.Join(lines, " "), leaveLegacyStoreFlag)
}

// earlierStoreNotes asks every member how many buckets its earlier store holds and returns one
// line for each member where the answer is not zero or could not be had, and those members' ids.
func earlierStoreNotes(ctx context.Context, members *ringMemberSet) (lines, holders []string) {
	for _, member := range members.members {
		buckets, err := member.client.EarlierStoreBuckets(ctx)
		id := terminalSafeText(member.id)
		if line, holds := earlierStoreLine(id, buckets, err); holds {
			lines = append(lines, line)
			holders = append(holders, id)
		}
	}
	return lines, holders
}

// earlierStoreLine is the line one member adds to a dump's notes, and whether that member counts
// as a holder: one whose earlier store holds buckets, or that could not say. A member with none
// adds nothing.
func earlierStoreLine(id string, buckets int64, err error) (line string, holds bool) {
	switch {
	case err != nil:
		return fmt.Sprintf(earlierStoreUncheckedFormat, id, terminalSafeText(err.Error())), true
	case buckets == 1:
		return fmt.Sprintf(earlierStoreLineFormat, id, "1 bucket"), true
	case buckets > 1:
		return fmt.Sprintf(earlierStoreLineFormat, id, formatCount(buckets)+" buckets"), true
	}
	return "", false
}
