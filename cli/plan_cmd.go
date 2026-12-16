package cli

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"

	"github.com/hoarddb/hoarddb-go/ring"
)

// planSynopsis is printed, with the example, when `hoarddb plan` has nothing to read.
const planSynopsis = `usage: hoarddb plan <file-or-dir>... [--trace <file>] [--answers <file>] [--save-answers <file>]
                   [--sample <n>|all] [--out <file>|-] [--json] [--no-input] [--force]
       hoarddb plan <schema.sql> [--log <file>]... [--counts <file>] [--dialect mysql|postgres] [--save-model <file>] ...
       hoarddb plan <model.json> [--trace <file>] ...
       hoarddb plan --from <database> [--address <host:port>] [--count] [--trace <file>] ...
       hoarddb plan trace-from-profile <profile.bson|-> [--db <database>] [--out <file>|-]
       hoarddb plan --thresholds
       hoarddb plan guide | schema           (rules and model schema, for an AI agent)

hoarddb plan reads a sample of your data, a MySQL or PostgreSQL schema dump, a
model file or the declarations of an existing database, and prints a design you
read, edit and run yourself. It creates nothing. Only --from connects, and it reads
'show buckets' and 'describe bucket'. It reads no document.

Examples:
  hoarddb plan dump/ --trace app.trace.jsonl --out -
  hoarddb plan users.bson posts.bson comments.bson --no-input
  hoarddb plan model.json --json
  hoarddb plan --from app --address localhost:7433 --insecure --trace app.trace.jsonl
  hoarddb plan schema.sql --counts counts.tsv --save-model app.model.json --out -
  hoarddb plan schema.sql --log general.log --out -

Make a schema file with 'mysqldump --no-data <db> > schema.sql' or
'pg_dump --schema-only <db> > schema.sql'. A dump with data is accepted and its
rows are skipped unread.

` + planCountsCommands + planLogCommands

// planEnv is the streams and the terminal fact, so a test needs no process.
type planEnv struct {
	// ctx ends a --from run on Ctrl-C; nil means no cancellation, as in a test.
	ctx context.Context
	// database replaces the dial of --from, so a test can answer the ring calls.
	database        planDatabaseSource
	stdin           io.Reader
	stdout, stderr  io.Writer
	stdinIsTerminal bool
}

// RunPlanCommand runs `hoarddb plan` on the process's own streams. It exists for a
// test harness that calls the verb in process; everything else reaches planVerb
// through RunMain.
func RunPlanCommand(args []string) int { return planVerb(ProcessInvocation(), args) }

// planVerb implements `hoarddb plan`; runPlan is what tests drive.
func planVerb(inv Invocation, args []string) int {
	installClientLogger(false)
	ctx, stop := verbStopContext(inv)
	defer stop()
	return runPlan(args, planEnv{ctx: ctx, stdin: inv.Stdin, stdout: inv.Stdout, stderr: inv.Stderr, stdinIsTerminal: inv.StdinIsTerminal})
}

// planOptions are the parsed flags and positionals.
type planOptions struct {
	paths                                []string
	trace, answers, saveAnswers, out     string
	from                                 string
	counts, dialect, saveModel           string
	logs                                 []string
	database                             string
	count                                bool
	connection                           *connectionFlags
	flagSet                              *flag.FlagSet
	sample, maxBuckets                   int
	asJSON, noInput, force, showThreshes bool
}

// planLogFlag collects every --log, in order.
type planLogFlag []string

func (flag *planLogFlag) String() string { return strings.Join(*flag, ",") }

func (flag *planLogFlag) Set(path string) error {
	*flag = append(*flag, path)
	return nil
}

// planRefusal is an error that carries its own fix sentence for --json.
type planRefusal struct{ message, fix string }

func (r *planRefusal) Error() string { return r.message }

func refuse(message, fix string) error { return &planRefusal{message: message, fix: fix} }

// runPlan returns ExitOK on a printed plan and ExitUsage for every refusal.
func runPlan(args []string, env planEnv) int {
	if len(args) == 0 {
		say(env.stderr, "%s", planSynopsis)
		return ExitUsage
	}
	if args[0] == planTraceFromProfileWord {
		return runPlanTraceFromProfile(args[1:], env)
	}
	if len(args) == 1 && planIsAgentWord(args[0]) {
		if args[0] == "guide" {
			say(env.stdout, "%s", renderGuide())
		} else {
			say(env.stdout, "%s", planSchemaJSON())
		}
		return ExitOK
	}
	options, err := parsePlanFlags(args, env)
	if errors.Is(err, errPlanHelp) {
		say(env.stdout, "%s", planSynopsis)
		say(env.stdout, "\nFlags:\n")
		planFlagSet(&planOptions{}, new(string)).VisitAll(func(f *flag.Flag) {
			if f.Name == retiredTokenFlagName {
				return
			}
			say(env.stdout, "  --%s  %s (default %q)\n", f.Name, f.Usage, f.DefValue)
		})
		return ExitOK
	}
	asJSON := options.asJSON
	if err == nil {
		err = executePlan(options, env)
	} else {
		asJSON = planArgsAskJSON(args)
	}
	if err == nil {
		return ExitOK
	}
	var dialFailed *planConnectError
	if errors.As(err, &dialFailed) {
		return dialFailed.exit
	}
	reportPlanRefusal(err, asJSON, env)
	// A refusal the server sent (a missing database, a permission) is exit 2, as
	// dump reports it; every refusal the command made itself is exit 1.
	var serverRefusal *ring.Error
	if errors.As(err, &serverRefusal) {
		return ExitRefused
	}
	return ExitUsage
}

// errPlanHelp is -h or --help: not a refusal.
var errPlanHelp = errors.New("help requested")

// planArgsAskJSON says whether a command line that failed to parse asked for
// JSON, in any of the spellings the flag package accepts.
func planArgsAskJSON(args []string) bool {
	for _, arg := range args {
		switch arg {
		case "--json", "-json", "--json=true", "-json=true", "--json=1", "-json=1":
			return true
		}
	}
	return false
}

// reportPlanRefusal prints the refusal once on stderr; with --json the only
// stdout is {"error":{"message","fix"}}.
func reportPlanRefusal(err error, asJSON bool, env planEnv) {
	message, fix := err.Error(), ""
	var refusal *planRefusal
	if errors.As(err, &refusal) {
		message, fix = refusal.message, refusal.fix
	}
	var usage *ingestUsageError
	if errors.As(err, &usage) {
		message = usage.Message
	}
	shown := message
	if fix != "" {
		shown = strings.TrimRight(message, ".") + ". " + strings.TrimRight(fix, ".") + "."
	}
	say(env.stderr, "%s\n", shown)
	if asJSON {
		payload := map[string]map[string]string{"error": {"message": message, "fix": fix}}
		encoded, marshalErr := plainJSON(payload)
		if marshalErr == nil {
			say(env.stdout, "%s\n", encoded)
		}
	}
}

// parsePlanFlags reads flags and positionals in any order, the way the spec's
// grammar shows them.
func parsePlanFlags(args []string, env planEnv) (planOptions, error) {
	var options planOptions
	var sample string
	fs := planFlagSet(&options, &sample)
	options.flagSet = fs
	fs.SetOutput(io.Discard)
	rest := args
	for len(rest) > 0 {
		if err := fs.Parse(rest); err != nil {
			if errors.Is(err, flag.ErrHelp) {
				return options, errPlanHelp
			}
			return options, refuse("hoarddb plan: "+err.Error(), "Run 'hoarddb plan' with no arguments to see the flags")
		}
		rest = fs.Args()
		if len(rest) > 0 {
			options.paths = append(options.paths, rest[0])
			rest = rest[1:]
		}
	}
	if options.from == "" && options.count {
		return options, refuse("--count is given without --from, and it counts the buckets of a running database", "Add --from <database>, or leave out --count")
	}
	if options.from == "" {
		if name := planConnectionFlagGiven(fs); name != "" {
			return options, refuse("--"+name+" is given without --from, and hoarddb plan connects only with --from",
				"Add --from <database> to plan from a running database, or leave out --"+name)
		}
	}
	if sample == "all" {
		options.sample = 0
	} else {
		count, err := strconv.Atoi(sample)
		if err != nil || count < 1 {
			return options, refuse(fmt.Sprintf("--sample %q is not a number", sample), "Pass --sample 10000, or --sample all")
		}
		options.sample = count
	}
	return options, nil
}

// planConnectionFlagNames are the flags that only --from uses.
var planConnectionFlagNames = []string{"address", "config", "user", "password", "insecure", "fingerprint"}

// planConnectionFlagGiven names the first connection flag the command line set, or "".
func planConnectionFlagGiven(fs *flag.FlagSet) string {
	for _, name := range planConnectionFlagNames {
		if flagWasProvided(fs, name) {
			return name
		}
	}
	return ""
}

// planFlagSet declares the flags once, for parsing and for -h.
func planFlagSet(options *planOptions, sample *string) *flag.FlagSet {
	fs := flag.NewFlagSet("hoarddb plan", flag.ContinueOnError)
	fs.StringVar(&options.from, "from", "", "plan from the declarations of this database on a running server")
	options.connection = registerConnectionFlags(fs)
	fs.BoolVar(&options.count, "count", false, "with --from: count each bucket's documents (walks every document of every bucket)")
	fs.StringVar(&options.trace, "trace", "", "access trace, JSON Lines")
	fs.StringVar(&options.answers, "answers", "", "answers file, JSON Lines")
	fs.StringVar(&options.saveAnswers, "save-answers", "", "write the answers given to this file")
	fs.StringVar(sample, "sample", "10000", "documents read per file, or all")
	fs.StringVar(&options.out, "out", "hoarddb-plan.md", "plan file, or - for stdout")
	fs.BoolVar(&options.asJSON, "json", false, "write the plan as JSON on stdout")
	fs.BoolVar(&options.noInput, "no-input", false, "ask nothing; leave every choice open")
	fs.Var((*planLogFlag)(&options.logs), "log", "query log the schema was recorded against; repeat it for the rotated files of one log")
	fs.StringVar(&options.counts, "counts", "", "row counts for a SQL schema: one table<TAB>rows per line")
	fs.StringVar(&options.dialect, "dialect", "", "SQL of the schema, mysql or postgres; found from the dump when left out")
	fs.StringVar(&options.database, "database", "", "for a MySQL dump of several databases: the one to plan")
	fs.StringVar(&options.saveModel, "save-model", "", "write the model built from the inputs to this file")
	fs.BoolVar(&options.force, "force", false, "overwrite an --out, --save-answers or --save-model file the advisor did not write")
	fs.BoolVar(&options.showThreshes, "thresholds", false, "print the thresholds and exit")
	fs.IntVar(&options.maxBuckets, "max-buckets", defaultMaxBuckets, "most files read from one directory, tables read from a schema, or buckets read with --from")
	return fs
}

// planModelFromInputs builds the model from a model file or from dump files, and
// attaches the trace.
func planModelFromInputs(options planOptions, env planEnv) (*PlanModel, error) {
	var model *PlanModel
	sqlPath, isSQL, err := planSQLCandidate(options)
	if err != nil {
		return nil, err
	}
	if err := planCheckSQLFlags(options, isSQL); err != nil {
		return nil, err
	}
	if options.from != "" {
		fromDatabase, err := planModelFromRing(options, env)
		if err != nil {
			return nil, err
		}
		model = fromDatabase
	} else if isSQL {
		fromSchema, schema, err := planModelFromSQL(sqlPath, options)
		if err != nil {
			return nil, err
		}
		if len(options.logs) > 0 {
			index := newSQLSchemaIndex(schema)
			workload, err := planReadSQLLogs(options.logs, index, sqlPath)
			if err != nil {
				return nil, err
			}
			sqlApplyWorkload(fromSchema, index, workload, DefaultPlanThresholds())
		}
		model = fromSchema
	} else if len(options.paths) == 1 && strings.HasSuffix(options.paths[0], ".json") {
		content, err := os.ReadFile(options.paths[0])
		if err != nil {
			return nil, refuse(fmt.Sprintf("cannot read %s: %v", options.paths[0], describeFSError(err)), "Check the path")
		}
		if planLooksLikeModel(content) {
			loaded, err := LoadPlanModel(bytes.NewReader(content))
			if err != nil {
				return nil, err
			}
			if err := ValidatePlanModel(loaded); err != nil {
				return nil, err
			}
			model = loaded
		}
	}
	if model == nil && options.from == "" {
		collected, notes, err := planCollect(options.paths, options.sample, options.maxBuckets)
		if err != nil {
			return nil, err
		}
		for _, note := range notes {
			say(env.stderr, "%s\n", note)
		}
		model = collected
	}
	if options.trace != "" {
		file, err := os.Open(options.trace)
		if err != nil {
			return nil, refuse(fmt.Sprintf("cannot open the trace %s: %v", options.trace, describeFSError(err)), "Check the path, or leave out --trace")
		}
		defer closeQuietly(file)
		names := make([]string, len(model.Kinds))
		for index, kind := range model.Kinds {
			names[index] = kind.Name
		}
		lines, err := LoadTrace(file, names)
		if err != nil {
			return nil, err
		}
		model.Trace = lines
	}
	return model, nil
}

func executePlan(options planOptions, env planEnv) error {
	th := DefaultPlanThresholds()
	if options.showThreshes {
		return WriteThresholds(env.stdout, th)
	}
	if len(options.paths) == 0 && options.from == "" && len(options.logs) > 0 {
		return planCheckSQLFlags(options, false)
	}
	if len(options.paths) == 0 && options.from == "" {
		return refuse("hoarddb plan needs a file, a directory, a model file or --from <database> to read", "Run 'hoarddb plan dump/ --no-input', or 'hoarddb plan' for the usage")
	}
	if len(options.paths) > 0 && options.from != "" {
		return refuse("hoarddb plan reads either files or --from <database>, not both", "Leave out the files, or leave out --from")
	}
	model, err := planModelFromInputs(options, env)
	if err != nil {
		return fmt.Errorf("read the plan inputs: %w", err)
	}
	if options.saveModel != "" {
		if err := planSaveModelFile(options.saveModel, model, options.force); err != nil {
			return fmt.Errorf("save the model: %w", err)
		}
		say(env.stderr, "wrote the model to %s\n", options.saveModel)
	}
	signals := detectAll(model, th)
	first := placeKinds(model, signals, nil)
	var choices []string
	for _, kind := range first {
		choices = append(choices, kind.Open...)
	}
	answers := planAnswers{}
	if options.answers != "" {
		answers, err = planLoadAnswersFile(options.answers, choices)
		if err != nil {
			return fmt.Errorf("load the answers: %w", err)
		}
	}
	if !options.noInput && env.stdinIsTerminal && !options.asJSON {
		asked, err := planAsk(bufio.NewReader(env.stdin), env.stderr, planQuestions(placeKinds(model, signals, answers), signals))
		if err != nil {
			return fmt.Errorf("ask the plan questions: %w", err)
		}
		for choice, answer := range asked {
			answers[choice] = answer
		}
	}
	if options.saveAnswers != "" {
		if err := planSaveAnswersFile(options.saveAnswers, answers, options.force); err != nil {
			return fmt.Errorf("save the answers: %w", err)
		}
	}
	kinds := placeKinds(model, signals, answers)
	plan := buildPlan(model, signals, kinds, buildScorecard(model, signals, th), th)
	return planWriteOutput(options, env, plan)
}

func planLoadAnswersFile(path string, choices []string) (planAnswers, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, refuse(fmt.Sprintf("cannot open the answers file %s: %v", path, describeFSError(err)), "Check the path, or leave out --answers")
	}
	defer closeQuietly(file)
	return LoadPlanAnswers(file, choices)
}

// planLooksLikeModel reports whether the first JSON value of a .json file has a
// "version" key, which no document of a JSON Lines dump is expected to carry as
// its first key set. A dump named users.json is therefore read as a dump.
func planLooksLikeModel(content []byte) bool {
	var first map[string]json.RawMessage
	if err := json.NewDecoder(bytes.NewReader(content)).Decode(&first); err != nil {
		return false
	}
	_, hasVersion := first["version"]
	_, hasKinds := first["kinds"]
	return hasVersion && hasKinds
}

func planSaveAnswersFile(path string, answers planAnswers, force bool) error {
	if existing, err := os.ReadFile(path); err == nil && len(bytes.TrimSpace(existing)) > 0 && !force {
		if _, parseErr := LoadPlanAnswers(bytes.NewReader(existing), nil); parseErr != nil {
			return refuse(fmt.Sprintf("%s exists and is not an answers file this command wrote, so it was left alone", path),
				"Pick another file with --save-answers, or overwrite it with --force")
		}
	}
	file, err := os.Create(path)
	if err != nil {
		return refuse(fmt.Sprintf("cannot write the answers file %s: %v", path, describeFSError(err)), "Pick a path you can write with --save-answers")
	}
	if writeErr := SavePlanAnswers(file, answers); writeErr != nil {
		// The write error is the one to report, but a close error on the same
		// file is joined, not dropped: it can be the first sign the bytes never
		// reached the disk.
		var closeErr error
		if err := file.Close(); err != nil {
			closeErr = fmt.Errorf("close %s: %w", path, err)
		}
		return errors.Join(fmt.Errorf("write the answers file %s: %w", path, writeErr), closeErr)
	}
	if err := file.Close(); err != nil {
		return fmt.Errorf("close %s: %w", path, err)
	}
	return nil
}

// planWriteOutput prints JSON on stdout, or writes the Markdown plan to --out,
// refusing to replace a file the advisor did not write.
func planWriteOutput(options planOptions, env planEnv, plan Plan) error {
	if options.asJSON {
		rendered, err := renderJSON(plan)
		if err != nil {
			return err
		}
		if _, err := env.stdout.Write(rendered); err != nil {
			return fmt.Errorf("write the plan: %w", err)
		}
		return nil
	}
	text := renderMarkdown(plan)
	if options.out == "-" {
		_, err := io.WriteString(env.stdout, text)
		if err != nil {
			return fmt.Errorf("write the plan: %w", err)
		}
		return nil
	}
	if existing, err := os.ReadFile(options.out); err == nil && !options.force && !strings.HasPrefix(string(existing), planMarker) {
		return refuse(fmt.Sprintf("%s exists and is not a plan this command wrote, so it was left alone", options.out),
			"Pick another file with --out, print to the terminal with '--out -', or overwrite it with --force")
	}
	if err := os.WriteFile(options.out, []byte(text), 0o644); err != nil {
		return refuse(fmt.Sprintf("cannot write %s: %v", options.out, describeFSError(err)), "Pick a path you can write with --out, or use '--out -'")
	}
	say(env.stderr, "wrote %s: %d buckets, %s open; verdict: %s\n", options.out, len(plan.Kinds), planChoices(plan.OpenChoices), plan.Scorecard.Verdict)
	return nil
}

// closeQuietly closes a file opened for reading; a failed close of a read-only
// file loses nothing.
func closeQuietly(file *os.File) { _ = file.Close() }

// say writes chatter. A failed write to the terminal has nowhere better to be
// reported, so the error is dropped on purpose.
func say(out io.Writer, format string, args ...any) { _, _ = fmt.Fprintf(out, format, args...) }

func planChoices(count int) string {
	if count == 1 {
		return "1 choice"
	}
	return fmt.Sprintf("%d choices", count)
}

// planModelFromRing dials the ring with the connection flags dump and restore take
// (or uses env.database when a test supplies one) and reads the declarations of
// options.from.
func planModelFromRing(options planOptions, env planEnv) (*PlanModel, error) {
	ctx := env.ctx
	if ctx == nil {
		ctx = context.Background()
	}
	source := env.database
	if source == nil {
		client, _, exit := dialDriverForVerbUser(ctx, env.stderr, options.flagSet, options.connection)
		if client == nil {
			return nil, &planConnectError{exit: exit}
		}
		defer func() { _ = client.Close() }()
		source = ringPlanSource{client: client}
	}
	return planModelFromDatabase(ctx, source, planFromRequest{Database: options.from, MaxBuckets: options.maxBuckets, Count: options.count, Notice: env.stderr})
}

// planConnectError is a dial that failed after printing its own refusal, so the
// plan prints nothing more and exits with the dial's code.
type planConnectError struct{ exit int }

func (e *planConnectError) Error() string { return "could not connect" }
