package cli

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"

	"github.com/hoarddb/hoarddb-bson/bson"
)

// planTraceFromProfileWord is the first word that runs the profiler converter.
const planTraceFromProfileWord = "trace-from-profile"

// planProfileUsage is printed for no file and for -h.
const planProfileUsage = `usage: hoarddb plan trace-from-profile <profile.bson|-> [--db <database>] [--out <file>|-] [--force]

Turns a profiler dump from MongoDB (a BSON file of system.profile documents) into an
access trace for 'hoarddb plan --trace'. It keeps the shape of each operation, never a
value: the operation, the collection, the fields it selects on, the sort and the page size.
Identical shapes become one line whose weight is how often it was recorded. An operation it
cannot describe is refused on stderr with its position in the file and the reason.

Examples:
  mongodump --db app --collection system.profile --out profile/
  hoarddb plan trace-from-profile profile/app/system.profile.bson > app.trace.jsonl
  hoarddb plan dump/ --trace app.trace.jsonl
`

// profileRefusalPrintLimit is how many refusals are printed one by one; the rest are
// counted by reason, because a profiler holds millions of repeats of one refusal.
const profileRefusalPrintLimit = 20

// planTraceOptions are the flags of `hoarddb plan trace-from-profile`.
type planTraceOptions struct {
	database, out string
	force         bool
}

// planTraceFromProfileFlags declares the subcommand's flags once, for parsing and for
// the help card, which walks them instead of retyping them.
func planTraceFromProfileFlags(fs *flag.FlagSet, options *planTraceOptions) {
	fs.StringVar(&options.database, "db", "", "convert only the operations of this database")
	fs.StringVar(&options.out, "out", "-", "trace file, or - for stdout")
	fs.BoolVar(&options.force, "force", false, "overwrite an existing --out file")
}

// runPlanTraceFromProfile implements `hoarddb plan trace-from-profile`.
func runPlanTraceFromProfile(args []string, env planEnv) int {
	var options planTraceOptions
	fs := flag.NewFlagSet("hoarddb plan trace-from-profile", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	planTraceFromProfileFlags(fs, &options)
	var paths []string
	for rest := args; len(rest) > 0; {
		if err := fs.Parse(rest); err != nil {
			if errors.Is(err, flag.ErrHelp) {
				say(env.stdout, "%s", planProfileUsage)
				return ExitOK
			}
			reportPlanRefusal(refuse("hoarddb plan trace-from-profile: "+err.Error(), "Run 'hoarddb plan trace-from-profile -h' for the flags"), false, env)
			return ExitUsage
		}
		rest = fs.Args()
		if len(rest) > 0 {
			paths, rest = append(paths, rest[0]), rest[1:]
		}
	}
	if len(paths) != 1 {
		say(env.stderr, "%s", planProfileUsage)
		return ExitUsage
	}
	if err := convertProfileFile(paths[0], options.database, options.out, options.force, env); err != nil {
		reportPlanRefusal(err, false, env)
		return ExitUsage
	}
	return ExitOK
}

// profileConversion is what one pass over the file found.
type profileConversion struct {
	perDatabase map[string]*profileGroups
	refusals    []profileRefusal
	documents   int
}

// convertProfileFile reads path, writes the trace to out and the refusals to stderr.
func convertProfileFile(path, onlyDB, out string, force bool, env planEnv) error {
	if out != "-" && !force {
		if _, err := os.Stat(out); err == nil {
			return refuse(fmt.Sprintf("%s exists, so it was left alone", out), "Pick another file with --out, print to the terminal with '--out -', or overwrite it with --force")
		}
	}
	conversion := &profileConversion{perDatabase: map[string]*profileGroups{}}
	visit := func(document bson.Raw) error { return conversion.add(document, onlyDB) }
	if err := eachProfileDocument(path, env.stdin, visit); err != nil {
		return err
	}
	groups, err := conversion.pick(onlyDB)
	if err != nil {
		return err
	}
	conversion.report(env.stderr)
	lines := groups.lines()
	if len(lines) == 0 {
		return refuse(fmt.Sprintf("no operation in %s could be turned into a trace line", path),
			"Check that it is a profile of the database you mean (--db), or write the trace by hand: 'hoarddb plan guide' describes the format")
	}
	return writeProfileTrace(lines, out, env)
}

// eachProfileDocument streams every document of path, or of stdin when path is "-".
func eachProfileDocument(path string, stdin io.Reader, visit func(bson.Raw) error) error {
	if path != "-" {
		_, err := planEachDocument(path, 0, visit)
		return err
	}
	reader := newBSONReader(stdin, readerStart{name: "standard input", totalBytes: -1})
	for {
		document, err := reader.Next()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("reading standard input: %w", err)
		}
		if err := visit(document.Doc); err != nil {
			return err
		}
	}
}

// add converts one profiler document and keeps its lines or its refusal.
func (c *profileConversion) add(document bson.Raw, onlyDB string) error {
	c.documents++
	lines, database, reason := profileLines(document, onlyDB)
	if reason != "" {
		c.refusals = append(c.refusals, profileRefusal{document: c.documents, reason: reason})
		return nil
	}
	if len(lines) == 0 {
		return nil
	}
	if c.perDatabase[database] == nil {
		c.perDatabase[database] = &profileGroups{}
	}
	for _, line := range lines {
		if err := c.perDatabase[database].add(line); err != nil {
			return err
		}
	}
	return nil
}

// pick chooses the one database the trace is about. A profile of several
// databases needs --db, because a trace names collections, not databases.
func (c *profileConversion) pick(onlyDB string) (*profileGroups, error) {
	names := make([]string, 0, len(c.perDatabase))
	for name := range c.perDatabase {
		names = append(names, name)
	}
	slices.Sort(names)
	switch len(names) {
	case 0:
		return &profileGroups{}, nil
	case 1:
		return c.perDatabase[names[0]], nil
	}
	return nil, refuse(fmt.Sprintf("the profile holds operations of %d databases (%s), and a trace names collections, not databases", len(names), strings.Join(names, ", ")),
		"Pick one with --db, as in 'hoarddb plan trace-from-profile "+"profile.bson --db "+names[0]+"'")
}

// report prints the refusals, the first few by position and the rest by reason.
func (c *profileConversion) report(stderr io.Writer) {
	counts := map[string]int{}
	var reasons []string
	for index, refusal := range c.refusals {
		if counts[refusal.reason] == 0 {
			reasons = append(reasons, refusal.reason)
		}
		counts[refusal.reason]++
		if index < profileRefusalPrintLimit {
			say(stderr, "profile document %d: refused: %s\n", refusal.document, refusal.reason)
		}
	}
	if extra := len(c.refusals) - profileRefusalPrintLimit; extra > 0 {
		say(stderr, "... and %d more refused; by reason:\n", extra)
		for _, reason := range reasons {
			say(stderr, "  %d x %s\n", counts[reason], reason)
		}
	}
	say(stderr, "read %d profiler documents; refused %d. A refused operation is missing from the trace, which can only make the verdict kinder.\n", c.documents, len(c.refusals))
}

// writeProfileTrace writes one JSON object per line to stdout or a new file.
func writeProfileTrace(lines []TraceLine, out string, env planEnv) error {
	var text strings.Builder
	for _, line := range lines {
		encoded, err := json.Marshal(line)
		if err != nil {
			return fmt.Errorf("encode a trace line: %w", err)
		}
		text.Write(encoded)
		text.WriteByte('\n')
	}
	if out == "-" {
		if _, err := io.WriteString(env.stdout, text.String()); err != nil {
			return fmt.Errorf("write the trace: %w", err)
		}
		return nil
	}
	if err := os.WriteFile(out, []byte(text.String()), 0o644); err != nil {
		return refuse(fmt.Sprintf("cannot write %s: %v", out, describeFSError(err)), "Pick a path you can write with --out, or use '--out -'")
	}
	say(env.stderr, "wrote %s: %d trace lines\n", out, len(lines))
	return nil
}
