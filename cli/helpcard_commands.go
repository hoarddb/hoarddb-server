package cli

import (
	"flag"
	"fmt"
	"slices"
	"strings"
	"time"
)

// helpCommand is one standalone verb with its flags: the part of the card for
// `hoarddb dump --db app`, as helpStatement is for `list in app.users`.
type helpCommand struct {
	// ID is "cli." and the verb with spaces turned into hyphens, so it cannot meet
	// a statement id ('form.…', 'store.…').
	ID   string `json:"id"`
	Verb string `json:"verb"`
	// Examples are runnable command lines taken from the verb's own help text, the
	// headline first; the same field a statement carries.
	Examples []string `json:"examples"`
	// Flags are every flag the verb's own flag set declares, sorted by name.
	Flags []helpFlag `json:"flags"`
}

// helpFlag is one flag as the verb's flag set declares it.
type helpFlag struct {
	Name string `json:"name"`
	// Kind is boolean, integer, string, or list for a flag that repeats.
	Kind  string `json:"kind"`
	Usage string `json:"usage"`
	// Default is the flag's own default text, empty when it is the zero value.
	Default string `json:"default,omitempty"`
}

// helpDumpOutDefault is how the card shows dump's --out default, which the verb
// names for the second the run starts (ringDefaultDumpName). The card prints the
// pattern, so two builds print the same bytes.
const helpDumpOutDefault = "hoarddb-<UTC time>.hoarddump"

// helpVerbFlagSets lists the verbs whose flags the card carries, each building the
// flag set the verb itself parses with. The verbs left out are named, with the
// reason, in TestHelpJSONNamesEveryVerbOrSaysWhyNot.
var helpVerbFlagSets = []struct {
	verb string
	// example is a line from the verb's usage text; TestHelpJSONCommandExamples...
	// runs its flags through flags().
	example string
	flags   func() *flag.FlagSet
}{
	{"dump", "hoarddb dump --db app --out app.hoarddump", func() *flag.FlagSet {
		fs := flag.NewFlagSet("dump", flag.ContinueOnError)
		registerRingDumpFlags(fs, time.Time{})
		return fs
	}},
	{"restore", "hoarddb restore app.hoarddump --db app --as app_restored", func() *flag.FlagSet {
		fs := flag.NewFlagSet("restore", flag.ContinueOnError)
		registerRingRestoreFlags(fs)
		return fs
	}},
	{"ingest", "hoarddb ingest users.bson --into app.users --dry-run", func() *flag.FlagSet {
		fs := flag.NewFlagSet("ingest", flag.ContinueOnError)
		registerRingIngestFlags(fs)
		return fs
	}},
	{"seed", "hoarddb seed all --database demo --insecure", func() *flag.FlagSet {
		fs := flag.NewFlagSet("seed", flag.ContinueOnError)
		registerSeedFlags(fs)
		return fs
	}},
	{"plan", "hoarddb plan dump/ --trace app.trace.jsonl --out -", func() *flag.FlagSet { return planFlagSet(&planOptions{}, new(string)) }},
	{"plan trace-from-profile", "hoarddb plan trace-from-profile profile/app/system.profile.bson", func() *flag.FlagSet {
		fs := flag.NewFlagSet("plan trace-from-profile", flag.ContinueOnError)
		planTraceFromProfileFlags(fs, &planTraceOptions{})
		return fs
	}},
	{"hoarddb", "hoarddb -insecure --db app -f setup.hql", func() *flag.FlagSet {
		fs := flag.NewFlagSet("hoarddb", flag.ContinueOnError)
		registerGlobalFlags(fs)
		return fs
	}},
}

// helpCommands walks every flag set in helpVerbFlagSets, sorted by id.
func helpCommands() []helpCommand {
	commands := make([]helpCommand, 0, len(helpVerbFlagSets))
	for _, entry := range helpVerbFlagSets {
		command := helpCommand{ID: "cli." + strings.ReplaceAll(entry.verb, " ", "-"), Verb: entry.verb, Examples: []string{entry.example}, Flags: []helpFlag{}}
		entry.flags().VisitAll(func(declared *flag.Flag) {
			if declared.Name == retiredTokenFlagName {
				return // a flag that only refuses is not one an agent may pass
			}
			shown := helpFlag{Name: declared.Name, Kind: helpFlagKind(declared.Value), Usage: declared.Usage}
			if declared.DefValue != "" && declared.DefValue != "0" && declared.DefValue != "false" {
				shown.Default = declared.DefValue
			}
			if entry.verb == "dump" && declared.Name == "out" {
				shown.Default = helpDumpOutDefault
			}
			command.Flags = append(command.Flags, shown)
		})
		commands = append(commands, command)
	}
	slices.SortFunc(commands, func(a, b helpCommand) int { return strings.Compare(a.ID, b.ID) })
	return commands
}

// helpFlagKind names a flag's value type for a reader. The flag package's own
// values are named by what they hold; every other value in this package (a pin, a
// member address, a database name) is one a flag repeats, which is why it is a list.
func helpFlagKind(value flag.Value) string {
	if boolean, ok := value.(interface{ IsBoolFlag() bool }); ok && boolean.IsBoolFlag() {
		return "boolean"
	}
	switch fmt.Sprintf("%T", value) {
	case "*flag.intValue", "*flag.int64Value", "*flag.uintValue", "*flag.uint64Value":
		return "integer"
	case "*flag.stringValue":
		return "string"
	default:
		return "list"
	}
}
