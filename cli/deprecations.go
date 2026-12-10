package cli

import (
	"flag"
	"fmt"
	"io"
	"strings"

	"github.com/hoarddb/hoarddb-server/config"
)

// cliDeprecations reads the deprecation table; a test swaps it.
var cliDeprecations = config.Deprecations

// warnDeprecatedFlags prints the warning of each deprecated flag in args, once, before the command
// runs. The scan is by token so the verbs' own flags are covered without each verb knowing the table.
func warnDeprecatedFlags(stderr io.Writer, args []string) {
	for _, deprecated := range config.DeprecatedFlagsIn(cliDeprecations(), args) {
		_, _ = fmt.Fprintln(stderr, config.Warning(deprecated))
	}
}

// warnIfDeprecated prints the warning when statement is one the table lists. The statement still
// runs: a deprecated surface keeps working until its removal ships. A row is matched against the form's
// name (Statement.Verb) only, so a statement row must be a form name.
func (s *RingSession) warnIfDeprecated(statement Statement) {
	if s.warnings == nil {
		return
	}
	if deprecated, listed := config.DeprecatedStatementIn(cliDeprecations(), statement.Verb); listed {
		_, _ = fmt.Fprintln(s.warnings, config.Warning(deprecated))
	}
}

// cliStatementIsAForm reports whether surface is the name of a form of the ring grammar ("show buckets"),
// for the guard that no deprecated statement was removed before its time. A row must be a form name
// because warnIfDeprecated compares it with Statement.Verb: a longer row ("show buckets in") would pass
// a looser check and then never match, so the deprecation would go unwarned.
func cliStatementIsAForm(surface string) bool {
	name := strings.Join(strings.Fields(strings.ToLower(surface)), " ")
	for _, form := range ringForms {
		if form.Verb == name {
			return true
		}
	}
	return false
}

// cliFlagExists reports whether surface is a flag of the session. A verb's own flag is not covered:
// a row naming one adds its flag set here in the same commit.
func cliFlagExists(surface string) bool {
	flags := flag.NewFlagSet("hoarddb", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	registerGlobalFlags(flags)
	return flags.Lookup(strings.TrimLeft(surface, "-")) != nil
}
