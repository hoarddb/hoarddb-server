package cli

import (
	"bytes"
	"context"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/config"
)

func withCLIDeprecations(t *testing.T, rows ...config.Deprecation) {
	t.Helper()
	saved := cliDeprecations
	cliDeprecations = func() []config.Deprecation { return rows }
	t.Cleanup(func() { cliDeprecations = saved })
}

func deprecatedRow(kind, surface, replacement string) config.Deprecation {
	return config.Deprecation{
		Surface: surface, Kind: kind, Since: "1.4", ShippedOn: "2027-01-10",
		RemovedIn: "1.5", RemovedAfter: "2027-04-10", Replacement: replacement,
	}
}

// TestADeprecatedFlagWarnsOnStderrBeforeItRuns: the CLI prints the one line on stderr at the use of a listed
// flag, for the session and for a verb's own flags, and prints nothing for a flag that is not listed.
func TestADeprecatedFlagWarnsOnStderrBeforeItRuns(t *testing.T) {
	withCLIDeprecations(t, deprecatedRow(config.KindCLIFlag, "--old-flag", "--new-flag"))
	for _, args := range [][]string{{"--old-flag", "-v"}, {"-old-flag=1", "-v"}} {
		var stdout, stderr bytes.Buffer
		RunMain(Invocation{Args: args, Stdout: &stdout, Stderr: &stderr, Getenv: func(string) string { return "" }})
		for _, part := range []string{"--old-flag", "--new-flag", "2027-04-10"} {
			if !strings.Contains(stderr.String(), part) {
				t.Errorf("args %v: stderr %q does not contain %q", args, stderr.String(), part)
			}
		}
	}
	var stdout, stderr bytes.Buffer
	RunMain(Invocation{Args: []string{"-v"}, Stdout: &stdout, Stderr: &stderr, Getenv: func(string) string { return "" }})
	if strings.Contains(stderr.String(), "Deprecated") {
		t.Errorf("a run with no deprecated flag warned: %q", stderr.String())
	}
}

// TestADeprecatedStatementWarnsOnStderrAndStillRuns: the statement is run as before; the warning goes to the
// session's warning writer, never into the result lines on stdout.
func TestADeprecatedStatementWarnsOnStderrAndStillRuns(t *testing.T) {
	withCLIDeprecations(t, deprecatedRow(config.KindCLIStatement, "show databases", "list databases"))
	var warnings bytes.Buffer
	session := NewRingSession(newU52Fake(), WithRingWarnings(&warnings))
	output, err := session.Execute(context.Background(), "show databases;")
	if err != nil {
		t.Fatalf("a deprecated statement was refused: %v", err)
	}
	if !strings.Contains(warnings.String(), "list databases") || !strings.Contains(warnings.String(), "2027-04-10") {
		t.Errorf("warning %q does not name the replacement and the date", warnings.String())
	}
	for _, line := range output.Lines {
		if strings.Contains(line, "Deprecated") {
			t.Errorf("the warning is in the result lines: %q", line)
		}
	}
	warnings.Reset()
	if _, err := session.Execute(context.Background(), "show buckets"); err == nil {
		t.Log("show buckets ran")
	}
	if warnings.Len() != 0 {
		t.Errorf("a statement that is not listed warned: %q", warnings.String())
	}
}

// TestDeprecatedCLISurfacesStillExist: a row stays until its removal ships, so every CLI statement and flag the
// table lists must still be one the CLI reads (the config keys and variables are checked in package config).
func TestDeprecatedCLISurfacesStillExist(t *testing.T) {
	for _, row := range config.Deprecations() {
		switch row.Kind {
		case config.KindCLIFlag:
			// A verb's own flag lives in a flag set built inside that verb; its guard is added with its row.
			if row.Verb == "" && !cliFlagExists(row.Surface) {
				t.Errorf("deprecated flag %s is no longer read by the CLI", row.Surface)
			}
		case config.KindCLIStatement:
			if !cliStatementIsAForm(row.Surface) {
				t.Errorf("deprecated statement %q is no longer in the grammar", row.Surface)
			}
		}
	}
	if !cliStatementIsAForm("show databases") || cliStatementIsAForm("frobnicate the databases") {
		t.Error("cliStatementIsAForm does not tell a statement of the grammar from one that is not")
	}
	if !cliFlagExists("--address") || !cliFlagExists("-v") || cliFlagExists("--no-such-flag") {
		t.Error("cliFlagExists does not tell a flag of the CLI from one that is not")
	}
}

// TestNoFlagWarningAfterTheDoubleDashOrUnderAnotherVerb: the CLI prints nothing for a deprecated flag name that
// is an argument after "--", or that belongs to another verb.
func TestNoFlagWarningAfterTheDoubleDashOrUnderAnotherVerb(t *testing.T) {
	withCLIDeprecations(t, config.Deprecation{
		Surface: "--old-flag", Kind: config.KindCLIFlag, Verb: "dump", Since: "1.4", ShippedOn: "2027-01-10",
		RemovedIn: "1.5", RemovedAfter: "2027-04-10", Replacement: "--new-flag",
	})
	for _, args := range [][]string{{"-v", "--", "--old-flag"}, {"restore", "--old-flag"}} {
		var stderr bytes.Buffer
		warnDeprecatedFlags(&stderr, args)
		if stderr.Len() != 0 {
			t.Errorf("args %v warned: %q", args, stderr.String())
		}
	}
	var stderr bytes.Buffer
	warnDeprecatedFlags(&stderr, []string{"dump", "--old-flag"})
	if !strings.Contains(stderr.String(), "--new-flag") {
		t.Errorf("the verb's own flag did not warn: %q", stderr.String())
	}
}

// TestAStatementRowIsMatchedByFormNameOnly: the CLI matches a row against the name of the form the line parsed
// to ("show buckets"), never against the words that follow it, so a row such as "show buckets in" would never
// warn. The guard refuses such a row, and this pins why.
func TestAStatementRowIsMatchedByFormNameOnly(t *testing.T) {
	if !cliStatementIsAForm("show buckets") || !cliStatementIsAForm("  SHOW  Buckets ") {
		t.Error("a form name is not recognised as one")
	}
	for _, longer := range []string{"show buckets in", "show buckets in app", "alter database app"} {
		if cliStatementIsAForm(longer) {
			t.Errorf("%q passes the guard but can never match: the CLI compares the form name only", longer)
		}
	}
	withCLIDeprecations(t, deprecatedRow(config.KindCLIStatement, "show buckets in", "list buckets in <database>"))
	var warnings bytes.Buffer
	session := NewRingSession(newU52Fake(), WithRingWarnings(&warnings))
	_, _ = session.Execute(context.Background(), "show buckets in app")
	if warnings.Len() != 0 {
		t.Errorf("a row longer than the form name warned: %q", warnings.String())
	}
}
