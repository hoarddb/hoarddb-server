package config

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func TestWarningNamesTheThingTheReplacementAndTheDate(t *testing.T) {
	row := validRow()
	got := Warning(row)
	for _, part := range []string{"storage.old_setting", "config key", "storage.new_setting", "1.5", "2027-04-10"} {
		if !strings.Contains(got, part) {
			t.Errorf("warning %q does not contain %q", got, part)
		}
	}
	if strings.Contains(got, "\n") {
		t.Errorf("warning is more than one line: %q", got)
	}
}

// TestADeprecatedKeyThatIsARealFieldStillAppliesAndIsReported: a deprecated key stays a field of Config until
// its removal ships, so the file loads and the value applies as before, and the key is reported for the log.
func TestADeprecatedKeyThatIsARealFieldStillAppliesAndIsReported(t *testing.T) {
	row := validRow()
	row.Surface, row.Replacement = "logging.level", "logging.verbosity"
	withDeprecations(t, []Deprecation{row})
	file := filepath.Join(t.TempDir(), "listed.yml")
	if err := os.WriteFile(file, []byte("logging:\n  level: debug\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	loaded, err := Load(file)
	if err != nil {
		t.Fatalf("a deprecated key that is a real field was refused: %v", err)
	}
	if loaded.Logging.Level != "debug" {
		t.Fatalf("the deprecated setting did not apply: level = %q", loaded.Logging.Level)
	}
	inUse, err := DeprecatedSettingsInUse(file, func(string) string { return "" })
	if err != nil || !reflect.DeepEqual(inUse, []Deprecation{row}) {
		t.Fatalf("in use = %v, %v; want the one row", inUse, err)
	}
	unset := filepath.Join(filepath.Dir(file), "unset.yml")
	if err := os.WriteFile(unset, []byte("logging:\n  format: json\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if inUse, err = DeprecatedSettingsInUse(unset, func(string) string { return "" }); err != nil || len(inUse) != 0 {
		t.Fatalf("a file that does not set it reported %v, %v", inUse, err)
	}
}

// TestAListedKeyThatIsNotAFieldIsStillRefused: a row never makes an unknown key acceptable, because
// accepting it would drop its value while the warning says the setting still works.
func TestAListedKeyThatIsNotAFieldIsStillRefused(t *testing.T) {
	row := validRow()
	row.Surface = "storage.old_setting"
	withDeprecations(t, []Deprecation{row})
	file := filepath.Join(t.TempDir(), "listed.yml")
	if err := os.WriteFile(file, []byte("storage:\n  old_setting: 5\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Load(file); err == nil || !strings.Contains(err.Error(), "unknown key") {
		t.Fatalf("Load = %v, want the unknown-key refusal", err)
	}
}

func TestADeprecatedVariableIsReportedOnlyWhenSet(t *testing.T) {
	row := validRow()
	row.Kind, row.Surface, row.Replacement = KindEnvVar, "HOARDDB_OLD_THING", "HOARDDB_NEW_THING"
	withDeprecations(t, []Deprecation{row})
	set := func(name string) string {
		if name == "HOARDDB_OLD_THING" {
			return "1"
		}
		return ""
	}
	inUse, err := DeprecatedSettingsInUse("", set)
	if err != nil || !reflect.DeepEqual(inUse, []Deprecation{row}) {
		t.Fatalf("set variable: in use = %v, %v", inUse, err)
	}
	inUse, err = DeprecatedSettingsInUse("", func(string) string { return "" })
	if err != nil || len(inUse) != 0 {
		t.Fatalf("unset variable: in use = %v, %v", inUse, err)
	}
}

func TestCLIStatementAndFlagLookup(t *testing.T) {
	statement := validRow()
	statement.Kind, statement.Surface, statement.Replacement = KindCLIStatement, "show buckets", "list buckets in <database>"
	flagRow := validRow()
	flagRow.Kind, flagRow.Surface, flagRow.Replacement = KindCLIFlag, "--old-flag", "--new-flag"
	withDeprecations(t, []Deprecation{statement, flagRow})

	for _, line := range []string{"show buckets in app;", "  SHOW   Buckets", "show buckets"} {
		if got, ok := DeprecationForCLIStatement(line); !ok || got != statement {
			t.Errorf("statement %q: got %v, %v", line, got, ok)
		}
	}
	for _, line := range []string{"show databases", "show bucketsfoo", ""} {
		if _, ok := DeprecationForCLIStatement(line); ok {
			t.Errorf("statement %q matched", line)
		}
	}
	if got := DeprecatedCLIFlagsIn([]string{"dump", "-old-flag=3", "--out", "x"}); !reflect.DeepEqual(got, []Deprecation{flagRow}) {
		t.Errorf("flags = %v", got)
	}
	if got := DeprecatedCLIFlagsIn([]string{"dump", "--out", "--old-flagged"}); len(got) != 0 {
		t.Errorf("a longer flag matched: %v", got)
	}
}

// TestAFlagWarnsOnlyForItsVerbAndNeverAfterTheDoubleDash: a row with a Verb matches only that verb's
// arguments, a row without one is a global flag and matches under any verb, and everything after "--" is a
// value, not a flag.
func TestAFlagWarnsOnlyForItsVerbAndNeverAfterTheDoubleDash(t *testing.T) {
	global := validRow()
	global.Kind, global.Surface, global.Replacement = KindCLIFlag, "--old-flag", "--new-flag"
	perVerb := validRow()
	perVerb.Kind, perVerb.Surface, perVerb.Verb, perVerb.Replacement = KindCLIFlag, "--old-dump-flag", "dump", "--new-dump-flag"
	rows := []Deprecation{global, perVerb}
	cases := []struct {
		name string
		args []string
		want []Deprecation
	}{
		{"global flag, no verb", []string{"--old-flag"}, []Deprecation{global}},
		{"global flag under a verb", []string{"restore", "--old-flag"}, []Deprecation{global}},
		{"verb flag under its verb", []string{"dump", "--old-dump-flag"}, []Deprecation{perVerb}},
		{"verb flag under another verb", []string{"restore", "--old-dump-flag"}, nil},
		{"verb flag with no verb", []string{"--old-dump-flag"}, nil},
		{"after the double dash", []string{"-v", "--", "--old-flag"}, nil},
		{"before the double dash", []string{"--old-flag", "--", "x"}, []Deprecation{global}},
	}
	for _, tc := range cases {
		if got := DeprecatedFlagsIn(rows, tc.args); !reflect.DeepEqual(got, tc.want) {
			t.Errorf("%s: %v gave %v, want %v", tc.name, tc.args, got, tc.want)
		}
	}
}
