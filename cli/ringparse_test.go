package cli

import (
	"regexp"
	"testing"
)

// TestAlterClusterStatementParses: 'alter cluster { stale_reads: on }' and '... off' parse to
// the alter cluster statement with the word given, and a value that is not on or off is refused with a
// text that names both words, the way the statement is written.
func TestAlterClusterStatementParses(t *testing.T) {
	for line, want := range map[string]string{
		"alter cluster { stale_reads: on }":  "on",
		"alter cluster { stale_reads: off }": "off",
		"ALTER CLUSTER {stale_reads:OFF};":   "off",
	} {
		st, err := Parse(line, "")
		if err != nil {
			t.Fatalf("%q does not parse: %v", line, err)
		}
		if st.Verb != "alter cluster" {
			t.Fatalf("%q parses as %q, want alter cluster", line, st.Verb)
		}
		if arg, ok := st.Arg("stale_reads"); !ok || arg.Text != want {
			t.Fatalf("%q carries stale_reads %+v (%v), want %q", line, arg, ok, want)
		}
	}
	_, err := Parse("alter cluster { stale_reads: 5 }", "")
	if err == nil {
		t.Fatal("'alter cluster { stale_reads: 5 }' parses")
	}
	for _, word := range []string{`\bon\b`, `\boff\b`, `stale_reads`} {
		if !regexp.MustCompile(word).MatchString(err.Error()) {
			t.Errorf("the refusal of stale_reads: 5 does not name %s: %v", word, err)
		}
	}
}
