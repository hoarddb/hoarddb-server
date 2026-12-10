package cluster

import "testing"

// TestArticledPutsTheArticleBeforeATypeName: every refusal text that names a
// BSON type builds its phrase with Articled, so "embedded document" and "int64"
// take "an" (BUG-1017).
func TestArticledPutsTheArticleBeforeATypeName(t *testing.T) {
	for _, c := range []struct{ name, want string }{
		{"embedded document", "an embedded document"},
		{"int64", "an int64"},
		{"int32", "an int32"},
		{"string", "a string"},
		{"bool", "a bool"},
		{"object", "an object"},
		{"array", "an array"},
		{"uuid", "a uuid"},
	} {
		if got := Articled(c.name); got != c.want {
			t.Errorf("Articled(%q) = %q, want %q", c.name, got, c.want)
		}
	}
}
