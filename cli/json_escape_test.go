package cli

import (
	"strings"
	"testing"
)

// TestJSONOutputKeepsAngleBracketsAndAmpersands pins BUG-0909: encoding/json escapes <, > and & as
// <, > and & unless the encoder says otherwise, so the id u21>u7 was printed as
// u21>u7 although the stored id has a plain '>'.
func TestJSONOutputKeepsAngleBracketsAndAmpersands(t *testing.T) {
	document := map[string]interface{}{"_id_": "u21>u7", "Note": "a<b & c", "From": "u21"}
	for name, rendered := range map[string]string{
		"jsonLine":              jsonLine(document, false),
		"jsonLine extended":     jsonLine(document, true),
		"formatDocument pretty": formatDocument(document, false, true, nil),
		"objectLine":            objectLine(document, []string{"Note", "_id_"}),
	} {
		for _, want := range []string{"u21>u7", "a<b & c"} {
			if strings.Contains(rendered, want) {
				continue
			}
			t.Errorf("%s: %q lacks %q (escaped?)", name, rendered, want)
		}
		if strings.Contains(rendered, `\u003`) || strings.Contains(rendered, "\\u00"+"26") {
			t.Errorf("%s: %q holds an HTML escape", name, rendered)
		}
	}
	if got := string(mustPlainJSON(t, "x>y")); got != `"x>y"` {
		t.Errorf("plainJSON(%q) = %s", "x>y", got)
	}
}

func mustPlainJSON(t *testing.T, v any) []byte {
	t.Helper()
	encoded, err := plainJSON(v)
	if err != nil {
		t.Fatal(err)
	}
	return encoded
}
