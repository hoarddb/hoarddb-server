package cli

import (
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"
)

// Step 0 of the ingest-build record: characterisation tests. Each pins a
// fact the ingest design rests on, so a server change that breaks one fails a
// test with a name instead of silently changing what ingest does. They pass on
// today's tree; each comment names the spec section it defends.

// TestCharExtJSONDropsTrailingContent defends ingest-spec.md §4.3: the
// Extended JSON decoder reports success after the first value, so the reader
// must validate one value per line itself.
func TestCharExtJSONDropsTrailingContent(t *testing.T) {
	for _, line := range []string{`{"a":1}{"b":2}`, `{"a":1} trailing`, `{"a":1,"a":2}`} {
		var decoded bson.M
		if err := bson.UnmarshalExtJSON([]byte(line), false, &decoded); err != nil {
			t.Errorf("UnmarshalExtJSON(%q) = %v; the pinned behaviour is silent success — if the decoder now refuses, the strict pre-validation may be simplified", line, err)
		}
	}
}
