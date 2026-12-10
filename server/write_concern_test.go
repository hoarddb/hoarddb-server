package server

import (
	"errors"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"
)

// TestWriteConcernBothSpellingsAreAccepted pins the field-name tolerance of
// frameMeta so the refusal fix cannot lose it: `write_concern` and
// `writeconcern` reach the same level.
func TestWriteConcernBothSpellingsAreAccepted(t *testing.T) {
	for _, field := range []string{"write_concern", "writeconcern"} {
		payload, err := bson.Marshal(bson.M{field: "majority"})
		if err != nil {
			t.Fatalf("marshal %s: %v", field, err)
		}
		level, err := decodeFrameMeta(payload).writeConcern()
		if err != nil || level != WcMajority {
			t.Errorf("field %q decoded to level %d (err=%v), want majority (%d)", field, level, err, WcMajority)
		}
	}
}

// TestParseWriteConcernRejectsUnknown: a string that is not a write concern is
// an error naming the accepted values, and the accepted spellings still parse.
func TestParseWriteConcernRejectsUnknown(t *testing.T) {
	for _, unknown := range []string{"majorty", "quorum", "2", "ALL!", "on e"} {
		_, err := ParseWriteConcern(unknown)
		if !errors.Is(err, ErrUnknownWriteConcern) {
			t.Errorf("ParseWriteConcern(%q) error = %v, want ErrUnknownWriteConcern", unknown, err)
			continue
		}
		if !strings.Contains(err.Error(), "majority") {
			t.Errorf("refusal for %q does not list the accepted values: %v", unknown, err)
		}
	}
	accepted := map[string]WriteConcernLevel{
		"1": WcOne, "one": WcOne, " ONE ": WcOne, "majority": WcMajority, "Majority": WcMajority,
		"all": WcAll, "all_nodes": WcAll,
	}
	for spelling, want := range accepted {
		if got, err := ParseWriteConcern(spelling); err != nil || got != want {
			t.Errorf("ParseWriteConcern(%q) = %d, %v; want %d", spelling, got, err, want)
		}
	}
}
