package wire

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/transport"
)

// TestTheHorizonAnswerSaysWhatHappensNext is T-T1: since a log can be cut, LOG_BELOW_HORIZON is an answer an
// operator and a driver can meet in ordinary running. It names the copy, the slot and the database, says
// that the slot has to be copied whole and who serves it until then, and gives the command that shows it. A pair
// whose last record the cut removed has no oldest record to name, and the text says so.
// [BREAK: leave <seconds> and <bytes> in the template]
func TestTheHorizonAnswerSaysWhatHappensNext(t *testing.T) {
	check := func(t *testing.T, err error) string {
		t.Helper()
		if u32Code(err) != cluster.CodeLogBelowHorizon {
			t.Fatalf("SCENARIO NOT REACHED: the catch-up answered %v, want LOG_BELOW_HORIZON", err)
		}
		text := err.Error()
		// What the text must not promise: that the copy starts by itself (a reseed can be refused or loop),
		// that the slot is served meanwhile (false at one copy and when the node behind is the owner), and
		// "after" a position that is the first one wanted.
		for _, stale := range []string{"start by itself", "starts by itself", "until it finishes the slot is served by its other copies", "the records after"} {
			if strings.Contains(text, stale) {
				t.Fatalf("the text still says %q: %s", stale, text)
			}
		}
		for _, want := range []string{"cannot catch copy up", fmt.Sprintf("for slot %d of %d", u32Slot, u32DB), "from the log of source", "it needs the records from " + u32Pos(u32Epoch, 1).String() + " ",
			"copied whole", "a slot copy holds a copy of is served by its owner, and a slot copy owns is not served", "'status seeding'", belowHorizonMarker} {
			if !strings.Contains(text, want) {
				t.Errorf("the text %q does not say %q", text, want)
			}
		}
		if strings.ContainsAny(text, "<>") {
			t.Errorf("the text %q carries a placeholder nobody filled", text)
		}
		return text
	}

	t.Run("the source holds a later record of the slot", func(t *testing.T) {
		source := newU32Node(t, "source", nil)
		source.ownRun(u32Epoch, 5, 9) // 7:1 to 7:4 are gone
		_, err := source.rep.ServeCatchUp(context.Background(), CatchUpRequest{Node: "copy", Slot: u32Slot, DB: u32DB, From: u32Pos(u32Epoch, 1)})
		if text := check(t, err); !strings.Contains(text, "the log's oldest record for the slot is "+u32Pos(u32Epoch, 5).String()+".") {
			t.Errorf("the text %q does not name the oldest record 7:5", text)
		}
	})

	t.Run("the log was cut past the slot's last record", func(t *testing.T) {
		source := newU32Node(t, "source", nil)
		source.wal.SetMaxSegmentBytes(512)
		source.ownRun(u32Epoch, 1, 3)
		quiet := source.wal.LastSequence()
		for slot := uint16(100); slot < 200; slot++ {
			source.ownAppend(slot, u32Pos(u32Epoch, 1), cluster.Position{})
		}
		if err := source.wal.Truncate(source.wal.LastSequence() - 10); err != nil {
			t.Fatalf("cutting the log: %v", err)
		}
		if first, err := source.wal.FirstSequence(); err != nil || first <= quiet {
			t.Fatalf("SCENARIO NOT REACHED: the log starts at sequence %d (%v) after the cut, want it past the slot's last record at %d", first, err, quiet)
		}
		_, err := source.rep.ServeCatchUp(context.Background(), CatchUpRequest{Node: "copy", Slot: u32Slot, DB: u32DB, From: u32Pos(u32Epoch, 1)})
		want := "the log's oldest record for the slot is none (the log was cut past the slot's last record, " + u32Pos(u32Epoch, 3).String() + ")."
		if text := check(t, err); !strings.Contains(text, want) {
			t.Errorf("the text %q does not say %q", text, want)
		}
	})
}

// TestTheHorizonTextKeepsTheMarkerAPeerMatches is T-T2. Across the peer channel a source's answer arrives as
// its text without its code, and the copy recognises the horizon by one phrase of it. A copy on a build with
// the earlier text must still recognise a new source's answer, and the reverse, so the phrase stays whatever
// else the sentence says. [BREAK: reword the template's "the log's oldest record for the slot is"]
func TestTheHorizonTextKeepsTheMarkerAPeerMatches(t *testing.T) {
	text := cluster.CodeLogBelowHorizon.Text(cluster.CondLogBelowHorizon, map[string]string{
		"node": "n2", "slot": "17", "db": "app", "need_pos": "7:1", "oldest_pos": "7:5", "source": "n1",
	})
	if !strings.Contains(text, belowHorizonMarker) {
		t.Fatalf("the text %q lost the phrase %q a copy matches on", text, belowHorizonMarker)
	}
	if !isBelowHorizon(&transport.WireError{Message: text}) {
		t.Fatalf("a copy does not recognise the answer %q as the horizon when it arrives as text", text)
	}
}
