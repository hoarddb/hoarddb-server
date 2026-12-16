package wire

import (
	"fmt"
	"strings"
	"time"

	"github.com/hoarddb/hoarddb-server/storage"
)

// cutHolderNames describes the bounds that hold the cut point, for the sentences of the cut.
func cutHolderNames(holders []LogHolder, databaseName func(uint64) string) string {
	names := make([]string, len(holders))
	for i, holder := range holders {
		names[i] = describeHolder(holder, databaseName)
	}
	return strings.Join(names, "; and by ")
}

// formatLogCutDone is the one sentence an operator reads after a cut: what went, what the log holds now, what
// holds the rest, and how many idle slots were passed over.
func formatLogCutDone(outcome LogCutOutcome, retained storage.WALRetention, databaseName func(uint64) string) string {
	var text strings.Builder
	fmt.Fprintf(&text, "log cut: removed %s (%s) below log sequence %d; the log now holds %s in %s.",
		count(outcome.Removed, "segment"), logBytes(outcome.Bytes), outcome.CutAt, logBytes(retained.Bytes), count(retained.Segments, "segment"))
	if len(outcome.Holders) > 0 {
		fmt.Fprintf(&text, " The rest is held by %s.", cutHolderNames(outcome.Holders, databaseName))
	}
	if outcome.QuietPassed > 0 {
		verb := "were"
		if outcome.QuietPassed == 1 {
			verb = "was"
		}
		fmt.Fprintf(&text, " %s %s passed over.", count(outcome.QuietPassed, "idle slot"), verb)
	}
	if outcome.WalkMessages > 0 {
		fmt.Fprintf(&text, " The other copies of this node's slots were asked first: %s, %s, %s.",
			count(outcome.WalkMessages, "message"), count(outcome.WalkPositions, "position"), walkTook(outcome.WalkTook))
	}
	text.WriteString(" The cut ran once; create ring/CUT_LOG_ONCE under the data directory to run it again.")
	return text.String()
}

// formatLogCutNothing is the sentence of an attempt that found no segment below the cut point.
func formatLogCutNothing(outcome LogCutOutcome, retained storage.WALRetention, databaseName func(uint64) string) string {
	var text strings.Builder
	fmt.Fprintf(&text, "log cut: nothing lies below log sequence %d", outcome.CutAt)
	if len(outcome.Holders) > 0 {
		fmt.Fprintf(&text, ", which is held by %s", cutHolderNames(outcome.Holders, databaseName))
	}
	fmt.Fprintf(&text, ". The log holds %s in %s. The cut stays armed.", logBytes(retained.Bytes), count(retained.Segments, "segment"))
	return text.String()
}

// walkTook writes how long a walk took: 134 ms, 2.4 s.
func walkTook(took time.Duration) string {
	if took < time.Second {
		return fmt.Sprintf("%d ms", took.Milliseconds())
	}
	return fmt.Sprintf("%.1f s", took.Seconds())
}

// positionStateWord is what a copy answered for a slot it gave no ready position for.
func positionStateWord(state uint8) string {
	switch state {
	case PositionBatchReplaying:
		return "replaying its log after a restart"
	case PositionStateSeeding:
		return "seeding"
	case PositionStateRetired:
		return "retired"
	case PositionStateRetiring:
		return "retiring"
	}
	return fmt.Sprintf("state %d", state)
}

// text is the operator's sentence for the refusal that stopped a walk: it names the member, the slot and the
// database, and what makes the cut run.
func (r *walkRefusal) text(databaseName func(uint64) string) string {
	database := databaseName(r.db)
	switch r.rule {
	case walkMemberDown:
		return memberDownText(r.node)
	case walkNoAnswer:
		return fmt.Sprintf(cutNotRun+"Node %s did not answer for the slots of database %s it holds copies of (%v). It runs by itself when %s answers; 'nodes' shows whether %s is up.",
			r.node, database, r.err, r.node, r.node)
	case walkNotReady:
		return fmt.Sprintf(cutNotRun+"Node %s did not give a ready position for slot %d of database %s (it answered: %s). It runs by itself when %s serves the slot again; 'status seeding' on %s shows it.",
			r.node, r.slot, database, positionStateWord(r.state), r.node, r.node)
	case walkBehind:
		return fmt.Sprintf(cutNotRun+"Node %s holds slot %d of database %s at position %s and this node at %s. It runs by itself when %s has caught up; 'status seeding' on %s shows it.",
			r.node, r.slot, database, r.theirs, r.ours, r.node, r.node)
	case walkUnknownDatabase:
		if r.dropped {
			return fmt.Sprintf(cutNotRun+"This node still holds slot %d of database #%d, which was dropped. It runs by itself once the dropped database's slots are gone from this node.", r.slot, r.db)
		}
		return fmt.Sprintf(cutNotRun+"This node holds slot %d of database #%d, which its cluster state does not know yet, so it cannot say who else holds the slot. "+
			"It runs by itself once this node has caught up; 'nodes' shows each member's state.", r.slot, r.db)
	default:
		return fmt.Sprintf(cutNotRun+"The other copies were not all asked within %g s; the last question went to node %s about database %s. It is tried again at the next retention tick; 'nodes' shows whether %s is up.",
			r.bound.Seconds(), r.node, database, r.node)
	}
}
