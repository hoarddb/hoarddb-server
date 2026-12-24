package wire

import (
	"fmt"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// drainFacts is what the stop's log lines are built from: aggregates and copy ids, never a pair.
type drainFacts struct {
	node    string
	budget  time.Duration
	pairs   int
	perCopy map[string]int
	// refusal is the code this node refuses new writes with while it drains (Writer.StoppingCode).
	refusal cluster.Code
}

// mostLacking is the copy that lacks the most pairs, the lowest id on a tie so the line is stable.
func (facts drainFacts) mostLacking() (copyID string, lacking int) {
	for id, count := range facts.perCopy {
		if count > lacking || (count == lacking && id < copyID) {
			copyID, lacking = id, count
		}
	}
	return copyID, lacking
}

// pairsOf words a pair count: "1 pair", "7 pairs".
func pairsOf(count int) string {
	if count == 1 {
		return "1 pair"
	}
	return fmt.Sprintf("%d pairs", count)
}

// pairsAre is pairsOf with the verb: "1 pair is", "7 pairs are".
func pairsAre(count int) string {
	if count == 1 {
		return "1 pair is"
	}
	return fmt.Sprintf("%d pairs are", count)
}

func (facts drainFacts) others() int {
	return len(facts.perCopy) - 1
}

// drainStartedLine is L1: the flag is set and pairs are owed.
func drainStartedLine(facts drainFacts) string {
	copyID, _ := facts.mostLacking()
	also := ""
	switch others := facts.others(); {
	case others == 1:
		also = " (1 other copy lacks some too)"
	case others > 1:
		also = fmt.Sprintf(" (%d other copies lack some too)", others)
	}
	return fmt.Sprintf("stop: draining. %s this node owns are not yet on %s%s. This node refuses new writes with %s until they are, for at most %d ms",
		pairsOf(facts.pairs), copyID, also, facts.refusal, facts.budget.Milliseconds())
}

// drainProgressLine is L2, every second of the wait.
func drainProgressLine(facts drainFacts, left time.Duration) string {
	copyID, lacking := facts.mostLacking()
	return fmt.Sprintf("stop: draining: %s still behind, %s lacks %d of them, %d s left",
		pairsOf(facts.pairs), copyID, lacking, int(left.Round(time.Second).Seconds()))
}

// drainedLine is L3: the wait ended with nothing owed.
func drainedLine(facts drainFacts, took time.Duration) string {
	return fmt.Sprintf("stop: drained: every copy holds what this node acknowledged (%s, %d ms)", pairsOf(facts.pairs), took.Milliseconds())
}

// drainBoundLine is L4: the deadline passed, or stop_drain_ms is 0.
func drainBoundLine(facts drainFacts) string {
	copyID, lacking := facts.mostLacking()
	return fmt.Sprintf("stop: did not drain: %s not on %s. Writes acknowledged with fewer copies than asked on those pairs exist only on this node until it is back. Run 'status' on %s and wait for 'Catch-up: 0 pairs behind' before stopping %s again",
		pairsAre(lacking), copyID, copyID, facts.node)
}

// drainUncheckedLine is L5: the node had not finished checking its copies.
func drainUncheckedLine() string {
	return "stop: this node had not finished checking its copies since it started, so it cannot say what they lack. After a start, wait for 'Catch-up: 0 pairs behind' on this node before stopping it"
}

// drainUnansweringLine is L6: what is left is on a copy that cannot answer.
func drainUnansweringLine(facts drainFacts) string {
	copyID, _ := facts.mostLacking()
	return fmt.Sprintf("stop: not draining %s: %s is not answering (the failure breaker marked it). Bring %s back first: 'nodes' shows it, then stop %s again",
		pairsOf(facts.pairs), copyID, copyID, facts.node)
}
