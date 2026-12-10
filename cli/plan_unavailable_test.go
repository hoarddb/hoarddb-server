package cli

import (
	"strings"
	"testing"
)

// TestPlanUnavailableMatchesTheGrammar keeps every "not available yet" sentence the plan prints
// honest. The refusal of an index lives in RingSession.createBucket and RingSession.alterBucket
// (cli/ringexec.go, ringUnbuiltRefusal), a field word the grammar does not read is refused by
// Parse (cli/ringparse.go, ringMatcher), and each probe goes through RingSession.Execute, the
// path the shell uses, on the in-memory fake. A probe that runs means the plan is out of date.
func TestPlanUnavailableMatchesTheGrammar(t *testing.T) {
	for _, entry := range planUnavailableTable {
		session, _ := u52Session()
		if _, err := u52Run(session, append([]string{"create database app", "use app"}, entry.Setup...)...); err != nil {
			t.Fatalf("%s: setup refused: %v", entry.ID, err)
		}
		_, err := u52Run(session, entry.Probe)
		if err == nil {
			t.Errorf("plan says %q is not available yet, but the grammar now accepts it: update cli/plan* and docs/user/plan.md (agent-workflow.md, \"the plan question\"), then remove the entry", entry.ID)
		}
	}
}

// TestPlanUnavailableTableIsComplete checks the entries the plan code looks up exist and carry
// a probe.
func TestPlanUnavailableTableIsComplete(t *testing.T) {
	for _, id := range []string{planUnavailableIndex, planUnavailableUnique} {
		entry := planUnavailableEntry(id)
		if entry.ID != id || entry.Name == "" || strings.TrimSpace(entry.Probe) == "" {
			t.Errorf("table entry %q is missing or has no name or probe: %+v", id, entry)
		}
	}
}
