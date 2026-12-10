package harness

import (
	"testing"
	"time"
)

// TestNoScheduleLeavesAKilledNodeDownLongerThanTheLimitAtItsEnd: the generator keeps a killed node
// out for at most a third of dead_ms, because a member down past dead_ms is committed dead and
// needs replace-node, which a random walk must not reach. The check ran only when a step was
// drawn, so a node killed in the last steps stayed down through the 2*hold run-in before the settle
// restarted it: seed 611339109 kills n3 at 2.732s and settles at 4.72s, 1.99s down against a limit
// of 1s, and on a slow VM the reopen then took it past dead_ms (BUG-1095). [BREAK: Duration is
// cursor + 2*hold whatever is still killed]
func TestNoScheduleLeavesAKilledNodeDownLongerThanTheLimitAtItsEnd(t *testing.T) {
	limit := time.Duration(P1["dead_ms"]) * time.Millisecond / 3
	seeds := []int64{611339109}
	for seed := int64(1); seed <= 300; seed++ {
		seeds = append(seeds, seed)
	}
	for _, seed := range seeds {
		for _, s := range []Schedule{NewWideSchedule(seed, 2, 14, P1), NewSchedule(seed, 3, 2, 14, P1)} {
			killedAt := map[string]time.Duration{}
			for _, st := range s.Steps {
				switch st.Kind {
				case StepKill:
					killedAt[st.Nodes[0]] = st.At
				case StepRestart:
					delete(killedAt, st.Nodes[0])
				}
			}
			for node, at := range killedAt {
				if down := s.Duration - at; down > limit {
					t.Errorf("seed %d (wide=%v): %s is killed at %s and the schedule ends at %s: %s down before the settle restarts it, over the limit of %s\n%s",
						seed, s.Wide, node, at, s.Duration, down, limit, s)
				}
			}
		}
	}
}
