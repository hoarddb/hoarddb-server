package harness_test

import (
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/harness"
)

// TestADeadMemberRestartedOnItsOwnDirectorySaysSoInItsOwnLog: [BUG-1115, admission spec S1: a member
// committed dead stays dead until replace-node re-admits it, and the refusal (cluster.Raft.admit,
// deadMemberRefusal) names the statement. That refusal is logged only on the healthy members
// (Raft.logDeadRefusal, a WARN once a minute), and a refused connection is closed at the handshake,
// so the refused node never receives the sentence. The restarted dead member itself never gets a
// lease and, before this fix, said nothing about why: its operator read a node that serves nothing
// and no way forward. The node applies the dead row the leader replicates to it, so it must say so
// itself at ERROR, with the same sentence the refusal uses]. Red while the dead node's own log
// carries no line about its own dead row.
func TestADeadMemberRestartedOnItsOwnDirectorySaysSoInItsOwnLog(t *testing.T) {
	c := harness.NewCluster(t, 3, harness.Options{Timings: deadSoon(), CaptureLog: true})
	victim := followerOf(t, c)
	var others []string
	for _, id := range c.IDs() {
		if id != victim {
			others = append(others, id)
		}
	}
	c.Partition([]string{victim}, others)
	awaitRowIn(t, c, victim, 40*time.Second, cluster.MemberDead)
	c.Stop(victim)
	c.Heal()
	c.RestartUnsynced(victim)

	// The fix reads the node's own committed row, so the test first pins that the row is there: the
	// leader replicates the dead entry to the restarted member on the Raft channel (which admits a
	// dead voter), and the member applies it. If this ever stops holding, the premise of the fix is
	// wrong and the failure must say so, not look like a missing log line.
	c.Await(victim+" to apply its own dead row", 30*time.Second, func() bool {
		row, present := memberOf(c.Node(victim).State(), victim)
		return present && row.State == cluster.MemberDead
	})
	own, _ := memberOf(c.Node(victim).State(), victim)

	// The refusal's own words, which the node must reuse, and the statement that brings it back.
	// ERROR is what tells this node's line from the WARN the healthy members write when it dials
	// them: the logger is one for the whole cluster, so the level is the only local mark.
	refusal := "refused " + victim + ": it is dead and must be re-admitted"
	statement := "'replace-node " + victim + " --with " + victim + "@"
	c.Await(victim+" to say in its own log why it serves nothing", 30*time.Second, func() bool {
		for _, line := range c.LogLines() {
			if strings.Contains(line, "[ERROR]") && strings.Contains(line, refusal) && strings.Contains(line, statement) {
				return true
			}
		}
		return false
	})
	// The line carries this node's own address, the one the statement needs, as its own row holds it.
	var said string
	for _, line := range c.LogLines() {
		if strings.Contains(line, "[ERROR]") && strings.Contains(line, refusal) {
			said = line
		}
	}
	if want := victim + "@" + own.DataAddr; !strings.Contains(said, want) {
		t.Fatalf("the ERROR line does not carry %q, the address the row holds, so the statement it prints does not name this member's own address: %s", want, said)
	}
	// Its own membership facts, which the health endpoint carries and `status` builds on, say the
	// same thing: recorded here so this test is read as the log only, not as `status` being silent.
	if facts := c.Node(victim).MembershipFacts(); !strings.Contains(facts, victim+" is dead") {
		t.Fatalf("the dead node's own membership facts do not name its dead row: %q", facts)
	}
}
