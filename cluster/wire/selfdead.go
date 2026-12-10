package wire

import (
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// selfDeadLineEvery is the shortest gap between two ERROR lines about this node's own dead row:
// the first sight of the row names the way forward, and a later committed change repeats it only
// after a minute, so a node whose row stays dead does not fill its log under the operator.
const selfDeadLineEvery = time.Minute

// selfDeadLine paces that line. It is guarded by the supervisor's mutex, which the state that
// feeds it is read under.
type selfDeadLine struct {
	said bool
	at   time.Duration
}

// due reports whether the line is written at the boot reading now, and records the reading when
// it is.
func (l *selfDeadLine) due(now time.Duration) bool {
	if l.said && now-l.at < selfDeadLineEvery {
		return false
	}
	l.said, l.at = true, now
	return true
}

// saySelfDead writes, at ERROR, why this node serves nothing when its own committed row is dead
// (BUG-1115): dead is terminal until replace-node commits the row joining again (Raft.admit,
// deadMemberRefusal), and that refusal is written only on the members that refuse this node's
// dials. The node applies its own dead row (the leader replicates it), so it says so itself, in the
// refusal's own words, with the statement that re-admits it.
func (s *supervisor) saySelfDead(state cluster.ClusterState) {
	row, present := reconcileMember(state, s.n.cfg.NodeID)
	if !present || row.State != cluster.MemberDead {
		return
	}
	s.mu.Lock()
	due := s.selfDead.due(s.clock.BootNow())
	s.mu.Unlock()
	if !due {
		return
	}
	s.n.cl.errorLine(cluster.DeadRefusalText(row))
}
