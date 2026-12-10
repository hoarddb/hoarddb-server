package wire

import (
	"context"
	"testing"
	"time"
)

// BUG-1104: serveTopology answered from the topology's last built view instead of the current
// one. A follower never rebuilds the view on its own, so a node that had applied a database row
// still served a view without it, and a driver routing from that answer saw no database the
// cluster holds. The fixture installs a stale view (no database, an older seq) and asks for the
// topology; the answer must be the state the node applied, not the view it happens to hold.
func TestServeTopologyServesTheCurrentViewNotTheLastBuiltOne(t *testing.T) {
	ctx := context.Background()
	node := s0OpenClusterNode(t, t.TempDir(), nil)
	if _, err := node.CreateDatabaseRF(ctx, u30iDB, 1); err != nil {
		t.Fatalf("CreateDatabaseRF %s: %v", u30iDB, err)
	}
	built := node.topology.view.Load()
	stale := *built
	stale.databases = nil
	stale.byID = map[uint64]databaseRow{}
	node.topology.view.Store(&stale)
	node.topology.seq.Store(built.seq - 1)

	server := &ringServer{node: node, authz: u70AllowAll{}}
	reply, err := server.serveTopology(ctx, RingTopologyRequest{})
	if err != nil {
		t.Fatalf("serving the topology for a database the node holds: %v", err)
	}
	for _, row := range reply.Databases {
		if row.Name == u30iDB {
			if reply.StateSeq != built.seq {
				t.Fatalf("the topology answered at state_seq %d, want %d", reply.StateSeq, built.seq)
			}
			return
		}
	}
	t.Fatalf("the topology offered databases %+v, want %s", reply.Databases, u30iDB)
}

// BUG-1104: describeNode read the same last built view, so on a follower it described the node
// by a membership it had already moved past. The fixture installs an empty stale view and asks
// the node to describe itself; the answer must be the row the node applied.
func TestDescribeNodeReportsTheCurrentViewNotTheLastBuiltOne(t *testing.T) {
	node := s0OpenClusterNode(t, t.TempDir(), nil)
	built := node.topology.view.Load()
	stale := *built
	stale.members, stale.voters, stale.committedVoters = 0, 0, 0
	stale.selfState = ""
	node.topology.view.Store(&stale)
	node.topology.seq.Store(built.seq - 1)

	got := node.describeNode(RingNodeFacts{Version: "v", StartedAt: time.Now()})
	if got.MemberState != "active" || got.Members != 1 || got.Voters != 1 {
		t.Fatalf("a member of a one-node cluster described itself as %+v, want state active, 1 member, 1 voter", got)
	}
}
