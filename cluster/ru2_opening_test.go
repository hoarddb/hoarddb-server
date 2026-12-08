package cluster

import (
	"errors"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/hashicorp/go-hclog"

	"github.com/hoarddb/hoarddb-server/transport"
)

// TestANodeStillOpeningJudgesAPeerAtTheVersionOnItsDisk (note D6 rev 4, r2-m3): a node restarted on
// its own state takes connections before its snapshot is restored, while its state carries no version
// yet. A held node (it ran version 1 and now runs 2 to 3) that judged the leader's dial in that window
// at version 0 refused it with "this cluster's version 0" and "finalize the cluster": a false operator
// message about a cluster that runs 1, logged at WARN and kept in the refused ledger. The seam holds
// the open, before the snapshot is restored, until a backlogged dial from the leader has its answer,
// so the window is reached on every run. The refusal itself is right (the leader writes 1, below this
// node's Min); its text must name version 1, the version the node's disk records, and advise no
// finalize. Against: judging and wording at the state's version 0 while the node is still opening.
func TestANodeStillOpeningJudgesAPeerAtTheVersionOnItsDisk(t *testing.T) {
	leader := cvReopened(t, t.TempDir(), 3, func(cfg *RaftConfig) { cfg.StateRange = &StateRange{Min: 1, Max: 3, Writes: 1} })
	dir, addr := ru2Joined(t, leader, *cvRange(1, 2), true)
	if err := leader.Close(); err != nil { // the backlogged dial below is the only one
		t.Fatal(err)
	}

	logs := &lockedLog{}
	cfg := quickRaft(t, dir, "n2")
	cfg.Logger = hclog.New(&hclog.LoggerOptions{Name: "raft", Level: hclog.Warn, Output: logs})
	if err := cfg.Listener.Close(); err != nil {
		t.Fatal(err)
	}
	cfg.Listener, cfg.Bootstrap, cfg.StateRange = ru2Relisten(t, addr), false, &StateRange{Min: 2, Max: 3, Writes: 3}
	backlogged := dialWithHandshake(t, addr, StateRange{Min: 1, Max: 3, Writes: 1}.Stamp(transport.Handshake{
		Channel: transport.HandshakeChannelRaft, NodeID: "n1", Incarnation: 1, StateSeq: 5}))
	answered := make(chan string, 1)
	afterRaftStreamStart = func() {
		if err := backlogged.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
			t.Error(err)
		}
		_, err := backlogged.Read(make([]byte, 1))
		var timeout net.Error
		if errors.As(err, &timeout) && timeout.Timeout() {
			answered <- ""
			return
		}
		answered <- logs.String()
	}
	t.Cleanup(func() { afterRaftStreamStart = nil })
	held := openOrFail(t, cfg)

	atAnswer := <-answered
	if !strings.Contains(atAnswer, `refused raft connection from node "n1"`) {
		t.Fatalf("SCENARIO NOT REACHED: the leader's dial was not refused while the node opened; log:\n%s", atAnswer)
	}
	if held.ClusterVersion() != 1 {
		t.Fatalf("SCENARIO NOT REACHED: the node restored version %d, want 1", held.ClusterVersion())
	}
	if strings.Contains(atAnswer, "version 0") || strings.Contains(atAnswer, "finalize") {
		t.Errorf("still opening, the node refused the leader with a text about version 0 or a finalize:\n%s", atAnswer)
	}
	if !strings.Contains(atAnswer, "and this cluster runs version 1 ") {
		t.Errorf("the refusal does not name version 1, the version on the node's disk:\n%s", atAnswer)
	}
}
