package cluster

import (
	"fmt"
	"sync"
	"time"

	hraft "github.com/hashicorp/raft"
)

// answerLedger is, per raft peer, the send time of the latest-sent AppendEntries request it gave a
// counted answer to.
type answerLedger struct {
	mu   sync.Mutex
	last map[hraft.ServerID]time.Time
}

// record notes a counted answer from peer to a request that left at sent. Two requests to one peer
// can be out at once and the older answer can come last, so the latest send time is kept.
func (ledger *answerLedger) record(peer hraft.ServerID, sent time.Time) {
	ledger.mu.Lock()
	defer ledger.mu.Unlock()
	if ledger.last == nil {
		ledger.last = make(map[hraft.ServerID]time.Time)
	}
	ledger.last[peer] = later(ledger.last[peer], sent)
}

// later is the later of two times.
func later(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}
	return b
}

// since counts the peers of voters whose request, sent at or after began, got a counted answer.
func (ledger *answerLedger) since(began time.Time, voters []hraft.ServerID) int {
	ledger.mu.Lock()
	defer ledger.mu.Unlock()
	answered := 0
	for _, voter := range voters {
		if sent, ok := ledger.last[voter]; ok && !sent.Before(began) {
			answered++
		}
	}
	return answered
}

// confirmVoterMajority is the voter-only half of VerifyLeader. The library's own round counts a
// reply from a non-voter toward its majority (raft v1.8.0 future.go:verifyFuture.vote, while the
// quorum size counts voters only), so a leader cut off from its voters but reaching a joining
// member would confirm itself. Here a majority of the voters, this node counting as one, must
// have answered a request sent since began.
//
// The wait ends three quarters of a heartbeat timeout after began. The library sends a follower one
// heartbeat at a time, so its round is usually satisfied by the answer to a request already on its
// way when the check began, and the next request, the first that counts here, leaves only then: on a
// slow link this wait is the normal case, and it must outlast two answers, one after the other
// (BUG-1260: a quarter of the timeout let every lease lapse with answers 120 ms late). It is not the
// whole timeout because the leader lease can be as long as that, and a cut-off leader would then
// always step down before it was refused. A longer wait loosens neither rule above: a non-voter's
// answer, and an answer to a request sent before began, never count.
func (r *Raft) confirmVoterMajority(began time.Time) error {
	conf, err := r.configuration()
	if err != nil {
		return err
	}
	var peers []hraft.ServerID
	selfVotes := 0
	voters := 0
	for _, server := range conf.Servers {
		if server.Suffrage != hraft.Voter {
			continue
		}
		voters++
		if string(server.ID) == r.cfg.NodeID {
			selfVotes = 1
			continue
		}
		peers = append(peers, server.ID)
	}
	need := voters/2 + 1
	deadline := began.Add(r.heartbeatTimeout() * 3 / 4)
	for {
		answered := selfVotes + r.answers.since(began, peers)
		if answered >= need {
			return nil
		}
		if !time.Now().Before(deadline) {
			return fmt.Errorf("only %d of the %d voters answered %s since the check began, and %d are needed; replies from members that do not vote are not counted", answered, voters, r.cfg.NodeID, need)
		}
		time.Sleep(verifyPoll)
	}
}

// verifyPoll is how often confirmVoterMajority looks at the ledger while it waits.
const verifyPoll = 2 * time.Millisecond

// heartbeatTimeout is the heartbeat timeout this node's Raft runs with.
func (r *Raft) heartbeatTimeout() time.Duration {
	if r.cfg.HeartbeatTimeout > 0 {
		return r.cfg.HeartbeatTimeout
	}
	return hraft.DefaultConfig().HeartbeatTimeout
}
