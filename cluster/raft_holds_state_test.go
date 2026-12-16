package cluster

import (
	"io"
	"net"
	"os"
	"strconv"
	"sync"
	"testing"
	"time"

	hraft "github.com/hashicorp/raft"
)

// dialOnly is a StreamLayer that only dials, through an attacker's own stream layer, so a test can
// send one Raft RPC to a node as a member that was removed.
type dialOnly struct {
	layer *streamLayer
	done  chan struct{}
	once  sync.Once
}

func (d *dialOnly) Accept() (net.Conn, error) { <-d.done; return nil, io.EOF }
func (d *dialOnly) Close() error              { d.once.Do(func() { close(d.done) }); return nil }
func (d *dialOnly) Addr() net.Addr            { return d.layer.Addr() }
func (d *dialOnly) Dial(address hraft.ServerAddress, timeout time.Duration) (net.Conn, error) {
	return d.layer.Dial(address, timeout)
}

func termOf(r *Raft) uint64 {
	term, _ := strconv.ParseUint(r.raft.Stats()["term"], 10, 64)
	return term
}

// holds the prefix in which n2 is a member.
func removedMemberSetup(t *testing.T, genuineRestarts int) (*Raft, string) {
	t.Helper()
	dirG := t.TempDir()
	genuine := openOrFail(t, quickRaft(t, dirG, "n1"))
	addrG := genuine.cfg.Listener.Addr().String()
	commitMember(t, genuine, "n2", MemberActive)
	committed := genuine.State().StateSeq
	if err := genuine.Close(); err != nil {
		t.Fatal(err)
	}
	dirA := t.TempDir()
	if err := os.CopyFS(dirA, os.DirFS(dirG)); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < genuineRestarts; i++ {
		r := restartOnAddr(t, dirG, "n1", addrG)
		awaitLeader(t, r)
		if err := r.Close(); err != nil {
			t.Fatal(err)
		}
	}
	genuine = restartOnAddr(t, dirG, "n1", addrG)
	awaitLeader(t, genuine)
	// Leading is not having applied: the restarted leader re-applies its log after it is
	// elected, and a removal built on a state_seq it has not reached yet is refused as
	// STATE_MOVED (BUG-1073).
	awaitApplied(t, genuine, committed)
	if _, err := proposeRemoval(genuine, "n2"); err != nil {
		t.Fatalf("remove n2: %v", err)
	}
	return genuine, dirA
}

func awaitLeader(t *testing.T, r *Raft) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for r.Leader() != r.cfg.NodeID {
		if time.Now().After(deadline) {
			t.Fatalf("%s did not lead", r.cfg.NodeID)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// openAttacker opens the clone, restarting it restarts times first to raise its term.
func openAttacker(t *testing.T, dirA string, restarts int) *Raft {
	t.Helper()
	for i := 0; ; i++ {
		r := restartOnAddr(t, dirA, "n1", "127.0.0.1:0")
		awaitLeader(t, r)
		if i == restarts {
			return r
		}
		if err := r.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func freshJoiner(t *testing.T, identity string) (*Raft, RaftConfig) {
	t.Helper()
	cfg := quickRaft(t, t.TempDir(), "n3")
	cfg.Bootstrap, cfg.ClusterIdentity = false, identity
	return openOrFail(t, cfg), cfg
}

// (a) term inflation: the attacker's term is above the genuine leader's; after the genuine push
// is taken and the genuine leader joins the joiner, does the genuine leader keep its leadership?

// heartbeatAt sends the joiner one empty AppendEntries at term from the attacker's key and address:
// no entries and commit index 0, so the joiner applies nothing and holds no log, only a higher term.
func heartbeatAt(t *testing.T, attacker *Raft, joinerAddr string, term uint64) {
	t.Helper()
	trans := hraft.NewNetworkTransport(&dialOnly{layer: attacker.stream, done: make(chan struct{})}, 2, 2*time.Second, io.Discard)
	defer func() { _ = trans.Close() }()
	var response hraft.AppendEntriesResponse
	err := trans.AppendEntries("n3", hraft.ServerAddress(joinerAddr), &hraft.AppendEntriesRequest{
		RPCHeader: hraft.RPCHeader{ID: []byte("n1"), Addr: []byte(attacker.stream.Addr().String())},
		Term:      term,
	}, &response)
	if err != nil {
		t.Fatalf("heartbeat at term %d: %v", term, err)
	}
}

// TestAJoinerWhoseTermWasRaisedHoldsState: [fifth security look: the join's identity gate refused an
// unregistered joiner that holds Raft state, but read only applied state (a restart, a state_seq),
// so a fresh joiner that a removed member had reached with one empty heartbeat at a high term (no
// entries, nothing applied) passed it, was added, and then kept unseating the genuine leader with
// its inflated term. HoldsState must be true for a raised term, and false for a node nobody
// reached]. Red while HoldsState reads only Restarted() and StateSeq.
func TestAJoinerWhoseTermWasRaisedHoldsState(t *testing.T) {
	genuine, dirA := removedMemberSetup(t, 0)
	attacker := openAttacker(t, dirA, 0)
	joiner, joinerCfg := freshJoiner(t, genuine.State().AnchorKeyID())

	if joiner.HoldsState() {
		t.Fatalf("a joiner nobody reached holds state: term %d, last index %d", termOf(joiner), joiner.raft.LastIndex())
	}
	if got := termOf(joiner); got != 0 {
		t.Fatalf("a joiner nobody reached has term %d, want 0", got)
	}
	time.Sleep(500 * time.Millisecond) // many election timeouts: a joiner outside the configuration must not campaign
	if joiner.HoldsState() {
		t.Fatalf("a joiner left alone for many election timeouts holds state: term %d", termOf(joiner))
	}

	heartbeatAt(t, attacker, joinerCfg.Listener.Addr().String(), termOf(genuine)+50)
	if termOf(joiner) == 0 {
		t.Fatal("SCENARIO NOT REACHED: the heartbeat did not raise the joiner's term")
	}
	if joiner.Restarted() || joiner.State().StateSeq > 0 {
		t.Fatalf("SCENARIO NOT REACHED: the joiner applied state (restarted %v, state_seq %d)", joiner.Restarted(), joiner.State().StateSeq)
	}
	if !joiner.HoldsState() {
		t.Fatalf("a joiner whose term was raised to %d (empty log, state_seq 0) does not report that it holds state", termOf(joiner))
	}
}
