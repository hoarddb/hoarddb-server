package cluster

import (
	"strings"
	"testing"
	"time"

	hraft "github.com/hashicorp/raft"
)

// joinAs opens id as a joiner of leader, admitted, and returns it. It is not a voter until Promote.
func joinAs(t *testing.T, leader *Raft, id string) *Raft {
	t.Helper()
	cfg := slowerRaft(quickRaft(t, t.TempDir(), id))
	cfg.Bootstrap = false
	joiner := openOrFail(t, cfg)
	if _, err := leader.Join(JoinRequest{
		Member:     Member{ID: id, PublicKey: trustPublic(id), Incarnation: 1, DataAddr: cfg.Listener.Addr().String()},
		RaftAddr:   cfg.Listener.Addr().String(),
		PlacingSet: make([]byte, 1024),
	}); err != nil {
		t.Fatalf("join %s: %v", id, err)
	}
	return joiner
}

// TestBug1202NonVoterReplyConfirmsNoLeader: VerifyLeader is the proof that a majority of voters
// still follows this leader, so a leader that reaches only a non-voter must not pass it. The group
// is three voters (n1 leads) and one non-voter (n4); n2 and n3 are closed, so the leader's only
// answers come from n4. The leader lease is one second, so the leader has not yet stepped down
// when the call is made: the test fails if VerifyLeader succeeds, and checks that n1 still leads
// so a step-down cannot stand in for the refusal.
func TestBug1202NonVoterReplyConfirmsNoLeader(t *testing.T) {
	leader := openOrFail(t, slowerRaft(quickRaft(t, t.TempDir(), "n1")))
	awaitLeader(t, leader)
	second := joinAs(t, leader, "n2")
	third := joinAs(t, leader, "n3")
	for _, id := range []string{"n2", "n3"} {
		if _, err := leader.Promote(id); err != nil {
			t.Fatalf("promote %s: %v", id, err)
		}
	}
	joinAs(t, leader, "n4")
	state := leader.State()
	if len(state.Voters) != 3 || len(state.Members) != 4 {
		t.Fatalf("PRECONDITION NOT REACHED: want three voters and four members, got voters %v of %d members", state.Voters, len(state.Members))
	}
	if _, err := leader.VerifyLeader(); err != nil {
		t.Fatalf("PRECONDITION NOT REACHED: with every node up, VerifyLeader: %v", err)
	}

	if err := second.Close(); err != nil {
		t.Fatalf("closing n2: %v", err)
	}
	if err := third.Close(); err != nil {
		t.Fatalf("closing n3: %v", err)
	}
	_, err := leader.VerifyLeader()
	if !leader.IsLeader() {
		t.Fatalf("PRECONDITION NOT REACHED: n1 stepped down before the check ended (VerifyLeader: %v); the lease is too short for this host", err)
	}
	if err == nil {
		t.Fatalf("VerifyLeader succeeded on n1 with both other voters closed and only the non-voter n4 answering")
	}
}

// TestBug1228AnAnswerToARequestSentBeforeTheCheckIsNotCounted pins the send-time stamping of the
// answer ledger: a reply that arrives after VerifyLeader began, to a request sent before it began,
// must not count toward the majority. Replacing the request's send time with the reply time in
// clampedTransport.AppendEntries (or answerLedger.record) makes this test fail.
func TestBug1228AnAnswerToARequestSentBeforeTheCheckIsNotCounted(t *testing.T) {
	conf := hraft.DefaultConfig()
	conf.HeartbeatTimeout = time.Second
	pair := newAnswerAgePair(t, conf)
	pair.received = make(chan struct{}, 1)
	pair.delay.Store(int64(300 * time.Millisecond))

	var resp hraft.AppendEntriesResponse
	errCh := make(chan error, 1)
	go func() {
		errCh <- pair.sender.AppendEntries("n2", pair.target, &hraft.AppendEntriesRequest{
			RPCHeader: hraft.RPCHeader{ID: []byte("n1"), Addr: []byte("n1")}, Term: 1,
		}, &resp)
	}()
	select {
	case <-pair.received:
	case <-time.After(5 * time.Second):
		t.Fatal("PRECONDITION NOT REACHED: the receiver never got the request")
	}
	began := time.Now()
	if err := <-errCh; err != nil {
		t.Fatalf("an answer inside the %v bound was refused: %v", conf.HeartbeatTimeout, err)
	}
	if got := pair.sender.answers.since(began, []hraft.ServerID{"n2"}); got != 0 {
		t.Fatalf("an answer to a request sent before the check began counted as %d voter(s) since the check; the ledger must keep the request's send time, not the reply time", got)
	}

	// A request sent after the check began is counted, so the test also pins that the ledger
	// records answers at all and compares the send time against the check.
	pair.delay.Store(int64(50 * time.Millisecond))
	fresh := time.Now()
	var freshResp hraft.AppendEntriesResponse
	if err := pair.sender.AppendEntries("n2", pair.target, &hraft.AppendEntriesRequest{
		RPCHeader: hraft.RPCHeader{ID: []byte("n1"), Addr: []byte("n1")}, Term: 1,
	}, &freshResp); err != nil {
		t.Fatalf("a fresh answer inside the bound was refused: %v", err)
	}
	if got := pair.sender.answers.since(fresh, []hraft.ServerID{"n2"}); got != 1 {
		t.Fatalf("a request sent after the check began counted as %d voter(s), want 1", got)
	}
}

// TestBug1260ASlowVoterConfirmsTheLeaderInsideTheWaitOnly is BUG-1229's test of a slow
// voter: confirmVoterMajority waits for a voter's answer until three quarters of the heartbeat timeout
// after the check began, and no longer. n1 leads three voters; n2 and n3 are closed, so the only answers in the ledger
// are those a row records, each at a chosen time after the check began. An answer to a request sent
// before the check stays uncounted however long the wait is (BUG-1202). BREAK: wait a quarter of the
// heartbeat timeout again (the inside row), or measure the wait from the call instead of from the
// check's start (the last row).
func TestBug1260ASlowVoterConfirmsTheLeaderInsideTheWaitOnly(t *testing.T) {
	leader := openOrFail(t, slowerRaft(quickRaft(t, t.TempDir(), "n1")))
	awaitLeader(t, leader)
	followers := []*Raft{joinAs(t, leader, "n2"), joinAs(t, leader, "n3")}
	for _, id := range []string{"n2", "n3"} {
		if _, err := leader.Promote(id); err != nil {
			t.Fatalf("promote %s: %v", id, err)
		}
	}
	for _, follower := range followers {
		if err := follower.Close(); err != nil {
			t.Fatalf("closing a follower: %v", err)
		}
	}

	const wait = heldPairTimeout * 3 / 4
	for _, tc := range []struct {
		name string
		// ago is how long before the call the check began: the time the library's round took.
		ago time.Duration
		// sent and arrives are when n2's request left and its answer came, from the check's start.
		sent, arrives time.Duration
		confirmed     bool
	}{
		{"an answer just inside the wait", 0, time.Millisecond, wait * 7 / 10, true},
		{"an answer just outside the wait", 0, time.Millisecond, wait * 13 / 10, false},
		{"an answer inside the wait to a request sent before the check", 0, -time.Millisecond, wait / 2, false},
		{"an answer outside a wait the library's round used half of", wait / 2, time.Millisecond, wait * 13 / 10, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			called := time.Now()
			began := called.Add(-tc.ago)
			recorded := make(chan struct{})
			time.AfterFunc(time.Until(began.Add(tc.arrives)), func() {
				leader.answers.record("n2", began.Add(tc.sent))
				close(recorded)
			})
			err := leader.confirmVoterMajority(began)
			took := time.Since(called)
			<-recorded
			if tc.confirmed {
				if err != nil {
					t.Fatalf("a voter answered %v after the check began, inside the wait of %v, and the leader was refused after %v: %v", tc.arrives, wait, took, err)
				}
				return
			}
			if err == nil {
				t.Fatalf("the leader was confirmed after %v by an answer that arrived %v after the check began to a request sent %v after it; the wait is %v", took, tc.arrives, tc.sent, wait)
			}
			if want := "only 1 of the 3 voters answered n1 since the check began, and 2 are needed"; !strings.Contains(err.Error(), want) {
				t.Errorf("the refusal %q does not say %q", err, want)
			}
			if left := wait - tc.ago; took < left {
				t.Errorf("the leader was refused after %v, before the %v left of the wait had passed", took, left)
			}
		})
	}
}
