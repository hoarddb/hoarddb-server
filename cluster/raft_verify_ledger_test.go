package cluster

import (
	"testing"
	"time"

	hraft "github.com/hashicorp/raft"
)

// TestBug1260ARefusalByANewerTermIsNotCounted: a voter that answers with a newer term follows
// another leader, so its answer confirms nobody. BREAK: drop the term comparison in
// clampedTransport.AppendEntries.
func TestBug1260ARefusalByANewerTermIsNotCounted(t *testing.T) {
	conf := hraft.DefaultConfig()
	pair := newAnswerAgePair(t, conf)
	began := time.Now()
	for _, tc := range []struct {
		name string
		term uint64
		want int
	}{{"the voter is at a newer term", 0, 0}, {"the voter is at the request's term", 1, 1}} {
		var resp hraft.AppendEntriesResponse
		if err := pair.sender.AppendEntries("n2", pair.target, &hraft.AppendEntriesRequest{
			RPCHeader: hraft.RPCHeader{ID: []byte("n1"), Addr: []byte("n1")}, Term: tc.term,
		}, &resp); err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		if got := pair.sender.answers.since(began, []hraft.ServerID{"n2"}); got != tc.want {
			t.Errorf("%s: counted as %d voter(s), want %d", tc.name, got, tc.want)
		}
	}
}

// TestBug1260AnOlderAnswerDoesNotReplaceANewerOne: two requests to one voter can be out at once, and
// the answer to the older one can arrive last. BREAK: store the send time without comparing it.
func TestBug1260AnOlderAnswerDoesNotReplaceANewerOne(t *testing.T) {
	var ledger answerLedger
	began := time.Now()
	ledger.record("n2", began.Add(time.Millisecond))
	ledger.record("n2", began.Add(-time.Millisecond))
	if got := ledger.since(began, []hraft.ServerID{"n2"}); got != 1 {
		t.Errorf("an answer to a request sent before the check, arriving last, left %d voter(s) counted, want 1", got)
	}
}
