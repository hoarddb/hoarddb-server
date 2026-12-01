package wire

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// roundLink answers each POSITION_BATCH_QUERY with the round's number in every entry's position,
// so a test can tell which round answered a caller. The first round waits for release.
type roundLink struct {
	mu       sync.Mutex
	rounds   [][]uint16
	started  chan struct{}
	release  chan struct{}
	err      error
	short    bool
	replayed map[uint16]bool
}

func newRoundLink() *roundLink {
	return &roundLink{started: make(chan struct{}, 16), release: make(chan struct{}), replayed: map[uint16]bool{}}
}

func (l *roundLink) QueryPositions(ctx context.Context, _ string, _ uint64, slots []uint16) ([]PositionBatchEntry, error) {
	l.mu.Lock()
	l.rounds = append(l.rounds, append([]uint16(nil), slots...))
	round := len(l.rounds)
	l.mu.Unlock()
	l.started <- struct{}{}
	if round == 1 {
		select {
		case <-l.release:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if l.err != nil {
		return nil, l.err
	}
	entries := make([]PositionBatchEntry, 0, len(slots))
	for _, slot := range slots {
		entry := PositionBatchEntry{Slot: slot, State: PositionStateReady, AppliedPos: cluster.Position{Epoch: 1, Seq: uint64(round)}}
		if l.replayed[slot] {
			entry = PositionBatchEntry{Slot: slot, State: PositionBatchReplaying}
		}
		entries = append(entries, entry)
	}
	if l.short {
		entries = entries[:len(entries)-1]
	}
	return entries, nil
}

func (l *roundLink) roundCount() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.rounds)
}

// TestCoalescedPositionQueriesShareRoundsAndAreAskedAfterTheCaller is BUG-0973's second query: the
// catch-up source asks every copy for its position inside the replicator's catch-up flight, one
// POSITION_QUERY per pair, and runCatchUp marks a pair current on those answers. Queries to one peer
// about one database share POSITION_BATCH_QUERY rounds, and each caller is answered only by a round
// sent after it asked, so the evidence is as fresh as its own single query would be.
// [BREAK: answer a caller from the round in flight when it asked]
func TestCoalescedPositionQueriesShareRoundsAndAreAskedAfterTheCaller(t *testing.T) {
	link := newRoundLink()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	c := newPositionCoalescer(ctx, time.Minute, link)
	defer c.wait()

	first := make(chan PositionReply, 1)
	go func() {
		reply, err := c.QueryPosition(ctx, "B", PositionQuery{Slot: 1, DB: 7})
		if err != nil {
			t.Error(err)
		}
		first <- reply
	}()
	<-link.started // round 1 is out, holding slot 1 only
	const later = 10
	var wg sync.WaitGroup
	replies := make([]PositionReply, later)
	for i := range later {
		wg.Add(1)
		go func() {
			defer wg.Done()
			reply, err := c.QueryPosition(ctx, "B", PositionQuery{Slot: uint16(100 + i), DB: 7})
			if err != nil {
				t.Error(err)
			}
			replies[i] = reply
		}()
	}
	// Every later caller is queued before round 1 ends.
	deadline := time.Now().Add(5 * time.Second)
	for c.queued("B", 7) < later {
		if time.Now().After(deadline) {
			t.Fatalf("only %d of %d callers queued", c.queued("B", 7), later)
		}
		time.Sleep(time.Millisecond)
	}
	close(link.release)
	wg.Wait()
	if got := <-first; got.Slot != 1 || got.DB != 7 || got.AppliedPos.Seq != 1 {
		t.Fatalf("the first caller got %+v, want slot 1 of database 7 answered by round 1", got)
	}
	for i, reply := range replies {
		if reply.Slot != uint16(100+i) || reply.State != PositionStateReady {
			t.Fatalf("caller %d got %+v, want its own slot %d", i, reply, 100+i)
		}
		if reply.AppliedPos.Seq < 2 {
			t.Fatalf("caller %d, which asked while round 1 was out, was answered by round %d: its evidence predates its question", i, reply.AppliedPos.Seq)
		}
	}
	if rounds := link.roundCount(); rounds != 2 {
		t.Fatalf("%d callers took %d rounds, want 2: the ten that asked during round 1 share round 2", later+1, rounds)
	}
}

// TestACoalescedRoundThatFailsFailsEveryCallerInIt: a failed round, a partial reply and a replaying
// entry are each an error for the callers they stand for, never a position.
func TestACoalescedRoundThatFailsFailsEveryCallerInIt(t *testing.T) {
	for name, setup := range map[string]func(*roundLink){
		"failed":    func(l *roundLink) { l.err = errors.New("connection reset by peer") },
		"partial":   func(l *roundLink) { l.short = true },
		"replaying": func(l *roundLink) { l.replayed[3] = true },
	} {
		t.Run(name, func(t *testing.T) {
			link := newRoundLink()
			close(link.release)
			setup(link)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			c := newPositionCoalescer(ctx, time.Minute, link)
			defer c.wait()
			_, err := c.QueryPosition(ctx, "B", PositionQuery{Slot: 3, DB: 7})
			if err == nil {
				t.Fatal("the caller got a position")
			}
			if !strings.Contains(err.Error(), "slot 3 of database 7") || !strings.Contains(err.Error(), "B") {
				t.Fatalf("the error %q does not name the pair and the peer", err)
			}
		})
	}
}

// TestACoalescedCallerStopsWaitingWithItsContext: a caller whose context ends is answered at once,
// and the round it was in still ends when the node's context does.
func TestACoalescedCallerStopsWaitingWithItsContext(t *testing.T) {
	link := newRoundLink()
	nodeCtx, stopNode := context.WithCancel(context.Background())
	c := newPositionCoalescer(nodeCtx, time.Minute, link)
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if _, err := c.QueryPosition(ctx, "B", PositionQuery{Slot: 3, DB: 7}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("a caller whose context ended got %v", err)
	}
	stopNode()
	c.wait()
}
