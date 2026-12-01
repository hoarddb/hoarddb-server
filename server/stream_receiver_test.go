package server

import (
	"crypto/sha256"
	"fmt"
	"math"
	"testing"
	"time"
)

// openedStream waits until receiver has recorded an incarnation for source —
// source's stream to it has opened — and returns the Stream a push of that
// stream carries. A test that sends a stream push by hand sends it as one
// that has opened, which is the only kind a receiver applies.
func openedStream(t *testing.T, receiver *Cluster, source string) *ReplStream {
	t.Helper()
	var incarnation []byte
	pollUntil(t, fmt.Sprintf("%s's stream to %s has opened", source, receiver.self.ID), func() bool {
		incarnation = receiver.recordedPosition(source).Incarnation
		return len(incarnation) > 0
	})
	return &ReplStream{Incarnation: incarnation}
}

// streamOf is the Stream a push from source to receiver carries once source's
// stream has opened. For a member, it waits for the member's own sender to
// open it. A source the test names and no node runs has no sender, so the
// test opens its stream by hand, as a sender with one incarnation would.
func streamOf(t *testing.T, receiver *Cluster, source string) *ReplStream {
	t.Helper()
	if _, member := receiver.memberByID(source); member {
		return openedStream(t, receiver, source)
	}
	if recorded := receiver.recordedPosition(source).Incarnation; len(recorded) > 0 {
		return &ReplStream{Incarnation: recorded}
	}
	named := sha256.Sum256([]byte(source))
	incarnation := named[:16]
	resp := receiver.answerHandshake(source, &ReplStream{Incarnation: incarnation, Open: true,
		Rebase: &ReplRebase{ValidThrough: math.MaxInt64, Log: incarnation}})
	if !resp.Success {
		t.Fatalf("opening %s's stream to %s by hand: %s", source, receiver.self.ID, resp.Error)
	}
	return &ReplStream{Incarnation: incarnation}
}

// heldPull is a pull of the test bucket onto target, held between recording
// its snapshot position and materialising the snapshot.
type heldPull struct {
	done chan error
}

// wait returns the pull's result and whether it ended within limit. The pull's
// own 60 s context cannot cut it short once it is inside Badger: a read
// transaction opened on a store that has been closed waits on a watermark no
// goroutine serves any more, so an unbounded wait on done is a wait for the
// shard's 30-minute timeout.
func (pull *heldPull) wait(limit time.Duration) (ended bool, err error) {
	select {
	case err := <-pull.done:
		return true, err
	case <-time.After(limit):
		return false, nil
	}
}

// TestAHeldPullWaitIsBounded pins the harness half of the shard hang: a pull
// that never answers makes wait return, not block.
func TestAHeldPullWaitIsBounded(t *testing.T) {
	stuck := &heldPull{done: make(chan error, 1)}
	started := time.Now()
	ended, _ := stuck.wait(50 * time.Millisecond)
	if ended {
		t.Fatal("wait reported a pull that never answered as ended")
	}
	if elapsed := time.Since(started); elapsed > 5*time.Second {
		t.Fatalf("wait on a pull that never answers took %s; want about its 50ms limit", elapsed)
	}
	stuck.done <- nil
	if ended, err := stuck.wait(time.Second); !ended || err != nil {
		t.Fatalf("wait on an answered pull returned ended=%t err=%v; want ended without error", ended, err)
	}
}
