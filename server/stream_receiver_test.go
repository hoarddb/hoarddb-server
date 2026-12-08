package server

import (
	"testing"
	"time"
)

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
