package harness

import (
	"testing"
	"time"
)

// TestASecondHoldOnAHeldDiskIsRefusedAndTheFirstStillReleases: holding a disk that is already held
// does not replace the first gate. An append that waits on the first hold returns when the first
// release is called, and the disk can be held again afterwards.
// [BREAK: hold stores a new gate over the old one, so the first release closes nothing].
func TestASecondHoldOnAHeldDiskIsRefusedAndTheFirstStillReleases(t *testing.T) {
	var disk diskFault
	release, held := disk.hold()
	if !held {
		t.Fatal("the first hold of a free disk was refused")
	}
	if _, again := disk.hold(); again {
		t.Fatal("a second hold of a held disk was accepted")
	}
	appended := make(chan struct{})
	go func() {
		disk.awaitRelease()
		close(appended)
	}()
	release()
	release()
	select {
	case <-appended:
	case <-time.After(10 * time.Second):
		t.Fatal("an append waiting on the first hold did not return after its release")
	}
	if _, held := disk.hold(); !held {
		t.Error("a released disk could not be held again")
	}
}
