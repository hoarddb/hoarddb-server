package wire

import (
	"context"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/transport"
)

// TestBug0942ABusyAnswerSaysWhenAPlaceFreesAndThePullSaysWhyItWaits: a source whose seed
// places are all held answers SEED_BUSY with the time left of its oldest place, not a fixed
// retry interval, and the pull that is refused names the cause, the hold and the longest
// wait, so a join stalled by a killed copier can be explained without reading the source
// (BUG-0942 part 1: text only, no wire change).
func TestBug0942ABusyAnswerSaysWhenAPlaceFreesAndThePullSaysWhyItWaits(t *testing.T) {
	t.Run("the source answers with the time left of its oldest place", func(t *testing.T) {
		rig := newT2Rig(t, SeedOptions{IncomingMax: 2, ResumeHold: 300 * time.Second, BusyRetryAfter: time.Second})
		for n := byte(1); n <= 2; n++ {
			rig.mustAccept(rig.register(fmt.Sprintf("r%d", n), t2ID(n), 0, nil))
		}
		// Both places were last called at the rig's clock's start; 90 s later a third copier
		// asks, and the oldest place is due in another 210 s.
		rig.advance(90 * time.Second)
		busy := rig.register("n3", t2ID(5), 0, nil)
		if kind := t2Kind(busy); kind != transport.KindSeedBusy {
			t.Fatalf("the third seed got %s, want SEED_BUSY", rig.describe(busy))
		}
		msg, err := transport.DecodeSeedBusy(payloadOf(*busy))
		if err != nil {
			t.Fatalf("decoding SEED_BUSY: %v", err)
		}
		if want := uint32((210 * time.Second).Milliseconds()); msg.RetryAfterMs != want {
			t.Errorf("SEED_BUSY retryAfterMs %d, want %d: the 300 s hold less the 90 s the oldest place has been idle", msg.RetryAfterMs, want)
		}
	})

	t.Run("the pull's text names the cause, the hold and the longest wait", func(t *testing.T) {
		rig := newT3Rig(t, t3Options{seed: SeedOptions{IncomingMax: 4, ResumeHold: 300 * time.Second, BusyRetryAfter: 10 * time.Millisecond}})
		const left = 240 * time.Second
		rig.puller.cfg.Call = func(_ context.Context, _ string, msg transport.Message) (*transport.Message, error) {
			return messageOf(transport.EncodeSeedBusy(transport.SeedBusy{Header: msg.Env, RetryAfterMs: uint32(left.Milliseconds())}))
		}
		var detail string
		rig.pullUntil("the waiting text of the refused pull", func() bool {
			status, ok := rig.puller.Status(rig.slot, reconDB)
			if !ok {
				return false
			}
			detail = status.Detail
			return strings.Contains(detail, "'nodes'")
		})
		for _, want := range []string{
			"other copies hold them",
			"replication.seed_resume_hold_seconds",
			"the longest wait is 240 s",
			"'nodes'",
		} {
			if !strings.Contains(detail, want) {
				t.Errorf("the waiting text %q does not contain %q", detail, want)
			}
		}
	})
}

// TestBug0942ABusyAnswerThatCannotBeReadIsSaidSo: a SEED_BUSY that does not decode is not a
// normal wait; the waiting text carries the decode error (rule 3, BUG-0942 review).
func TestBug0942ABusyAnswerThatCannotBeReadIsSaidSo(t *testing.T) {
	rig := newT3Rig(t, t3Options{})
	rig.puller.cfg.Call = func(_ context.Context, _ string, msg transport.Message) (*transport.Message, error) {
		whole := transport.EncodeSeedBusy(transport.SeedBusy{Header: msg.Env, RetryAfterMs: 5})
		return messageOf(whole[:len(whole)-3])
	}
	var detail string
	rig.pullUntil("the waiting text of a corrupt SEED_BUSY", func() bool {
		status, ok := rig.puller.Status(rig.slot, reconDB)
		if ok {
			detail = status.Detail
		}
		return ok && strings.Contains(detail, "SEED_BUSY")
	})
	if !strings.Contains(detail, "could not be read") {
		t.Errorf("the waiting text %q does not say the SEED_BUSY could not be read", detail)
	}
}

// TestBug0942ABusyAnswerWithNoWaitFigureStillSaysWhyAndNamesTheKey: an answer with no time left
// (an older source) still names the cause, the key and the command.
func TestBug0942ABusyAnswerWithNoWaitFigureStillSaysWhyAndNamesTheKey(t *testing.T) {
	rig := newT3Rig(t, t3Options{seed: SeedOptions{BusyRetryAfter: 10 * time.Millisecond}})
	rig.puller.cfg.Call = func(_ context.Context, _ string, msg transport.Message) (*transport.Message, error) {
		return messageOf(transport.EncodeSeedBusy(transport.SeedBusy{Header: msg.Env, RetryAfterMs: 0}))
	}
	var detail string
	rig.pullUntil("the waiting text of a SEED_BUSY with no wait", func() bool {
		status, ok := rig.puller.Status(rig.slot, reconDB)
		if ok {
			detail = status.Detail
		}
		return ok && strings.Contains(detail, "SEED_BUSY")
	})
	for _, want := range []string{"replication.seed_resume_hold_seconds", "'nodes'", "gave no wait"} {
		if !strings.Contains(detail, want) {
			t.Errorf("the waiting text %q does not contain %q", detail, want)
		}
	}
}

// TestBug0942ASourceAlmostDueIsNotAskedAgainEveryMillisecond: a hint of 1 ms left (the last
// place about to free) must not make the pull ask in a tight loop.
func TestBug0942ASourceAlmostDueIsNotAskedAgainEveryMillisecond(t *testing.T) {
	rig := newT3Rig(t, t3Options{seed: SeedOptions{BusyRetryAfter: time.Second}})
	var calls atomic.Int64
	rig.puller.cfg.Call = func(_ context.Context, _ string, msg transport.Message) (*transport.Message, error) {
		calls.Add(1)
		return messageOf(transport.EncodeSeedBusy(transport.SeedBusy{Header: msg.Env, RetryAfterMs: 1}))
	}
	rig.pullUntil("a busy pull to run for a while", func() bool {
		time.Sleep(400 * time.Millisecond)
		return true
	})
	if got := calls.Load(); got > 8 {
		t.Errorf("%d register calls in about 400 ms, want a floor of %s between them", got, seedBusyAskFloor)
	}
}
