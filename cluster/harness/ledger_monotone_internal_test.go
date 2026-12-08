package harness

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
)

// quietTB keeps what a ledger reports instead of failing the test that judges it.
type quietTB struct {
	testing.TB
	errors, logs []string
}

func (q *quietTB) Errorf(format string, args ...any) {
	q.errors = append(q.errors, fmt.Sprintf(format, args...))
}
func (q *quietTB) Logf(format string, args ...any) {
	q.logs = append(q.logs, fmt.Sprintf(format, args...))
}

// monotoneRun describes one run for monotoneLedger. "ada" wrote x as seq 8; a reader read it
// from n1 at time zero and read NOT_FOUND through n2 at secondRead.
type monotoneRun struct {
	// ack is the acknowledgement ada got; nil when she got none (a write that timed out).
	ack *Ack
	// downNode was committed down at downAt after the first read; "" when nobody was.
	downNode   string
	downAt     time.Duration
	secondRead time.Duration
	// parted are the stretches, as offsets from the first read, in which a member was not active.
	parted [][2]time.Duration
}

const monotoneRepair = 10 * time.Second

func monotoneLedger(t *testing.T, run monotoneRun) (*Ledger, *quietTB) {
	t.Helper()
	tb := &quietTB{TB: t}
	l := NewLedger(tb, LedgerOptions{DB: "app", Bucket: "users"})
	readAt := time.Now()
	watch := &MemberWatch{}
	if run.downNode != "" {
		watch.downs = []MemberDown{{Node: run.downNode, Epoch: 6, At: readAt.Add(run.downAt)}}
	}
	for _, span := range run.parted {
		watch.parted = append(watch.parted, timeSpan{start: readAt.Add(span[0]), end: readAt.Add(span[1])})
	}
	l.ExcuseLossesBy(watch, P1.StopBound(), monotoneRepair)
	if run.ack != nil {
		ack := *run.ack
		ack.Client, ack.ID, ack.Seq, ack.RF, ack.ServedBy, ack.At = "ada", "x", 8, 2, "n1", readAt.Add(-time.Second)
		l.FeedAck(ack)
	}
	l.FeedObs(Obs{Client: "bob", ID: "x", Writer: "ada", Seq: 8, Via: "n3", ServedBy: "n1", At: readAt, ViaRunning: true})
	l.FeedObs(Obs{Client: "bob", ID: "x", Seq: -1, Code: cluster.CodeNotFound, Via: "n2", At: readAt.Add(run.secondRead), ViaRunning: true})
	return l, tb
}

func monotoneVerdict(l *Ledger) Verdict {
	return ledgerSnapshot{acks: l.acks, obs: l.obs, events: l.events, ledger: l}.checkMonotone(nil)
}

// TestAReadOfAShortWriteMayGoBackWhenItsOwnerIsCommittedDown: BUG-1001. A reader sees
// a write that only its owner holds (applied_degraded, 1 of 2 copies); the owner is committed
// down and the pair opens without it, as the contract allows; the next read is NOT_FOUND. That
// is the declared loss seen through a read, and neither the online check nor the verdict may
// call it a stale read. Every other case is a stale read: the write was acknowledged by a
// majority; it has no acknowledgement on record, so nothing says it was short (a write that
// timed out may have reached both copies); the owner was never committed down; another node
// was; the down commit came after the later read; or it came after every member had been
// active for a whole repair time, when the copy holds the write too.
// [BREAK: FeedObs and checkMonotone ignore the member watch]
func TestAReadOfAShortWriteMayGoBackWhenItsOwnerIsCommittedDown(t *testing.T) {
	short := &Ack{Outcome: machine.OutcomeAppliedDegraded, Copies: 1}
	l, tb := monotoneLedger(t, monotoneRun{ack: short, downNode: "n1", downAt: time.Second, secondRead: 2 * time.Second})
	if len(tb.errors) != 0 {
		t.Errorf("the online check failed the test on a declared loss: %v", tb.errors)
	}
	if !slicesContain(tb.logs, "excused") {
		t.Errorf("the online check did not log the excused read: %v", tb.logs)
	}
	if verdict := monotoneVerdict(l); !verdict.OK || len(verdict.Excused) != 1 || !strings.Contains(verdict.Excused[0], "committed down at epoch 6") {
		t.Errorf("the verdict is %+v, want OK with the one read listed as excused", verdict)
	}
	// The copy was out for the middle of a long wait, so it never had a whole repair time.
	l, tb = monotoneLedger(t, monotoneRun{ack: short, downNode: "n1", downAt: 15 * time.Second, secondRead: 16 * time.Second,
		parted: [][2]time.Duration{{6 * time.Second, 9 * time.Second}}})
	if len(tb.errors) != 0 || !monotoneVerdict(l).OK {
		t.Errorf("a down commit 15 s after the read, with a member out from 6 s to 9 s, was not excused: online %v", tb.errors)
	}

	stale := []struct {
		name string
		run  monotoneRun
	}{
		{"two copies acknowledged the write", monotoneRun{ack: &Ack{Outcome: machine.OutcomeApplied, Copies: 2}, downNode: "n1", downAt: time.Second, secondRead: 2 * time.Second}},
		{"the write has no acknowledgement on record", monotoneRun{downNode: "n1", downAt: time.Second, secondRead: 2 * time.Second}},
		{"the owner was never committed down", monotoneRun{ack: short, secondRead: 2 * time.Second}},
		{"another node was committed down, not the one that served the read", monotoneRun{ack: short, downNode: "n2", downAt: time.Second, secondRead: 2 * time.Second}},
		{"the down commit came after the later read", monotoneRun{ack: short, downNode: "n1", downAt: 3 * time.Second, secondRead: 2 * time.Second}},
		{"every member was active for a whole repair time before the down commit", monotoneRun{ack: short, downNode: "n1", downAt: monotoneRepair + time.Second, secondRead: monotoneRepair + 2*time.Second}},
	}
	for _, tc := range stale {
		t.Run(tc.name, func(t *testing.T) {
			l, tb := monotoneLedger(t, tc.run)
			if len(tb.errors) != 1 {
				t.Errorf("the online check reported %v, want the one stale read", tb.errors)
			}
			if verdict := monotoneVerdict(l); verdict.OK {
				t.Errorf("the verdict is OK: %+v", verdict)
			}
		})
	}
}

func slicesContain(lines []string, part string) bool {
	for _, line := range lines {
		if strings.Contains(line, part) {
			return true
		}
	}
	return false
}
