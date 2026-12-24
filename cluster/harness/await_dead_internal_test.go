package harness

import (
	"fmt"
	"maps"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// failFastTB records the first Fatalf and ends the calling goroutine, as testing.T does, so a
// test can read the message a harness wait fails with instead of failing itself.
type failFastTB struct {
	testing.TB
	fatal chan string
}

func (f *failFastTB) Fatalf(format string, args ...any) {
	f.fatal <- fmt.Sprintf(format, args...)
	runtime.Goexit()
}

// TestAwaitLeasesFailsFastOnARunningMemberCommittedDead: BUG-1199. A member the failure detector
// committed dead while its process runs on is refused admission for good (only replace-node
// re-admits it), so the lease wait can never succeed. It must name that at once, not burn its
// whole timeout and report a lease that "is missing".
func TestAwaitLeasesFailsFastOnARunningMemberCommittedDead(t *testing.T) {
	profile := maps.Clone(P0)
	profile["dead_ms"] = 3000
	c := NewCluster(t, 3, Options{Timings: profile})
	leader := c.AwaitLeader(10 * time.Second)
	var victim string
	var others []string
	for _, id := range c.IDs() {
		if id != leader && victim == "" {
			victim = id
		} else {
			others = append(others, id)
		}
	}
	c.Partition([]string{victim}, others)
	c.Await(victim+" to be committed dead", 40*time.Second, func() bool {
		for _, m := range c.Node(c.AwaitLeader(10 * time.Second)).State().Members {
			if m.ID == victim {
				return m.State == cluster.MemberDead
			}
		}
		return false
	})
	c.Heal()

	waiter := &failFastTB{TB: t, fatal: make(chan string, 1)}
	c.tb = waiter
	began := time.Now()
	done := make(chan struct{})
	go func() {
		defer close(done)
		c.AwaitLeases(30 * time.Second)
	}()
	<-done
	c.tb = t
	select {
	case msg := <-waiter.fatal:
		want := "PRECONDITION NOT REACHED: member " + victim + " is running but committed dead"
		if !strings.Contains(msg, want) {
			t.Fatalf("the wait failed with %q, want it to contain %q", msg, want)
		}
		if took := time.Since(began); took > 5*time.Second {
			t.Fatalf("the wait took %s to name a member committed dead, want a few seconds", took.Round(time.Millisecond))
		}
	default:
		t.Fatalf("the wait returned after %s without failing although %s is committed dead (members: %s)", time.Since(began).Round(time.Millisecond), victim, c.memberStates())
	}
}
