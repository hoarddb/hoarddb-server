package wire

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// TestReadIndexFlightSharesARoundOnlyWithLoginsBeforeIt (login spec §17 item 1, one round per
// login and no more): ten logins that arrive while a read-index ask runs share the next ask, not
// the running one, so eleven logins cost two asks and none of the ten is answered by a round that
// started before it. Break: let a login join the round in flight; red (the ten read 1). Break: ask
// once per login; red (eleven asks).
func TestReadIndexFlightSharesARoundOnlyWithLoginsBeforeIt(t *testing.T) {
	var flight readIndexFlight
	var asks atomic.Int64
	running := make(chan struct{})
	release := make(chan struct{})
	ask := func(context.Context) (int64, error) {
		n := asks.Add(1)
		if n == 1 {
			close(running)
			<-release
		}
		return n, nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	first := make(chan int64, 1)
	go func() {
		seq, err := flight.share(ctx, ask)
		if err != nil {
			t.Error(err)
		}
		first <- seq
	}()
	<-running
	var later sync.WaitGroup
	answers := make(chan int64, 10)
	for range 10 {
		later.Add(1)
		go func() {
			defer later.Done()
			seq, err := flight.share(ctx, ask)
			if err != nil {
				t.Error(err)
			}
			answers <- seq
		}()
	}
	// The ten are parked on the running round; nothing they do changes the flight until it ends.
	time.Sleep(100 * time.Millisecond)
	close(release)
	later.Wait()
	close(answers)
	if got := <-first; got != 1 {
		t.Fatalf("the first login read %d, want the first round's 1", got)
	}
	for seq := range answers {
		if seq != 2 {
			t.Fatalf("a login that arrived during the first round read %d, want the second round's 2", seq)
		}
	}
	if got := asks.Load(); got != 2 {
		t.Fatalf("eleven logins made %d asks, want 2", got)
	}
}

// TestReadIndexFlightGivesUpWithItsLogin: a login whose bound ends while it waits for another's
// round returns its own context's error at once.
func TestReadIndexFlightGivesUpWithItsLogin(t *testing.T) {
	var flight readIndexFlight
	release := make(chan struct{})
	running := make(chan struct{})
	go func() {
		_, _ = flight.share(context.Background(), func(context.Context) (int64, error) {
			close(running)
			<-release
			return 1, nil
		})
	}()
	<-running
	defer close(release)
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if _, err := flight.share(ctx, func(context.Context) (int64, error) { return 2, nil }); err == nil {
		t.Fatal("a login whose bound ended got an answer")
	}
}
