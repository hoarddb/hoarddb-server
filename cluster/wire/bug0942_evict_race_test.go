package wire

import (
	"bytes"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/transport"
)

// TestBug0942APlaceGivenAwayUnderACallInFlightIsReleasedOnceAfterIt: a call of the old copier
// is still reading the pinned snapshot when the source gives its place away. The snapshot stays
// open until that call ends and is released exactly once after it; the new copier's cut opens
// only then, so the open snapshots never exceed incoming_seeds_max; and every call the old
// copier makes from the moment the place is gone is answered SEED_RESTART.
func TestBug0942APlaceGivenAwayUnderACallInFlightIsReleasedOnceAfterIt(t *testing.T) {
	rig := newT2Rig(t, SeedOptions{IncomingMax: 1, ResumeHold: 300 * time.Second, ChunkEntries: 2})
	rig.writes(6)
	rig.mustAccept(rig.register("r1", t2ID(1), 0, nil))
	if reply := rig.ack("r1", t2ID(1), 1<<20); t2Kind(reply) != transport.KindSeedChunk {
		t.Fatalf("r1's first ack got %s, want SEED_CHUNK", rig.describe(reply))
	}
	rig.src.mu.Lock()
	old := rig.src.pins[t2ID(1)]
	rig.src.mu.Unlock()
	// A call holds its pin's lock, and no other, while it reads the snapshot.
	old.mu.Lock()
	rig.advance(20 * time.Second)

	accepted := make(chan *transport.Message, 1)
	go func() {
		msg := t2Message(transport.EncodeSeedRegister(transport.SeedRegister{Header: transport.Envelope{Epoch: 1, Slot: t2Slot, DBID: t2DB}, SeedID: t2ID(2)}))
		reply, err := rig.src.Serve("n2", msg)
		if err != nil {
			t.Errorf("SEED_REGISTER of the new copier: %v", err)
		}
		accepted <- reply
	}()
	deadline := time.Now().Add(10 * time.Second)
	for {
		rig.src.mu.Lock()
		gone := rig.src.pins[t2ID(1)] == nil
		rig.src.mu.Unlock()
		if gone {
			break
		}
		if time.Now().After(deadline) {
			old.mu.Unlock()
			t.Fatal("the source never took the idle place out of its table")
		}
		time.Sleep(time.Millisecond)
	}
	// The place is the new copier's. The old copier's other calls find no pin, at once.
	if reason := rig.restartReason(rig.ack("r1", t2ID(1), 1<<20)); reason != seedRestartPinGone {
		t.Errorf("an ack of the old copier while its place was being released got reason %d, want %d", reason, seedRestartPinGone)
	}
	if reason := rig.restartReason(rig.register("r1", t2ID(1), seedMaskResume, t2Key(2))); reason != seedRestartPinGone {
		t.Errorf("a resume of the old copier while its place was being released got reason %d, want %d", reason, seedRestartPinGone)
	}
	select {
	case reply := <-accepted:
		t.Errorf("the new copier was answered (%s) while a call was still reading the old snapshot", rig.describe(reply))
		accepted <- reply
	case <-time.After(50 * time.Millisecond):
	}
	if open, discards := rig.kv.open.Load(), rig.kv.discards.Load(); open != 1 || discards != 0 || old.closed {
		t.Errorf("under the call in flight: %d open snapshots, %d Discard calls, closed %v; want the old snapshot alone, still open", open, discards, old.closed)
	}
	old.mu.Unlock()

	rig.mustAccept(<-accepted)
	evictCounts(t, rig, 1)
	old.mu.Lock()
	closed := old.closed
	old.mu.Unlock()
	if !closed {
		t.Error("the pin that lost its place is not closed")
	}
	if reason := rig.restartReason(rig.ack("r1", t2ID(1), 1<<20)); reason != seedRestartPinGone {
		t.Errorf("a later ack of the old copier got reason %d, want %d", reason, seedRestartPinGone)
	}
	if keys := t2Keys(rig.stream("n2", t2ID(2), 1<<20)); len(keys) != 6 {
		t.Errorf("the new copier read %d keys, want 6", len(keys))
	}
	evictCounts(t, rig, 0)
}

// evictCreditTracked reports whether the source still tracks a credit window for seed id. Every
// pin that leaves the table must take its window with it: the tracker is bounded, and a window
// left behind for each lost place would end with the source refusing every registration.
func evictCreditTracked(rig *t2Rig, id [16]byte) bool {
	rig.src.mu.Lock()
	defer rig.src.mu.Unlock()
	_, tracked := rig.src.credit.Window(id)
	return tracked
}

// TestBug0942AResumeWaitingOnAPlaceThatIsGivenAwayIsRestarted: the old copier's resume
// registration found its pin and waits behind a call that is still reading the snapshot; 20 s
// later the place goes to a new copier. The resume must not be accepted on a pin that left the
// table, and must not reopen its credit window, whichever of the two gets the pin's lock first.
func TestBug0942AResumeWaitingOnAPlaceThatIsGivenAwayIsRestarted(t *testing.T) {
	for round := range 20 {
		rig := newT2Rig(t, SeedOptions{IncomingMax: 1, ResumeHold: 300 * time.Second, ChunkEntries: 2})
		rig.writes(6)
		rig.mustAccept(rig.register("r1", t2ID(1), 0, nil))
		rig.src.mu.Lock()
		old := rig.src.pins[t2ID(1)]
		rig.src.mu.Unlock()
		old.mu.Lock()

		serve := func(from string, id [16]byte, mask byte) chan *transport.Message {
			answered := make(chan *transport.Message, 1)
			go func() {
				msg := t2Message(transport.EncodeSeedRegister(transport.SeedRegister{Header: transport.Envelope{Epoch: 1, Slot: t2Slot, DBID: t2DB}, SeedID: id, Mask: mask}))
				reply, err := rig.src.Serve(from, msg)
				if err != nil {
					t.Errorf("SEED_REGISTER from %s: %v", from, err)
				}
				answered <- reply
			}()
			return answered
		}
		await := func(what string, done func() bool) {
			t.Helper()
			deadline := time.Now().Add(10 * time.Second)
			for {
				rig.src.mu.Lock()
				ok := done()
				rig.src.mu.Unlock()
				if ok {
					return
				}
				if time.Now().After(deadline) {
					old.mu.Unlock()
					t.Fatalf("round %d: timed out waiting for %s", round, what)
				}
				time.Sleep(200 * time.Microsecond)
			}
		}

		rig.advance(time.Second)
		resumeAt := time.Unix(0, rig.now.Load())
		resumed := serve("r1", t2ID(1), seedMaskResume)
		await("the resume to find its pin", func() bool { return old.touched.Equal(resumeAt) })
		rig.advance(20 * time.Second)
		accepted := serve("n2", t2ID(2), 0)
		await("the place to leave the table", func() bool { return rig.src.pins[t2ID(1)] == nil })
		old.mu.Unlock()

		if reason := rig.restartReason(<-resumed); reason != seedRestartPinGone {
			t.Errorf("round %d: the resume got SEED_RESTART reason %d, want %d", round, reason, seedRestartPinGone)
		}
		rig.mustAccept(<-accepted)
		if evictCreditTracked(rig, t2ID(1)) {
			t.Fatalf("round %d: the source still tracks a credit window for the seed whose place it gave away", round)
		}
		evictCounts(t, rig, 1)
		rig.src.Close()
	}
}

// TestBug0942APlaceGivenAwayWhileItsCutIsTakenIsNeverAccepted: a new pin waits for the pair's
// lock to take its cut for longer than the grace, and its place goes to the next copier. The
// first registration must not be accepted on a pin that left the table: it is answered
// SEED_RESTART, its snapshot is released once and no credit window is left for it.
func TestBug0942APlaceGivenAwayWhileItsCutIsTakenIsNeverAccepted(t *testing.T) {
	rig := newT2Rig(t, SeedOptions{IncomingMax: 1, ResumeHold: 300 * time.Second})
	rig.writes(3)
	serve := func(from string, id [16]byte) chan *transport.Message {
		answered := make(chan *transport.Message, 1)
		go func() {
			msg := t2Message(transport.EncodeSeedRegister(transport.SeedRegister{Header: transport.Envelope{Epoch: 1, Slot: t2Slot, DBID: t2DB}, SeedID: id}))
			reply, err := rig.src.Serve(from, msg)
			if err != nil {
				t.Errorf("SEED_REGISTER from %s: %v", from, err)
			}
			answered <- reply
		}()
		return answered
	}
	tabled := func(id [16]byte) bool {
		deadline := time.Now().Add(10 * time.Second)
		for time.Now().Before(deadline) {
			rig.src.mu.Lock()
			pin := rig.src.pins[id]
			rig.src.mu.Unlock()
			if pin != nil {
				return true
			}
			time.Sleep(200 * time.Microsecond)
		}
		return false
	}

	// A write holds the pair's lock: no cut can be taken until it lets go.
	locked, unlock := make(chan struct{}), make(chan struct{})
	var writer sync.WaitGroup
	writer.Add(1)
	go func() {
		defer writer.Done()
		rig.pairs.With(t2Slot, t2DB, func(*cluster.Pair) {
			close(locked)
			<-unlock
		})
	}()
	<-locked
	first := serve("r1", t2ID(1))
	if !tabled(t2ID(1)) {
		close(unlock)
		t.Fatal("the first registration never entered the table")
	}
	rig.advance(20 * time.Second)
	second := serve("n2", t2ID(2))
	if !tabled(t2ID(2)) {
		close(unlock)
		t.Fatal("the second registration was not given the idle place")
	}
	if pins, open := rig.src.Pins(), rig.kv.open.Load(); pins != 1 || open != 0 {
		t.Errorf("%d pins and %d open snapshots while both cuts wait, want 1 and 0", pins, open)
	}
	close(unlock)
	writer.Wait()

	if reason := rig.restartReason(<-first); reason != seedRestartPinGone {
		t.Errorf("the registration whose place was given away got reason %d, want %d", reason, seedRestartPinGone)
	}
	rig.mustAccept(<-second)
	if evictCreditTracked(rig, t2ID(1)) {
		t.Error("the source tracks a credit window for the seed whose place it gave away")
	}
	evictCounts(t, rig, 1)
	if keys := t2Keys(rig.stream("n2", t2ID(2), 1<<20)); len(keys) != 3 {
		t.Errorf("the copier that got the place read %d keys, want 3", len(keys))
	}
	evictCounts(t, rig, 0)
}

// evictCopier is one receiver of the hammer below: it copies the pair again and again, each
// attempt under a new seed id, and checks every key it is handed against the one it expects.
type evictCopier struct {
	t        *testing.T
	rig      *t2Rig
	name     string
	number   byte
	keys     int
	attempts uint32

	copies, restarts, resumes *atomic.Int64
}

// restarted counts a SEED_RESTART and checks the source kept nothing of the attempt.
func (c *evictCopier) restarted(id [16]byte) bool {
	c.restarts.Add(1)
	if evictCreditTracked(c.rig, id) {
		c.t.Errorf("%s: the source restarted seed %x and still tracks its credit window", c.name, id)
	}
	return false
}

func (c *evictCopier) serve(payload []byte, err error) *transport.Message {
	reply, serveErr := c.rig.src.Serve(c.name, t2Message(payload, err))
	if serveErr != nil {
		c.t.Errorf("%s: %v", c.name, serveErr)
	}
	return reply
}

// copyOnce runs one attempt to its end: true when the final chunk arrived and every key of the
// pair was handed over exactly once and in order, false when the source restarted the attempt.
// A third of the acks are replaced by a resume registration from the last key, as a copier
// whose connection broke sends.
func (c *evictCopier) copyOnce() bool {
	c.attempts++
	id := [16]byte{c.number, byte(c.attempts), byte(c.attempts >> 8), byte(c.attempts >> 16)}
	header := transport.Envelope{Epoch: 1, Slot: t2Slot, DBID: t2DB}
	var accept transport.SeedAccept
	for {
		reply := c.serve(transport.EncodeSeedRegister(transport.SeedRegister{Header: header, SeedID: id}))
		if t2Kind(reply) == transport.KindSeedAccept {
			decoded, err := transport.DecodeSeedAccept(payloadOf(*reply))
			if err != nil || decoded.Resume {
				c.t.Errorf("%s: a new attempt was accepted with resume %v (err %v)", c.name, decoded.Resume, err)
				return false
			}
			accept = decoded
			break
		}
		if t2Kind(reply) == transport.KindSeedRestart {
			// The place was given to the next copier while this one's cut was being taken (the
			// hammer's clock passes the grace every few hundred microseconds).
			return c.restarted(id)
		}
		if t2Kind(reply) != transport.KindSeedBusy {
			c.t.Errorf("%s: a new attempt got %s, want SEED_ACCEPT, SEED_BUSY or SEED_RESTART", c.name, c.rig.describe(reply))
			return false
		}
		time.Sleep(50 * time.Microsecond)
	}
	next := uint64(1)
	for call := 0; ; call++ {
		if call%3 == 2 && next > 1 {
			reply := c.serve(transport.EncodeSeedRegister(transport.SeedRegister{Header: header, SeedID: id, Mask: seedMaskResume, Cursor: t2Key(next - 1)}))
			switch t2Kind(reply) {
			case transport.KindSeedRestart:
				return c.restarted(id)
			case transport.KindSeedAccept:
				resumed, err := transport.DecodeSeedAccept(payloadOf(*reply))
				if err != nil || !resumed.Resume || resumed.Cut != accept.Cut {
					c.t.Errorf("%s: a resume of seed %x was accepted with resume %v cut %+v (err %v), want the pinned cut %+v", c.name, id, resumed.Resume, resumed.Cut, err, accept.Cut)
					return false
				}
				c.resumes.Add(1)
			default:
				c.t.Errorf("%s: a resume got %s, want SEED_ACCEPT or SEED_RESTART", c.name, c.rig.describe(reply))
				return false
			}
		}
		reply := c.serve(transport.EncodeSeedAck(transport.SeedAck{Header: header, SeedID: id, Applied: accept.Cut, CreditBytes: 1 << 20}), nil)
		if t2Kind(reply) == transport.KindSeedRestart {
			return c.restarted(id)
		}
		if t2Kind(reply) != transport.KindSeedChunk {
			c.t.Errorf("%s: an ack got %s, want SEED_CHUNK or SEED_RESTART", c.name, c.rig.describe(reply))
			return false
		}
		chunk, err := transport.DecodeSeedChunk(append([]byte(nil), payloadOf(*reply)...))
		if err != nil {
			c.t.Errorf("%s: decoding SEED_CHUNK: %v", c.name, err)
			return false
		}
		for _, entry := range chunk.Entries {
			if !bytes.Equal(entry.Key, t2Key(next)) {
				c.t.Errorf("%s: seed %x handed over key %q where %q was due: a stream went on from a position its attempt did not hold", c.name, id, entry.Key, t2Key(next))
				return false
			}
			next++
		}
		if chunk.Final {
			if next != uint64(c.keys)+1 {
				c.t.Errorf("%s: seed %x ended with its final chunk after %d of %d keys", c.name, id, next-1, c.keys)
				return false
			}
			// The ack of the final chunk ends the seed, unless the place went in between.
			if end := c.serve(transport.EncodeSeedAck(transport.SeedAck{Header: header, SeedID: id, Applied: accept.Cut, CreditBytes: 1 << 20}), nil); end != nil && t2Kind(end) != transport.KindSeedRestart {
				c.t.Errorf("%s: the ack of the final chunk got %s", c.name, c.rig.describe(end))
			}
			c.copies.Add(1)
			return true
		}
	}
}

// TestBug0942PlacesGivenAwayUnderConcurrentCopiersNeverLeakOrMix: six copiers contend for two
// places while the clock keeps running past the grace, so places are given away under acks,
// resumes and registrations in flight. Run it under -race. The table never holds more than
// incoming_seeds_max, every stream that reaches its final chunk handed over the whole pair in
// order (no attempt goes on from another's position), and at the end every snapshot that was
// opened was released exactly once.
func TestBug0942PlacesGivenAwayUnderConcurrentCopiersNeverLeakOrMix(t *testing.T) {
	const places, copiers, keys = 2, 6, 40
	rig := newT2Rig(t, SeedOptions{IncomingMax: places, ResumeHold: 24 * time.Hour, ChunkEntries: 4})
	rig.writes(keys)

	var copies, restarts, resumes atomic.Int64
	stop := make(chan struct{})
	var background, receivers sync.WaitGroup
	background.Add(2)
	go func() {
		defer background.Done()
		for {
			select {
			case <-stop:
				return
			case <-time.After(300 * time.Microsecond):
				rig.advance(20 * time.Second)
			}
		}
	}()
	go func() {
		defer background.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			if pins := rig.src.Pins(); pins > places {
				t.Errorf("the source holds %d places, more than its incoming_seeds_max of %d", pins, places)
				return
			}
			time.Sleep(20 * time.Microsecond)
		}
	}()
	deadline := time.Now().Add(3 * time.Second)
	for n := range copiers {
		receivers.Add(1)
		go func() {
			defer receivers.Done()
			copier := &evictCopier{t: t, rig: rig, name: fmt.Sprintf("r%d", n), number: byte(n + 1), keys: keys, copies: &copies, restarts: &restarts, resumes: &resumes}
			for time.Now().Before(deadline) && !t.Failed() {
				copier.copyOnce()
			}
		}()
	}
	receivers.Wait()
	close(stop)
	background.Wait()

	if copies.Load() == 0 || restarts.Load() == 0 || resumes.Load() == 0 {
		t.Errorf("%d whole copies, %d restarts and %d resumes: the run must see each at least once to mean anything", copies.Load(), restarts.Load(), resumes.Load())
	}
	// Whatever places are left belong to attempts that were abandoned: as many snapshots as
	// pins, none released twice, and Close releases the rest.
	evictCounts(t, rig, rig.src.Pins())
	rig.src.Close()
	evictCounts(t, rig, 0)
	t.Logf("%d whole copies, %d restarts, %d resumes, %d snapshots opened", copies.Load(), restarts.Load(), resumes.Load(), rig.kv.opened.Load())
}
