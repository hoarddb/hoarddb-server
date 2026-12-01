package wire

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/transport"
)

// evictPull is a real Puller against a real SeedSource that has one seed place and a clock the
// test moves, so the test can give the puller's place to another copier (n3) mid-copy.
type evictPull struct {
	t     *testing.T
	owner *t3Source
	slot  uint16
	epoch uint64
	clock atomic.Int64

	mu sync.Mutex
	// accepts and restarts are the SEED_ACCEPT and SEED_RESTART answers the puller got, in order.
	accepts  []transport.SeedAccept
	restarts []transport.SeedRestart
}

func newEvictPull(t *testing.T, rig *t3Rig, keys int) *evictPull {
	t.Helper()
	pull := &evictPull{t: t, slot: rig.slot, epoch: uint64(rig.state.Epoch)}
	pull.clock.Store(time.Unix(1000, 0).UnixNano())
	pull.owner = t3NewSource(t, "x", "x", pull.epoch, SeedOptions{
		ChunkEntries: 3, IncomingMax: 1, ResumeHold: 300 * time.Second, BusyRetryAfter: 5 * time.Millisecond,
		Now: func() time.Time { return time.Unix(0, pull.clock.Load()) },
	})
	rig.owner, rig.sources = "x", map[string]*t3Source{"x": pull.owner}
	pull.owner.fill(t, rig.slot, reconDB, keys, t3Cut(t, rig), 0)
	return pull
}

// silence moves the source's clock past the grace: every place it holds is now idle for 20 s more.
func (p *evictPull) silence() { p.clock.Add(int64(20 * time.Second)) }

// otherCopier registers n3 for the pair under seed id and returns the kind of the answer.
func (p *evictPull) otherCopier(id byte) byte {
	p.t.Helper()
	msg := t2Message(transport.EncodeSeedRegister(transport.SeedRegister{Header: transport.Envelope{Epoch: p.epoch, Slot: p.slot, DBID: reconDB}, SeedID: [16]byte{id}}))
	reply, err := p.owner.src.Serve("n3", msg)
	if err != nil {
		p.t.Errorf("SEED_REGISTER of the other copier: %v", err)
		return 0
	}
	return t2Kind(reply)
}

// takeThePlace is what the bug's fix does to a silent copier: 20 s pass without a call from the
// puller, another copier registers and is given the only place. The first key then goes away at
// the source, so a receiver that kept what it had copied (a resume) would end with one key the
// source does not hold; only a re-copy on a reset range ends equal.
func (p *evictPull) takeThePlace() {
	p.t.Helper()
	p.silence()
	if kind := p.otherCopier(77); kind != transport.KindSeedAccept {
		p.t.Errorf("the other copier got kind 0x%02x from a source whose only place was idle for 20 s, want SEED_ACCEPT", kind)
	}
	batch := p.owner.kv.NewBatch()
	defer batch.Discard()
	if err := batch.Delete(t3Key(p.slot, reconDB, 0)); err != nil {
		p.t.Error(err)
	}
	if err := batch.Commit(true); err != nil {
		p.t.Error(err)
	}
}

// watch records the answers the puller gets and keeps the table's bound in view. On SEED_BUSY
// it lets the other copier go silent, so the puller's next registration takes the place back.
func (p *evictPull) watch(reply *transport.Message) {
	if pins := p.owner.src.Pins(); pins > 1 {
		p.t.Errorf("the source holds %d places, more than its incoming_seeds_max of 1", pins)
	}
	if reply == nil {
		return
	}
	payload := append([]byte(nil), payloadOf(*reply)...)
	p.mu.Lock()
	defer p.mu.Unlock()
	switch reply.Env.Kind {
	case transport.KindSeedAccept:
		if accept, err := transport.DecodeSeedAccept(payload); err == nil {
			p.accepts = append(p.accepts, accept)
		}
	case transport.KindSeedRestart:
		if restart, err := transport.DecodeSeedRestart(payload); err == nil {
			p.restarts = append(p.restarts, restart)
		}
	case transport.KindSeedBusy:
		p.silence()
	}
}

// recopied fails unless the puller was told its pin is gone and its last accepted attempt was a
// new one (not a resume) under another seed id than first, and the receiver's range is the
// source's, key for key.
func (p *evictPull) recopied(rig *t3Rig, first [16]byte, wantKeys int) {
	p.t.Helper()
	p.mu.Lock()
	accepts, restarts := p.accepts, p.restarts
	p.mu.Unlock()
	gone := false
	for _, restart := range restarts {
		gone = gone || restart.SeedID == first && restart.Reason == seedRestartPinGone
	}
	if !gone {
		p.t.Errorf("the puller was never answered SEED_RESTART (pin gone) for seed %x; restarts %+v", first, restarts)
	}
	if len(accepts) == 0 {
		p.t.Fatal("the puller was never accepted")
	}
	if last := accepts[len(accepts)-1]; last.Resume || last.SeedID == first {
		p.t.Errorf("the attempt that finished is seed %x resume %v, want a new attempt after seed %x lost its place", last.SeedID, last.Resume, first)
	}
	for _, accept := range accepts {
		// The callers record no accept from before the place was given away except the first
		// attempt's own, which is not a resume: any resume here continued a dropped snapshot.
		if accept.Resume {
			p.t.Errorf("seed %x was resumed although the source had given a place away", accept.SeedID)
		}
	}
	got := t3Dump(p.t, rig.kv, rig.slot, reconDB)
	t3SameEntries(p.t, got, p.owner.dump(p.t, rig.slot, reconDB))
	if len(got) != wantKeys {
		p.t.Errorf("the receiver holds %d keys, want %d", len(got), wantKeys)
	}
	if kind := p.otherCopier(78); kind != transport.KindSeedAccept {
		p.t.Errorf("after the pull finished the source answered a new copier with kind 0x%02x, want SEED_ACCEPT: a place was leaked", kind)
	}
	if pins := p.owner.src.Pins(); pins != 1 {
		p.t.Errorf("the source holds %d places after the pull finished and one copier registered, want 1", pins)
	}
}

// TestBug0942ACopierThatLosesItsPlaceMidStreamRecopiesThePair: the puller has applied two
// chunks when the source gives its place to another copier. Its next ack is answered
// SEED_RESTART, it starts a new attempt on a reset range (waiting on SEED_BUSY until the other
// copier is silent in turn), and ends with exactly the source's keys: the key that went away at
// the source after the first attempt's chunks is not kept.
func TestBug0942ACopierThatLosesItsPlaceMidStreamRecopiesThePair(t *testing.T) {
	rig := newT3Rig(t, t3Options{seed: SeedOptions{BusyRetryAfter: 5 * time.Millisecond}})
	pull := newEvictPull(t, rig, 12)
	var chunks atomic.Int64
	var taken atomic.Bool
	rig.wrap = func(_ string, _ transport.Message, reply *transport.Message, err error) (*transport.Message, error) {
		pull.watch(reply)
		if reply != nil && reply.Env.Kind == transport.KindSeedChunk && chunks.Add(1) == 2 && taken.CompareAndSwap(false, true) {
			pull.takeThePlace()
		}
		return reply, err
	}
	rig.pullUntil("the pull that lost its place to finish", func() bool { return rig.isReady() && pull.owner.src.Pins() == 0 })
	if !taken.Load() {
		t.Fatal("the test never gave the place away")
	}
	pull.mu.Lock()
	first := pull.accepts[0].SeedID
	pull.mu.Unlock()
	pull.recopied(rig, first, 11)
}

// TestBug0942ACopierThatComesBackAfterItsPlaceWentResumesNothing: the puller's process dies
// with a cursor on disk, the source gives its place away while it is down, and the rebooted
// puller registers a resume from that cursor. The source no longer holds the snapshot the
// cursor belongs to, so the answer is SEED_RESTART and the pair is copied again from an empty
// range; the pair is never made ready from the old partial copy.
func TestBug0942ACopierThatComesBackAfterItsPlaceWentResumesNothing(t *testing.T) {
	badger := t3OpenKV(t, t.TempDir())
	t.Cleanup(func() {
		if err := badger.Close(); err != nil {
			t.Errorf("closing the receiver store: %v", err)
		}
	})
	rig := newT3Rig(t, t3Options{kv: badger})
	pull := newEvictPull(t, rig, 12)
	var chunks atomic.Int64
	rig.wrap = func(_ string, _ transport.Message, reply *transport.Message, err error) (*transport.Message, error) {
		if reply != nil && reply.Env.Kind == transport.KindSeedChunk && chunks.Add(1) > 2 {
			return nil, errors.New("connection reset")
		}
		return reply, err
	}
	rig.pullUntil("two chunks and a dead connection", func() bool { return chunks.Load() > 2 })
	first, _ := rig.rec.Record(rig.slot, reconDB)
	if len(first.Cursor) == 0 {
		t.Fatal("the record has no cursor after two chunks")
	}
	partial := len(t3Dump(t, badger, rig.slot, reconDB))
	if partial == 0 || partial >= 12 {
		t.Fatalf("the killed pull left %d keys, want a partial copy", partial)
	}

	pull.takeThePlace()

	rebooted := newT3Rig(t, t3Options{kv: badger, seed: SeedOptions{BusyRetryAfter: 5 * time.Millisecond}})
	rebooted.owner, rebooted.sources = "x", map[string]*t3Source{"x": pull.owner}
	var readyEarly atomic.Bool
	rebooted.wrap = func(_ string, _ transport.Message, reply *transport.Message, err error) (*transport.Message, error) {
		pull.watch(reply)
		// Until a new attempt is accepted the record must not be ready: all it has is the
		// partial copy of a snapshot the source dropped.
		pull.mu.Lock()
		accepted := len(pull.accepts) > 0
		pull.mu.Unlock()
		if !accepted && rebooted.isReady() {
			readyEarly.Store(true)
		}
		return reply, err
	}
	rebooted.pullUntil("the returned pull to finish", func() bool { return rebooted.isReady() && pull.owner.src.Pins() == 0 })
	if readyEarly.Load() {
		t.Error("the pair was ready before any new attempt was accepted: a partial copy was called complete")
	}

	registers := rebooted.requests(transport.KindSeedRegister)
	if len(registers) == 0 {
		t.Fatal("the returned pull never registered")
	}
	reg, err := transport.DecodeSeedRegister(payloadOf(registers[0]))
	if err != nil {
		t.Fatal(err)
	}
	if reg.Mask&seedMaskResume == 0 || !bytes.Equal(reg.Cursor, first.Cursor) || reg.SeedID != first.SeedID {
		t.Errorf("the first registration after the reboot is mask %d cursor %x seed %x, want a resume from %x of seed %x", reg.Mask, reg.Cursor, reg.SeedID, first.Cursor, first.SeedID)
	}
	pull.recopied(rebooted, first.SeedID, 11)
}

// TestBug0942APullPastItsFinalChunkKeepsItsPlaceAndFinishes: the puller holds every chunk of
// its snapshot and is silent for 20 s (its drain) while another copier asks for the source's
// only place. The place is not given away after the final chunk: the other copier is told to
// wait, and the pull closes its seed and ends with the source's keys. What this rig cannot show
// is the closing round's role check (its catch-up does not go through Node.mayCatchUp); that is
// TestBug0942APlaceWhoseFinalChunkWasSentIsNotGivenAwayWhileItsCopierDrains.
func TestBug0942APullPastItsFinalChunkKeepsItsPlaceAndFinishes(t *testing.T) {
	rig := newT3Rig(t, t3Options{seed: SeedOptions{BusyRetryAfter: 5 * time.Millisecond}})
	pull := newEvictPull(t, rig, 7)
	var asked atomic.Bool
	var restarts atomic.Int64
	rig.wrap = func(_ string, _ transport.Message, reply *transport.Message, err error) (*transport.Message, error) {
		if reply != nil && reply.Env.Kind == transport.KindSeedRestart {
			restarts.Add(1)
		}
		if reply != nil && reply.Env.Kind == transport.KindSeedChunk {
			chunk, decodeErr := transport.DecodeSeedChunk(append([]byte(nil), payloadOf(*reply)...))
			if decodeErr != nil {
				t.Error(decodeErr)
			}
			if chunk.Final && asked.CompareAndSwap(false, true) {
				pull.silence()
				if kind := pull.otherCopier(77); kind != transport.KindSeedBusy {
					t.Errorf("the other copier got kind 0x%02x while the puller was past its final chunk, want SEED_BUSY", kind)
				}
			}
		}
		return reply, err
	}
	rig.pullUntil("the pull to finish", func() bool { return rig.isReady() && pull.owner.src.Pins() == 0 })
	if !asked.Load() {
		t.Fatal("the test never asked for the place")
	}
	if restarts.Load() != 0 {
		t.Errorf("the pull was restarted %d times after its final chunk, want none", restarts.Load())
	}
	got := t3Dump(t, rig.kv, rig.slot, reconDB)
	t3SameEntries(t, got, pull.owner.dump(t, rig.slot, reconDB))
	if len(got) != 7 {
		t.Errorf("the receiver holds %d keys, want 7", len(got))
	}
}

// TestBug0942AFencedClosingRoundSaysThePlaceMayBeGone: a joining node's closing-round catch-up
// is served only while its source keeps its seed place. When the place is gone (the hold ran
// out during a long drain, or the source lost its standing) the source's refusal is the uniform
// EPOCH_FENCED text, which says nothing of seeds. The pull's waiting text adds what that means
// here and what happens next.
func TestBug0942AFencedClosingRoundSaysThePlaceMayBeGone(t *testing.T) {
	rig := newT3Rig(t, t3Options{})
	pull := newEvictPull(t, rig, 4)
	rig.catchRefusal = func(source string) error {
		return &cluster.Error{Code: cluster.CodeEpochFenced, Message: cluster.CodeEpochFenced.Text(cluster.CondEpochFenced, map[string]string{
			"kind": "CATCHUP_REQ", "node": testSelf, "e": "3", "e_seen": "3",
		})}
	}
	var detail string
	rig.pullUntil("the waiting text of a fenced closing round", func() bool {
		status, ok := rig.puller.Status(rig.slot, reconDB)
		if ok {
			detail = status.Detail
		}
		return ok && strings.Contains(detail, "CATCHUP_REQ")
	})
	for _, want := range []string{"seed place", "replication.seed_resume_hold_seconds", "copies the pair again"} {
		if !strings.Contains(detail, want) {
			t.Errorf("the waiting text %q does not contain %q", detail, want)
		}
	}
	if pull.owner.src.Pins() > 1 {
		t.Errorf("the source holds %d places, more than its one", pull.owner.src.Pins())
	}
}

// TestBug0942ALivePullPacedSlowerThanTheGraceIsDisplacedAtAFullSource states the floor the grace
// puts under replication.seed_bytes_per_second, and what crossing it costs. The receiver's
// pacer makes the pull wait for each chunk's share of the rate before its next SEED_ACK, up to
// half of seed_idle_seconds; here a chunk's share is over 15 s. The pull is alive and on
// schedule, yet at a source whose places are all taken its place goes to the copier that asks
// during that wait. It is restarted, copies the pair again and ends with the source's data.
// This is the documented cost of the grace, pinned so that a change to it is seen; with a place free at the source the same pull is never displaced.
func TestBug0942ALivePullPacedSlowerThanTheGraceIsDisplacedAtAFullSource(t *testing.T) {
	var pull *evictPull
	var displaced atomic.Bool
	var longest atomic.Int64
	pacer := newSeedPacer(seedPacerConfig{
		// Three entries of about 30 bytes at 4 bytes a second: more than 15 s a chunk.
		BytesPerSecond: 4,
		Now:            func() time.Time { return time.Unix(0, pull.clock.Load()) },
		Sleep: func(ctx context.Context, wait time.Duration) error {
			// The wait passes on the source's clock, and during the first one over the grace
			// another copier asks the source for a place.
			pull.clock.Add(int64(wait))
			if int64(wait) > longest.Load() {
				longest.Store(int64(wait))
			}
			if wait > seedEvictGrace && displaced.CompareAndSwap(false, true) {
				if kind := pull.otherCopier(77); kind != transport.KindSeedAccept {
					t.Errorf("the other copier got kind 0x%02x while the paced pull waited %s, want SEED_ACCEPT", kind, wait)
				}
			}
			return ctx.Err()
		},
	})
	rig := newT3Rig(t, t3Options{seed: SeedOptions{BusyRetryAfter: 5 * time.Millisecond}, Pace: pacer})
	pull = newEvictPull(t, rig, 12)
	rig.wrap = func(_ string, _ transport.Message, reply *transport.Message, err error) (*transport.Message, error) {
		pull.watch(reply)
		return reply, err
	}
	rig.pullUntil("the paced pull to finish", func() bool { return rig.isReady() && pull.owner.src.Pins() == 0 })
	if wait := time.Duration(longest.Load()); wait <= seedEvictGrace || wait > seedDefaultIdle/2 {
		t.Fatalf("the longest wait between two acks was %s, want one over the %s grace and within half of seed_idle_seconds", wait, seedEvictGrace)
	}
	if !displaced.Load() {
		t.Fatal("no copier asked for the place during a paced wait")
	}
	pull.mu.Lock()
	first := pull.accepts[0].SeedID
	pull.mu.Unlock()
	pull.recopied(rig, first, 12)
}
