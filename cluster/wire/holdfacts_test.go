package wire

import (
	"bytes"
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
	"github.com/hoarddb/hoarddb-server/storage"
)

// TestTheHoldFactsRecordRoundTripsAndIsNotWrittenBelowItsLevel: one node key holds the covered
// epoch and the wait entries, the codec round-trips them, an absent record reads as zero
// facts, and nothing is written until the cluster reaches FeatureHoldFacts's level or when no
// version reader is wired.
func TestTheHoldFactsRecordRoundTripsAndIsNotWrittenBelowItsLevel(t *testing.T) {
	kv := openKV(t, t.TempDir())
	t.Cleanup(func() {
		if err := kv.Close(); err != nil {
			t.Errorf("closing the store: %v", err)
		}
	})

	key := HoldFactsKey()
	if want := storage.NodeKey(storage.NSHoldFacts); !bytes.Equal(key, want) {
		t.Fatalf("HoldFactsKey = %x, want %x: one key in the node block", key, want)
	}
	empty, err := LoadHoldFacts(kv)
	if err != nil {
		t.Fatalf("loading an absent hold facts record: %v", err)
	}
	if !reflect.DeepEqual(empty, HoldFacts{}) {
		t.Fatalf("an absent hold facts record read as %+v, want the zero facts", empty)
	}

	facts := HoldFacts{
		CoveredEpoch: 47,
		Waits: []HoldWait{
			{Member: "n1", Incarnation: 2, DownSinceEpoch: 48, WaitedMs: 60_000},
			{Member: "stand-in", Incarnation: 7, DownSinceEpoch: 31, WaitedMs: 240_000, Exhausted: true},
		},
	}
	raw, err := EncodeHoldFacts(facts)
	if err != nil {
		t.Fatalf("encoding the hold facts: %v", err)
	}
	decoded, err := DecodeHoldFacts(raw)
	if err != nil {
		t.Fatalf("decoding the hold facts: %v", err)
	}
	if !reflect.DeepEqual(decoded, facts) {
		t.Fatalf("the hold facts record round-tripped as %+v, want %+v", decoded, facts)
	}

	for _, tc := range []struct {
		name    string
		version func() uint8
	}{
		{"below the feature level", func() uint8 { return cluster.FeatureHoldFacts.Level - 1 }},
		{"no version reader", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := SaveHoldFacts(kv, facts, tc.version); err != nil {
				t.Fatalf("saving below the level: %v", err)
			}
			snapshot := kv.NewSnapshot()
			_, getErr := snapshot.Get(key)
			snapshot.Discard()
			if !errors.Is(getErr, storage.ErrKeyNotFound) {
				t.Fatalf("the hold facts record was written below its level: Get returned %v", getErr)
			}
		})
	}

	if err := SaveHoldFacts(kv, facts, func() uint8 { return cluster.FeatureHoldFacts.Level }); err != nil {
		t.Fatalf("saving at the feature level: %v", err)
	}
	loaded, err := LoadHoldFacts(kv)
	if err != nil {
		t.Fatalf("loading the saved hold facts: %v", err)
	}
	if !reflect.DeepEqual(loaded, facts) {
		t.Fatalf("loaded hold facts %+v, want %+v", loaded, facts)
	}

	updated := HoldFacts{CoveredEpoch: 48}
	if err := SaveHoldFacts(kv, updated, func() uint8 { return cluster.FeatureHoldFacts.Level }); err != nil {
		t.Fatalf("overwriting the hold facts: %v", err)
	}
	loaded, err = LoadHoldFacts(kv)
	if err != nil {
		t.Fatalf("loading the overwritten hold facts: %v", err)
	}
	if !reflect.DeepEqual(loaded, updated) {
		t.Fatalf("the hold facts read %+v after an overwrite, want %+v: the node keeps one record", loaded, updated)
	}

	bad := map[string]func([]byte) []byte{
		"empty":         func([]byte) []byte { return nil },
		"short":         func(b []byte) []byte { return b[:len(b)-2] },
		"version":       func(b []byte) []byte { b[0] = 2; return b },
		"header flags":  func(b []byte) []byte { b[1] = 1; return b },
		"wait flags":    func(b []byte) []byte { b[12] = 2; return b },
		"wait count":    func(b []byte) []byte { b[11]++; return b },
		"trailing byte": func(b []byte) []byte { return append(b, 0) },
	}
	for name, mutate := range bad {
		if _, err := DecodeHoldFacts(mutate(bytes.Clone(raw))); err == nil {
			t.Errorf("%s: DecodeHoldFacts accepted a value the encoder cannot produce", name)
		}
	}
}

// fakeHoldFactsStore is a hold facts record in memory for the covered-epoch tests.
type fakeHoldFactsStore struct {
	facts   HoldFacts
	saves   int
	loadErr error
	saveErr error
}

func (s *fakeHoldFactsStore) Load() (HoldFacts, error) {
	if s.loadErr != nil {
		return HoldFacts{}, s.loadErr
	}
	return s.facts, nil
}

func (s *fakeHoldFactsStore) Save(facts HoldFacts) error {
	if s.saveErr != nil {
		return s.saveErr
	}
	s.facts, s.saves = facts, s.saves+1
	return nil
}

func coveredMember(id string, state cluster.MemberState, incarnation, liveSince, downSince int64) cluster.Member {
	return cluster.Member{ID: id, State: state, Incarnation: incarnation, LiveSinceEpoch: liveSince, DownSinceEpoch: downSince}
}

func coveredState(epoch int64, members ...cluster.Member) cluster.ClusterState {
	return cluster.ClusterState{
		Epoch: epoch, StateSeq: epoch, NextDatabaseID: 2, Members: members,
		Databases: []cluster.Database{{Name: "app", ID: 1, RF: 2}},
		Settings:  cluster.Settings{StepDownMs: 1500, HeartbeatMs: 600},
	}
}

// coveredBareState is a state with no database, so following this node's own row across its
// down and return moves no pair and opens no hold.
func coveredBareState(epoch int64, members ...cluster.Member) cluster.ClusterState {
	return cluster.ClusterState{Epoch: epoch, StateSeq: epoch, Members: members}
}

func coveredHandoff(t *testing.T, self string, store *fakeHoldFactsStore, states ...cluster.ClusterState) *Handoff {
	t.Helper()
	h := NewHandoff(HandoffConfig{
		Self: self, Pairs: &cluster.PairSet{}, Link: newU33Link(), CatchUp: &u33Catch{}, Drain: &u33Drain{},
		Clock: &u33Clock{}, Retry: u33Retry, ClusterVersion: func() uint8 { return cluster.FeatureHoldFacts.Level },
		HoldFacts: store,
	})
	for _, state := range states {
		h.OnEpoch(state)
	}
	return h
}

func raiseCovered(t *testing.T, h *Handoff, reading coveredReading) bool {
	t.Helper()
	changed, err := h.raiseCovered(reading)
	if err != nil {
		t.Fatalf("raiseCovered: %v", err)
	}
	return changed
}

// TestTheCoveredEpochRisesOnlyWhenNothingIsHeldBehindOrSeeding: K rises only on the exact
// reading under the Handoff's lock when nothing is awaiting, behind, seeding or before the
// first pass, and never to or past the down_since_epoch of a member that was already down
// above K at the first state fed until that member is live, dead, replaced or released by its
// wait running out.
func TestTheCoveredEpochRisesOnlyWhenNothingIsHeldBehindOrSeeding(t *testing.T) {
	clean := coveredReading{FirstPassDone: true}
	blocked := []struct {
		name    string
		reading coveredReading
	}{
		{"one queued pair", coveredReading{FirstPassDone: true, Behind: 1}},
		{"one pull pending", coveredReading{FirstPassDone: true, Seeding: 1}},
		{"the first pass not run", coveredReading{}},
	}
	t.Run("clean reading rises", func(t *testing.T) {
		store := &fakeHoldFactsStore{facts: HoldFacts{CoveredEpoch: 4}}
		h := coveredHandoff(t, "A", store, coveredState(5, coveredMember("A", cluster.MemberActive, 1, 1, 0)))
		if !raiseCovered(t, h, clean) {
			t.Fatal("a clean reading did not raise K")
		}
		if got := h.CoveredEpoch(); got != 5 {
			t.Fatalf("K = %d, want 5", got)
		}
		if got := store.facts.CoveredEpoch; got != 5 || store.saves != 1 {
			t.Fatalf("stored covered epoch %d after %d saves, want 5 after 1", got, store.saves)
		}
	})
	for _, tc := range blocked {
		t.Run(tc.name, func(t *testing.T) {
			store := &fakeHoldFactsStore{facts: HoldFacts{CoveredEpoch: 4}}
			h := coveredHandoff(t, "A", store, coveredState(5, coveredMember("A", cluster.MemberActive, 1, 1, 0)))
			if raiseCovered(t, h, tc.reading) {
				t.Fatalf("%s raised K to %d", tc.name, h.CoveredEpoch())
			}
			if got := h.CoveredEpoch(); got != 4 {
				t.Fatalf("K = %d after %s, want 4", got, tc.name)
			}
			if store.saves != 0 {
				t.Fatalf("%d saves after %s, want none", store.saves, tc.name)
			}
		})
	}
	t.Run("one awaiting hold", func(t *testing.T) {
		store := &fakeHoldFactsStore{facts: HoldFacts{CoveredEpoch: 3}}
		first := coveredState(4, coveredMember("A", cluster.MemberActive, 1, 1, 0))
		second := coveredState(5, coveredMember("A", cluster.MemberActive, 1, 1, 0), coveredMember("B", cluster.MemberActive, 1, 5, 0))
		h := coveredHandoff(t, "B", store, first, second)
		h.mu.Lock()
		awaiting := 0
		for _, hp := range h.pairs {
			if hp.barrier.Hold == machine.HoldAwaiting {
				awaiting++
			}
		}
		h.mu.Unlock()
		if awaiting == 0 {
			t.Fatal("precondition: the move opened no awaiting hold")
		}
		// The Tick-old count can stand at zero after the hold opened at this epoch: the exact
		// reading under the Handoff's lock must still see the hold.
		h.awaitingHolds.Store(0)
		if raiseCovered(t, h, clean) {
			t.Fatalf("an awaiting hold raised K to %d", h.CoveredEpoch())
		}
		if got := h.CoveredEpoch(); got != 3 {
			t.Fatalf("K = %d with an awaiting hold, want 3", got)
		}
	})
	t.Run("down at boot caps K", func(t *testing.T) {
		store := &fakeHoldFactsStore{facts: HoldFacts{CoveredEpoch: 1}}
		first := coveredState(5, coveredMember("A", cluster.MemberActive, 1, 1, 0), coveredMember("P", cluster.MemberDown, 1, 1, 4))
		h := coveredHandoff(t, "A", store, first)
		if !raiseCovered(t, h, clean) {
			t.Fatal("a clean reading below the cap did not raise K")
		}
		if got := h.CoveredEpoch(); got != 3 {
			t.Fatalf("K = %d with P down since 4, want 3 (below P's down_since_epoch)", got)
		}
		if got := store.facts.CoveredEpoch; got != 3 {
			t.Fatalf("stored K = %d, want 3", got)
		}

		// Still down at a later epoch: still capped.
		h.OnEpoch(coveredState(6, coveredMember("A", cluster.MemberActive, 1, 1, 0), coveredMember("P", cluster.MemberDown, 1, 1, 4)))
		if raiseCovered(t, h, clean) {
			t.Fatalf("K rose to %d while P was still down since 4", h.CoveredEpoch())
		}
		if got := h.CoveredEpoch(); got != 3 {
			t.Fatalf("K = %d with P still down, want 3", got)
		}

		// P live again: K may pass its down_since_epoch.
		h.OnEpoch(coveredState(7, coveredMember("A", cluster.MemberActive, 1, 1, 0), coveredMember("P", cluster.MemberActive, 1, 7, 0)))
		if !raiseCovered(t, h, clean) {
			t.Fatal("K did not rise after P was live again")
		}
		if got := h.CoveredEpoch(); got != 7 {
			t.Fatalf("K = %d after P was live again at 7, want 7", got)
		}
	})
	for _, tc := range []struct {
		name  string
		state cluster.ClusterState
		clear bool
		want  int64
	}{
		{"dead", coveredState(6, coveredMember("A", cluster.MemberActive, 1, 1, 0), coveredMember("P", cluster.MemberDead, 1, 1, 4)), false, 6},
		{"replaced", coveredState(6, coveredMember("A", cluster.MemberActive, 1, 1, 0), coveredMember("P", cluster.MemberJoining, 2, 6, 0)), false, 6},
		{"waited out", coveredState(5, coveredMember("A", cluster.MemberActive, 1, 1, 0), coveredMember("P", cluster.MemberDown, 1, 1, 4)), true, 5},
	} {
		t.Run("cap lifts when P is "+tc.name, func(t *testing.T) {
			store := &fakeHoldFactsStore{facts: HoldFacts{CoveredEpoch: 1}}
			h := coveredHandoff(t, "A", store, coveredState(5, coveredMember("A", cluster.MemberActive, 1, 1, 0), coveredMember("P", cluster.MemberDown, 1, 1, 4)))
			raiseCovered(t, h, clean)
			if tc.clear {
				h.releaseDownAtBoot("P")
			} else {
				h.OnEpoch(tc.state)
			}
			if !raiseCovered(t, h, clean) {
				t.Fatalf("K stayed at %d after P was %s", h.CoveredEpoch(), tc.name)
			}
			if got := h.CoveredEpoch(); got != tc.want {
				t.Fatalf("K = %d after P was %s, want %d", got, tc.name, tc.want)
			}
		})
	}
	t.Run("caught up since resets on down and return", func(t *testing.T) {
		store := &fakeHoldFactsStore{facts: HoldFacts{CoveredEpoch: 1}}
		h := coveredHandoff(t, "A", store, coveredBareState(5, coveredMember("A", cluster.MemberActive, 1, 1, 0)))
		if h.CaughtUpSince() {
			t.Fatal("caughtUpSince is set before any reading")
		}
		if raiseCovered(t, h, coveredReading{FirstPassDone: true, Behind: 1}) {
			t.Fatal("a reading with a pair behind raised K")
		}
		if h.CaughtUpSince() {
			t.Fatal("caughtUpSince is set by a reading with a pair behind")
		}
		if !raiseCovered(t, h, clean) || !h.CaughtUpSince() {
			t.Fatal("a clean reading did not set caughtUpSince")
		}
		h.OnEpoch(coveredBareState(6, coveredMember("A", cluster.MemberDown, 1, 1, 6)))
		if h.CaughtUpSince() {
			t.Fatal("caughtUpSince stayed set after this node's own down commit")
		}
		h.OnEpoch(coveredBareState(7, coveredMember("A", cluster.MemberActive, 1, 7, 0)))
		if h.CaughtUpSince() {
			t.Fatal("caughtUpSince stayed set across this node's return from down")
		}
		if !raiseCovered(t, h, clean) || !h.CaughtUpSince() {
			t.Fatal("a clean reading after the return did not set caughtUpSince")
		}
	})
}

// L6: the wait record charges one minute of its grain for each restart of the waiting node,
// and saves the waited time once a minute while the wait lasts.
func TestAWaitIsChargedOneMinutePerRestart(t *testing.T) {
	state := coveredState(5, coveredMember("V", cluster.MemberActive, 1, 1, 0), coveredMember("P", cluster.MemberDown, 1, 1, 2))
	store := &fakeHoldFactsStore{facts: HoldFacts{CoveredEpoch: 1}}
	first := coveredHandoff(t, "V", store, state)
	if len(store.facts.Waits) != 1 || store.facts.Waits[0].Member != "P" {
		t.Fatalf("after boot the wait record holds %+v, want P", store.facts.Waits)
	}
	if got := store.facts.Waits[0].WaitedMs; got != 0 {
		t.Fatalf("a wait starting at boot recorded %d ms, want 0", got)
	}
	if err := first.Tick(context.Background()); err != nil {
		t.Fatalf("Tick at boot: %v", err)
	}
	restarted := func(t *testing.T, facts HoldFacts) (*Handoff, *fakeHoldFactsStore) {
		t.Helper()
		next := &fakeHoldFactsStore{facts: facts}
		h := coveredHandoff(t, "V", next, state)
		if len(next.facts.Waits) != 1 {
			t.Fatalf("after restart the wait record holds %+v, want P", next.facts.Waits)
		}
		return h, next
	}
	_, secondStore := restarted(t, store.facts)
	if got := secondStore.facts.Waits[0].WaitedMs; got != 60_000 {
		t.Fatalf("one restart recorded %d ms for the wait, want one minute (60000)", got)
	}
	_, thirdStore := restarted(t, secondStore.facts)
	if got := thirdStore.facts.Waits[0].WaitedMs; got != 120_000 {
		t.Fatalf("two restarts recorded %d ms for the wait, want two minutes (120000)", got)
	}

	t.Run("a minute of running time is saved once a minute", func(t *testing.T) {
		saving := &fakeHoldFactsStore{facts: HoldFacts{CoveredEpoch: 1}}
		h := coveredHandoff(t, "V", saving, state)
		clock := h.cfg.Clock.(*u33Clock)
		clock.set(30 * time.Second)
		if err := h.Tick(context.Background()); err != nil {
			t.Fatalf("Tick at 30s: %v", err)
		}
		if got := saving.facts.Waits[0].WaitedMs; got != 0 {
			t.Fatalf("a wait saved %d ms halfway through its first minute, want 0", got)
		}
		clock.set(time.Minute)
		if err := h.Tick(context.Background()); err != nil {
			t.Fatalf("Tick at a minute: %v", err)
		}
		if got := saving.facts.Waits[0].WaitedMs; got != 60_000 {
			t.Fatalf("a wait of one minute recorded %d ms, want 60000", got)
		}
	})
}

// TestAFailedHoldFactsSaveIsReportedOnceAndTriedAgain: a save that fails (a full disk for a moment)
// costs the node one line and nothing else. The covered epoch rises and the waits reach the disk as
// soon as the store takes them, and no pair is held by the save's error.
// [BREAK: keep the first save error and refuse every later rise of the covered epoch]
func TestAFailedHoldFactsSaveIsReportedOnceAndTriedAgain(t *testing.T) {
	diskFull := errors.New("disk full")
	clean, behind := coveredReading{FirstPassDone: true}, coveredReading{FirstPassDone: true, Behind: 1}
	state := coveredState(5, coveredMember("V", cluster.MemberActive, 1, 1, 0), coveredMember("P", cluster.MemberDown, 1, 1, 4))
	// step is what the supervisor does with the Handoff each heartbeat; it returns what it reports.
	step := func(h *Handoff, reading coveredReading) []error {
		var reported []error
		if err := h.Tick(context.Background()); err != nil {
			reported = append(reported, err)
		}
		if _, err := h.raiseCovered(reading); err != nil {
			reported = append(reported, err)
		}
		return reported
	}
	requireOneReport := func(t *testing.T, reported []error) {
		t.Helper()
		if len(reported) != 1 || !errors.Is(reported[0], diskFull) {
			t.Fatalf("the failing save was reported %d times, want once: %v", len(reported), reported)
		}
		for _, part := range []string{"hold facts record", "Free space", "tries again"} {
			if !strings.Contains(reported[0].Error(), part) {
				t.Errorf("the report does not say %q: %v", part, reported[0])
			}
		}
	}

	t.Run("a save that failed while a state was fed", func(t *testing.T) {
		store := &fakeHoldFactsStore{facts: HoldFacts{CoveredEpoch: 1}, saveErr: diskFull}
		h := coveredHandoff(t, "V", store, state)
		store.saveErr = nil
		raised, err := h.raiseCovered(clean)
		if !raised || !h.CaughtUpSince() || store.facts.CoveredEpoch != 3 {
			t.Fatalf("after one failed save the store works and K did not rise: raised=%v caughtUpSince=%v stored K=%d, want 3",
				raised, h.CaughtUpSince(), store.facts.CoveredEpoch)
		}
		if len(store.facts.Waits) != 1 || store.facts.Waits[0].Member != "P" {
			t.Fatalf("the record holds the waits %+v beside the new K, want P: its save failed and is still owed", store.facts.Waits)
		}
		requireOneReport(t, append([]error{err}, step(h, clean)...))
	})
	t.Run("the waits are saved although K cannot rise", func(t *testing.T) {
		store := &fakeHoldFactsStore{facts: HoldFacts{CoveredEpoch: 1}, saveErr: diskFull}
		h := coveredHandoff(t, "V", store, state)
		var reported []error
		for range 3 {
			reported = append(reported, step(h, behind)...)
		}
		requireOneReport(t, reported)
		store.saveErr = nil
		if again := step(h, behind); len(again) != 0 {
			t.Fatalf("the save that worked was reported: %v", again)
		}
		if len(store.facts.Waits) != 1 || store.saves != 1 {
			t.Fatalf("%d saves and the waits %+v after the store came back, want P in one save", store.saves, store.facts.Waits)
		}
	})
	t.Run("the covered epoch's own save", func(t *testing.T) {
		store := &fakeHoldFactsStore{facts: HoldFacts{CoveredEpoch: 1}}
		h := coveredHandoff(t, "V", store, state)
		store.saveErr = diskFull
		var reported []error
		for range 3 {
			reported = append(reported, step(h, clean)...)
		}
		requireOneReport(t, reported)
		if got := h.CoveredEpoch(); got != 1 {
			t.Fatalf("K = %d and it was never saved, want 1", got)
		}
		store.saveErr = nil
		if again := step(h, clean); len(again) != 0 || store.facts.CoveredEpoch != 3 {
			t.Fatalf("after the store came back: reports %v, stored K %d, want none and 3", again, store.facts.CoveredEpoch)
		}
		store.saveErr = diskFull
		h.OnEpoch(coveredState(6, coveredMember("V", cluster.MemberActive, 1, 1, 0), coveredMember("P", cluster.MemberActive, 1, 6, 0)))
		requireOneReport(t, append(step(h, clean), step(h, clean)...))
	})
	t.Run("the save of each minute", func(t *testing.T) {
		store := &fakeHoldFactsStore{facts: HoldFacts{CoveredEpoch: 1}}
		h := coveredHandoff(t, "V", store, state)
		clock := h.cfg.Clock.(*u33Clock)
		clock.set(time.Minute)
		store.saveErr = diskFull
		requireOneReport(t, append(step(h, behind), step(h, behind)...))
		store.saveErr = nil
		clock.set(time.Minute + time.Second)
		step(h, behind)
		if got := store.facts.Waits[0].WaitedMs; got != 61_000 {
			t.Fatalf("the record holds %d ms a second after the failed save, want 61000: it waited for the next minute", got)
		}
	})
	t.Run("the end of the last wait", func(t *testing.T) {
		store := &fakeHoldFactsStore{facts: HoldFacts{CoveredEpoch: 1}}
		h := coveredHandoff(t, "V", store, state)
		store.saveErr = diskFull
		h.OnEpoch(coveredState(6, coveredMember("V", cluster.MemberActive, 1, 1, 0), coveredMember("P", cluster.MemberActive, 1, 6, 0)))
		requireOneReport(t, step(h, behind))
		store.saveErr = nil
		step(h, behind)
		if len(store.facts.Waits) != 0 {
			t.Fatalf("P is back and the record still holds %+v: after a restart P's next outage would be charged that time", store.facts.Waits)
		}
	})
	t.Run("no pair is held by it", func(t *testing.T) {
		mk := func(epoch int64, vState, pState cluster.MemberState, vDown, pDown int64) cluster.ClusterState {
			return owedState(epoch, 2, []cluster.Member{
				owedRow("V", vState, 1, 1, vDown), owedRow("P", pState, 1, 1, pDown), owedRow("X", cluster.MemberActive, 1, 1, 0),
			})
		}
		first := mk(1, cluster.MemberActive, cluster.MemberActive, 0, 0)
		slot := owedRankedSlot(t, []cluster.ClusterState{first}, [][]string{{"V", "P"}})
		states := []cluster.ClusterState{
			first, mk(2, cluster.MemberDown, cluster.MemberActive, 2, 0),
			mk(3, cluster.MemberActive, cluster.MemberActive, 0, 0), mk(4, cluster.MemberActive, cluster.MemberDown, 0, 4),
		}
		for i := range states {
			states[i] = owedSeed(t, states[i], slot, "V", "P")
		}
		node, store := owedFactsNode("V", HoldFacts{CoveredEpoch: 1})
		store.saveErr = diskFull
		u33SetApplied(node.pairs, slot, u33DB, cluster.Position{Epoch: 1, Seq: 5})
		owedFeed(node, states...)
		_, err := node.h.Target(context.Background(), slot, u33DB, 3)
		var owed *owedWaitError
		if !errors.As(err, &owed) {
			t.Fatalf("the pair waits for P and its refusal is not that wait: %v", err)
		}
	})
}

// TestAHoldFactsRecordThatCannotBeReadIsReportedOnce: the node does not raise a covered epoch it could
// not read, says so once with what to do, and a later save that fails is still reported.
func TestAHoldFactsRecordThatCannotBeReadIsReportedOnce(t *testing.T) {
	damaged, diskFull := errors.New("version 9 is not the supported 1"), errors.New("disk full")
	store := &fakeHoldFactsStore{loadErr: damaged}
	h := NewHandoff(HandoffConfig{
		Self: "V", Pairs: &cluster.PairSet{}, Link: newU33Link(), CatchUp: &u33Catch{}, Drain: &u33Drain{}, Restarted: true,
		Clock: &u33Clock{}, Retry: u33Retry, ClusterVersion: func() uint8 { return cluster.FeatureHoldFacts.Level },
	})
	err := h.attachHoldFactsStore(store)
	if !errors.Is(err, damaged) {
		t.Fatalf("attaching a store that cannot be read returned %v", err)
	}
	for _, part := range []string{"hold facts record", "Restart this node", "replication factor 2", "'replace-node V --with V@<addr>'"} {
		if !strings.Contains(err.Error(), part) {
			t.Errorf("the report does not say %q: %v", part, err)
		}
	}
	h.OnEpoch(coveredState(5, coveredMember("V", cluster.MemberActive, 1, 1, 0)))
	for range 3 {
		if raised, err := h.raiseCovered(coveredReading{FirstPassDone: true}); raised || err != nil {
			t.Fatalf("raised=%v err=%v: want no rise, and no second report of what the attach returned", raised, err)
		}
	}
	store.saveErr = diskFull
	h.OnEpoch(coveredState(6, coveredMember("V", cluster.MemberActive, 1, 1, 0), coveredMember("P", cluster.MemberDown, 1, 1, 6)))
	h.mu.Lock()
	h.waitClocks["P"] = &waitClock{member: "P", incarnation: 1}
	h.mu.Unlock()
	h.cfg.Clock.(*u33Clock).set(time.Minute)
	tickErr := h.Tick(context.Background())
	_, raiseErr := h.raiseCovered(coveredReading{FirstPassDone: true})
	if err := errors.Join(tickErr, raiseErr); !errors.Is(err, diskFull) {
		t.Fatalf("a save failed after the record could not be read and the report is %v, want the save's error", err)
	}
}

// TestARestartedNodeGoesOnWithItsStoredWaits: the wait across a restart, on the path a node takes:
// the record reaches the Handoff through attachHoldFactsStore and the committed log replays from
// before the wait began. The other restart tests hand the record to the constructor, so they passed
// while no node ever loaded a wait and each restart began the ten minutes again.
func TestARestartedNodeGoesOnWithItsStoredWaits(t *testing.T) {
	const deadMs = 600_000
	state := func(epoch int64, pState cluster.MemberState, pDown int64) cluster.ClusterState {
		committed := coveredState(epoch, coveredMember("V", cluster.MemberActive, 1, 1, 0), coveredMember("P", pState, 1, 1, pDown))
		committed.Settings.DeadMs = deadMs
		return committed
	}
	before, down := state(1, cluster.MemberActive, 0), state(5, cluster.MemberDown, 5)
	boot := func(t *testing.T, wait HoldWait) (*Handoff, *fakeHoldFactsStore) {
		t.Helper()
		store := &fakeHoldFactsStore{facts: HoldFacts{CoveredEpoch: 1, Waits: []HoldWait{wait}}}
		h := NewHandoff(HandoffConfig{
			Self: "V", Pairs: &cluster.PairSet{}, Link: newU33Link(), CatchUp: &u33Catch{}, Drain: &u33Drain{}, Restarted: true,
			Clock: &u33Clock{}, Retry: u33Retry, ClusterVersion: func() uint8 { return cluster.FeatureHoldFacts.Level },
		})
		if err := h.attachHoldFactsStore(store); err != nil {
			t.Fatalf("attaching the store: %v", err)
		}
		return h, store
	}
	left := func(h *Handoff) time.Duration {
		h.mu.Lock()
		defer h.mu.Unlock()
		return h.waitLeftLocked("P", h.cfg.Clock.BootNow())
	}
	running := HoldWait{Member: "P", Incarnation: 1, DownSinceEpoch: 5, WaitedMs: 240_000}
	requireGoesOn := func(t *testing.T, h *Handoff, store *fakeHoldFactsStore) {
		t.Helper()
		if got := left(h); got != 5*time.Minute {
			t.Fatalf("a wait of 4 minutes has %s left after a restart, want 5m0s: 4 minutes and the restart's one are gone", got)
		}
		if len(store.facts.Waits) != 1 || store.facts.Waits[0].WaitedMs != 300_000 {
			t.Fatalf("the record holds %+v after the restart, want P at 300000 ms", store.facts.Waits)
		}
	}

	t.Run("the log replays from before the wait", func(t *testing.T) {
		h, store := boot(t, running)
		h.OnEpoch(before)
		h.NoteGrantorApplied(down.StateSeq, 0)
		h.MarkWaitsLoaded(down.StateSeq)
		h.OnEpoch(down)
		requireGoesOn(t, h, store)
	})
	t.Run("the state was fed before it counted as loaded", func(t *testing.T) {
		h, store := boot(t, running)
		h.OnEpoch(before)
		h.OnEpoch(down)
		h.NoteGrantorApplied(down.StateSeq, 0)
		h.MarkWaitsLoaded(down.StateSeq)
		requireGoesOn(t, h, store)
	})
	t.Run("the loaded state is a later one of the same epoch", func(t *testing.T) {
		h, store := boot(t, running)
		later := down
		later.StateSeq++
		h.NoteGrantorApplied(later.StateSeq, 0)
		h.MarkWaitsLoaded(later.StateSeq)
		h.OnEpoch(down)
		h.OnEpoch(later)
		requireGoesOn(t, h, store)
	})
	t.Run("no wait runs out on a state that still replays", func(t *testing.T) {
		h, _ := boot(t, HoldWait{Member: "P", Incarnation: 1, DownSinceEpoch: 5, WaitedMs: deadMs - 30_000})
		h.OnEpoch(before)
		if err := h.Tick(context.Background()); err != nil {
			t.Fatalf("Tick: %v", err)
		}
		if h.waitClocks["P"].exhausted {
			t.Fatal("the wait ran out before the node had loaded its state")
		}
		h.NoteGrantorApplied(down.StateSeq, 0)
		h.MarkWaitsLoaded(down.StateSeq)
		h.OnEpoch(down)
		if !h.waitClocks["P"].exhausted {
			t.Fatal("a wait of 9m30s and a restart's minute did not run out once the state was loaded")
		}
	})
	t.Run("a member that is back ends the wait", func(t *testing.T) {
		h, store := boot(t, running)
		back := state(6, cluster.MemberActive, 0)
		h.OnEpoch(down)
		h.NoteGrantorApplied(back.StateSeq, 0)
		h.MarkWaitsLoaded(back.StateSeq)
		h.OnEpoch(back)
		if len(store.facts.Waits) != 0 {
			t.Fatalf("P is active and no pair waits for it, and the record holds %+v", store.facts.Waits)
		}
	})
}

// TestAStoredWaitIsTakenOverOnlyForItsOwnDownCommit: the record of a wait says which down commit it
// was for. The same outage after a restart goes on, also when its wait had run out; a member that was
// back and went down again while this node was stopped may have ordered writes alone in between, so it
// is waited for from the start (BUG-1280). Each arm's record is written by a former Handoff.
// [BREAK: Handoff.judgeWaitsLocked judges the stored waits without restartOtherOutagesLocked]
func TestAStoredWaitIsTakenOverOnlyForItsOwnDownCommit(t *testing.T) {
	const deadMs = 600_000
	const dead = deadMs * time.Millisecond
	down := func(epoch, since int64) cluster.ClusterState {
		committed := coveredState(epoch, coveredMember("V", cluster.MemberActive, 1, 1, 0), coveredMember("P", cluster.MemberDown, 1, 1, since))
		committed.Settings.DeadMs = deadMs
		return committed
	}
	boot := func(t *testing.T, store *fakeHoldFactsStore, state cluster.ClusterState) *Handoff {
		t.Helper()
		h := NewHandoff(HandoffConfig{
			Self: "V", Pairs: &cluster.PairSet{}, Link: newU33Link(), CatchUp: &u33Catch{}, Drain: &u33Drain{}, Restarted: true,
			Clock: &u33Clock{}, Retry: u33Retry, ClusterVersion: func() uint8 { return cluster.FeatureHoldFacts.Level },
		})
		if err := h.attachHoldFactsStore(store); err != nil {
			t.Fatalf("attaching the store: %v", err)
		}
		h.NoteGrantorApplied(state.StateSeq, 0)
		h.MarkWaitsLoaded(state.StateSeq)
		h.OnEpoch(state)
		return h
	}
	// waited is a process that waited for P, down since epoch 5, for that long, and its record.
	waited := func(t *testing.T, lasted time.Duration) (*Handoff, *fakeHoldFactsStore) {
		t.Helper()
		store := &fakeHoldFactsStore{facts: HoldFacts{CoveredEpoch: 1}}
		h := boot(t, store, down(5, 5))
		h.cfg.Clock.(*u33Clock).set(lasted)
		if err := h.Tick(context.Background()); err != nil {
			t.Fatalf("Tick after %s: %v", lasted, err)
		}
		if len(store.facts.Waits) != 1 || store.facts.Waits[0].WaitedMs != lasted.Milliseconds() || store.facts.Waits[0].Exhausted != (lasted >= dead) {
			t.Fatalf("precondition: after %s the record holds %+v", lasted, store.facts.Waits)
		}
		return h, store
	}
	clockOf := func(h *Handoff) (ranOut, capped bool, left time.Duration) {
		h.mu.Lock()
		defer h.mu.Unlock()
		clock := h.waitClocks["P"]
		_, capped = h.downAtBoot["P"]
		return clock != nil && clock.exhausted, capped, h.waitLeftLocked("P", h.cfg.Clock.BootNow())
	}

	for _, tc := range []struct {
		name   string
		lasted time.Duration
		state  cluster.ClusterState
		ranOut bool
		left   time.Duration
	}{
		{"it ran out, the same outage", dead, down(6, 5), true, 0},
		{"it ran out, a later outage", dead, down(9, 9), false, dead},
		{"it was running, the same outage", 4 * time.Minute, down(6, 5), false, 5 * time.Minute},
		{"it was running, a later outage", 4 * time.Minute, down(9, 9), false, dead},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, store := waited(t, tc.lasted)
			h := boot(t, store, tc.state)
			ranOut, capped, left := clockOf(h)
			if ranOut != tc.ranOut {
				t.Fatalf("P given up at boot: %v, want %v (%s left)", ranOut, tc.ranOut, left)
			}
			if capped == tc.ranOut {
				t.Fatalf("P caps the covered epoch: %v, want %v", capped, !tc.ranOut)
			}
			if !ranOut && left != tc.left {
				t.Fatalf("the wait for P has %s left, want %s", left, tc.left)
			}
		})
	}
	t.Run("one process jumps over the return", func(t *testing.T) {
		h, store := waited(t, dead)
		h.OnEpoch(down(6, 5))
		if ranOut, _, _ := clockOf(h); !ranOut {
			t.Fatal("a commit about another member began the wait for P again")
		}
		h.OnEpoch(down(9, 9))
		if ranOut, _, _ := clockOf(h); ranOut {
			t.Fatal("P is still given up after a return and a new down commit this node never applied")
		}
		if len(store.facts.Waits) != 0 {
			t.Fatalf("the record still holds %+v: the wait that ran out was for epoch 5", store.facts.Waits)
		}
	})
}

// TestANodeKeepsItsHoldFactsAcrossARestart: the node itself saves its covered epoch, and after a
// restart it has the record's epoch and waits before it applied any committed state. The tests above
// hand the Handoff its store; this one checks that a node does.
// [BREAK: attach the store in newSupervisor, which runs before the node has its Handoff]
func TestANodeKeepsItsHoldFactsAcrossARestart(t *testing.T) {
	dir := t.TempDir()
	node := s0OpenClusterNode(t, dir, nil)
	var saved HoldFacts
	for deadline := time.Now().Add(20 * time.Second); saved.CoveredEpoch == 0; time.Sleep(20 * time.Millisecond) {
		var err error
		if saved, err = LoadHoldFacts(node.kv); err != nil {
			t.Fatal(err)
		}
		if saved.CoveredEpoch == 0 && time.Now().After(deadline) {
			t.Fatalf("the node saved no covered epoch in 20s; its Handoff has %d", node.handoff.CoveredEpoch())
		}
	}
	if err := node.Close(); err != nil {
		t.Fatal(err)
	}
	kv := s0Badger(t, dir)
	saved.Waits = []HoldWait{{Member: "gone", Incarnation: 1, WaitedMs: 240_000}}
	if err := SaveHoldFacts(kv, saved, func() uint8 { return cluster.FeatureHoldFacts.Level }); err != nil {
		t.Fatal(err)
	}
	if err := kv.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, _, _ := openHeld(t, dir)
	if got := reopened.handoff.CoveredEpoch(); got != saved.CoveredEpoch {
		t.Errorf("the restarted node has covered epoch %d, want the record's %d", got, saved.CoveredEpoch)
	}
	reopened.handoff.mu.Lock()
	defer reopened.handoff.mu.Unlock()
	if reopened.handoff.waitClocks["gone"] == nil {
		t.Error("the restarted node did not take over the wait in its record")
	}
}
