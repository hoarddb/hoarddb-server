package wire

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
	"github.com/hoarddb/hoarddb-server/storage"
)

// The hold causes the gate spells out without a named constant, copied here on purpose: a
// case whose pair stopped holding for its own reason must fail, not pass on another cause.
const (
	q9CauseNotSettled   = "this node has not yet applied the latest membership change"
	q9CauseReplayNeeded = "its log has to be replayed after a failed apply"
	q9CauseNotReplayed  = "its log tail has not been replayed since the restart"
	q9CauseStopProved   = "the previous owner has not yet been proved stopped"
	q9CauseCatchingUp   = "this node is catching up to the highest position the old copies report"
	q9CauseSeeding      = "this node's copy is still seeding"
	q9CauseRetired      = "this node's copy is retired"
	q9CauseRetiring     = "this node's copy is retiring"
)

// q9PerSlotMask is AdmitMask's body as it is before Q9 (the v1.3-plan record row S1),
// copied here on purpose: Q9 admits one owned range at a time, and this copy keeps
// answering per slot, so the guard below still has a reference after Q9 lands.
// slot is the first slot the mask refuses, meaningful only when err is not nil.
func q9PerSlotMask(g *ReadGate, db, bucketID uint64, mask *cluster.SlotMask) (uint16, error) {
	for slot := uint16(0); slot < storage.SlotCount; slot++ {
		if !mask.Has(slot) {
			continue
		}
		req := ReadRequest{Slot: slot, DBID: db, BucketID: bucketID, ID: "(any document of the slot)", Hop: 1}
		verdict, err := g.Admit(context.Background(), req)
		if err != nil {
			return slot, err
		}
		switch {
		case verdict.Held:
			return slot, g.holdRefusal(req, verdict.HoldCause)
		case verdict.Forward:
			return slot, g.refusal(cluster.CodeNotOwner, req)
		}
	}
	return 0, nil
}

// q9Board is one case's gate members with the committed table's slots classified: the
// slots this node (n1) owns and the rest. Every owned slot starts admitted, so a case
// only has to say which slot it changes.
type q9Board struct {
	t       testing.TB
	fx      *fixture
	states  *u36States
	owned   []uint16
	foreign []uint16
}

// q9NewBoard is a fixture of the given member count (one owns every slot, three at RF 2
// leave this node about a third) with every owned slot marked replayed and stop-proved.
func q9NewBoard(t testing.TB, members int) *q9Board {
	t.Helper()
	fx := newFixture(t)
	if members == 3 {
		fx.withCluster(2, machine.ConcernOne)
	}
	board := &q9Board{t: t, fx: fx, states: &u36States{state: map[uint16]machine.SlotState{}}}
	for slot := uint16(0); slot < storage.SlotCount; slot++ {
		if owner, ok := fx.topo.table.Owner(slot, fx.topo.dbRow.RF); ok && owner.ID == fx.topo.self {
			board.owned = append(board.owned, slot)
			fx.markReady(slot)
			continue
		}
		board.foreign = append(board.foreign, slot)
	}
	if len(board.owned) == 0 {
		t.Fatalf("the fixture table gives %s no slot", fx.topo.self)
	}
	return board
}

// gate is the read gate over the board, with the callbacks a case needs to hold a pair.
func (b *q9Board) gate(settled func(uint64) bool, undecided func() string) *ReadGate {
	return b.gateOver(b.fx.topo, settled, undecided)
}

// gateOver is gate with another Topology, for a test that moves the committed state inside a
// scan and so must read it through its own stub.
func (b *q9Board) gateOver(topo Topology, settled func(uint64) bool, undecided func() string) *ReadGate {
	return NewReadGate(ReadGateConfig{
		Topology: topo, Pairs: b.fx.pairs, Clock: fixedClock{}, Lease: b.fx.lease,
		Schema: b.fx.schema, Slots: b.states, Settled: settled, Undecided: undecided,
	})
}

func (b *q9Board) flags(slot uint16, flags uint8) { b.fx.setFlags(slot, flags) }

func (b *q9Board) state(slot uint16, state machine.SlotState) { b.states.set(slot, state) }

// hold gives an owned pair the flags and the barrier's peer a hold is judged on.
func (b *q9Board) hold(slot uint16, flags uint8, peer string) {
	b.fx.pairs.With(slot, testDB, func(p *cluster.Pair) { p.Flags, p.Peer = flags, peer })
}

// applied moves the pair's applied position, which the catching-up hold compares to the
// gate's target.
func (b *q9Board) applied(slot uint16, pos cluster.Position) {
	b.fx.pairs.With(slot, testDB, func(p *cluster.Pair) { p.AppliedPos = pos })
}

// consecutiveOwned is the first run of k slots this node owns without a gap, so a case can
// put a state inside one owned range and mask slots on either side of it.
func (b *q9Board) consecutiveOwned(k int) []uint16 {
	for i := 0; i+k <= len(b.owned); i++ {
		unbroken := true
		for j := 1; j < k; j++ {
			if b.owned[i+j] != b.owned[i]+uint16(j) {
				unbroken = false
				break
			}
		}
		if unbroken {
			return b.owned[i : i+k]
		}
	}
	b.t.Fatalf("%s owns no run of %d consecutive slots", b.fx.topo.self, k)
	return nil
}

// foreignAbove is the first slot above slot that another node owns.
func (b *q9Board) foreignAbove(slot uint16) uint16 {
	for _, ownerless := range b.foreign {
		if ownerless > slot {
			return ownerless
		}
	}
	b.t.Fatalf("%s owns every slot above %d", b.fx.topo.self, slot)
	return 0
}

// ownedAbove is the first slot above slot that this node owns, so a case can put a slot
// another node owns between two slots it owns.
func (b *q9Board) ownedAbove(slot uint16) uint16 {
	for _, owned := range b.owned {
		if owned > slot {
			return owned
		}
	}
	b.t.Fatalf("%s owns every slot below %d", b.fx.topo.self, slot)
	return 0
}

// foreignBelow is the last slot below slot that another node owns.
func (b *q9Board) foreignBelow(slot uint16) uint16 {
	for i := len(b.foreign) - 1; i >= 0; i-- {
		if b.foreign[i] < slot {
			return b.foreign[i]
		}
	}
	b.t.Fatalf("%s owns every slot below %d", b.fx.topo.self, slot)
	return 0
}

func (b *q9Board) maskOf(slots ...uint16) *cluster.SlotMask {
	var mask cluster.SlotMask
	for _, slot := range slots {
		mask.Set(slot)
	}
	return &mask
}

// q9SameRefusal fails unless AdmitMask gave exactly what the per-slot loop gave: no
// refusal, or the same code, the same text (so the same args) and the same first slot.
func q9SameRefusal(t *testing.T, wantSlot uint16, want, got error) {
	t.Helper()
	if want == nil || got == nil {
		if want != nil || got != nil {
			t.Fatalf("AdmitMask answers %v, the per-slot loop answers %v", got, want)
		}
		return
	}
	var wantCoded, gotCoded *cluster.Error
	if !errors.As(want, &wantCoded) || !errors.As(got, &gotCoded) {
		t.Fatalf("both must be *cluster.Error: AdmitMask %v, per-slot %v", got, want)
	}
	if gotCoded.Code != wantCoded.Code || gotCoded.Message != wantCoded.Message {
		t.Fatalf("AdmitMask refuses %s %q, the per-slot loop refuses %s %q",
			gotCoded.Code, gotCoded.Message, wantCoded.Code, wantCoded.Message)
	}
	n := "slot " + strconv.FormatUint(uint64(wantSlot), 10)
	for _, tail := range []string{" ", ".", ",", ":"} {
		if strings.Contains(gotCoded.Message, n+tail) {
			return
		}
	}
	t.Fatalf("the refusal must be the one of the first slot the mask refuses (%d): %q", wantSlot, gotCoded.Message)
}

// q9Code is the code of a refusal, 0 when there is none.
func q9Code(err error) cluster.Code {
	var coded *cluster.Error
	if !errors.As(err, &coded) {
		return 0
	}
	return coded.Code
}

// q9Case is one scan of the guard table.
type q9Case struct {
	name string
	// allOwned makes the board a one-member cluster: this node owns every slot, so the
	// first and last slot of the ring are read by the gate.
	allOwned  bool
	settled   func(uint64) bool
	undecided func() string
	setup     func(b *q9Board)
	mask      func(b *q9Board) []uint16
	// want is the code the per-slot loop must give; 0 admits the whole mask. It is the
	// case's own check: a case whose setup stopped holding must not pass quietly.
	want cluster.Code
	// wantCause is the hold cause the refusal must name, for the same reason: a case
	// meant for one hold must not pass on another.
	wantCause string
}

// assertEveryHoldCauseHasACase keeps the table honest: every cause the gate can name is
// the expectation of some case, so a reworded or dropped case shows up as a failure
// rather than as a state that quietly stopped being covered.
func assertEveryHoldCauseHasACase(t *testing.T, cases []q9Case) {
	t.Helper()
	causes := []string{
		restartHoldCause, handoffHoldCause, bootReplayHoldCause,
		q9CauseNotSettled, q9CauseReplayNeeded, q9CauseNotReplayed, q9CauseStopProved,
		q9CauseCatchingUp, q9CauseSeeding, q9CauseRetired, q9CauseRetiring,
		restartUndecidedCause(false, false),
	}
	covered := map[string]bool{}
	for _, tc := range cases {
		covered[tc.wantCause] = true
	}
	for _, cause := range causes {
		if !covered[cause] {
			t.Errorf("no case expects the hold cause %q", cause)
		}
	}
	codes := map[cluster.Code]bool{}
	for _, tc := range cases {
		codes[tc.want] = true
	}
	for _, code := range []cluster.Code{0, cluster.CodeUnavailable, cluster.CodeNotOwner} {
		if !codes[code] {
			t.Errorf("no case expects the refusal code %d", code)
		}
	}
}

// TestAdmitMaskMatchesThePerSlotLoop guards Q9 (S1): after AdmitMask admits one owned
// range at a time, a scan must still get the refusal the per-slot loop gives, for the
// same first slot, whatever state the pairs of its mask are in.
func TestAdmitMaskMatchesThePerSlotLoop(t *testing.T) {
	cases := []q9Case{
		{
			name: "one owned slot",
			mask: func(b *q9Board) []uint16 { return []uint16{b.owned[0]} },
		},
		{
			name: "owned slots inside one mask, first and last of them",
			mask: func(b *q9Board) []uint16 {
				return []uint16{b.owned[0], b.owned[1], b.owned[len(b.owned)-1]}
			},
		},
		{
			name:     "the first and last slot of the ring, every slot owned",
			allOwned: true,
			mask:     func(*q9Board) []uint16 { return []uint16{0, storage.SlotCount - 1} },
		},
		{
			name:     "a handoff hold on the first slot of the ring",
			allOwned: true,
			setup:    func(b *q9Board) { b.flags(0, flagSending|flagReplayed) },
			mask:     func(*q9Board) []uint16 { return []uint16{0, storage.SlotCount - 1} },
			want:     cluster.CodeUnavailable, wantCause: handoffHoldCause,
		},
		{
			name:     "a handoff hold on the last slot of the ring",
			allOwned: true,
			setup:    func(b *q9Board) { b.flags(storage.SlotCount-1, flagSending|flagReplayed) },
			mask:     func(*q9Board) []uint16 { return []uint16{0, storage.SlotCount - 1} },
			want:     cluster.CodeUnavailable, wantCause: handoffHoldCause,
		},
		{
			name:     "a hold between the first and last slot of the ring",
			allOwned: true,
			setup:    func(b *q9Board) { b.flags(5, flagSending|flagReplayed) },
			mask:     func(*q9Board) []uint16 { return []uint16{0, 5, storage.SlotCount - 1} },
			want:     cluster.CodeUnavailable, wantCause: handoffHoldCause,
		},
		{
			name:  "a held owned slot before a slot another node owns",
			setup: func(b *q9Board) { b.hold(b.owned[0], flagAwaiting|flagReplayed, "n2") },
			mask: func(b *q9Board) []uint16 {
				return []uint16{b.owned[0], b.foreignAbove(b.owned[0])}
			},
			want: cluster.CodeUnavailable, wantCause: handoffHoldCause,
		},
		{
			name:  "a held owned slot after a slot another node owns",
			setup: func(b *q9Board) { b.flags(b.owned[len(b.owned)-1], flagSending|flagReplayed) },
			mask: func(b *q9Board) []uint16 {
				return []uint16{b.foreignBelow(b.owned[len(b.owned)-1]), b.owned[len(b.owned)-1]}
			},
			want: cluster.CodeNotOwner,
		},
		{
			name: "a mask straddling an owned range boundary",
			mask: func(b *q9Board) []uint16 {
				// The first pair of owned slots with a slot another node owns between them:
				// the mask runs from the end of one owned range into the head of the next.
				for i := 1; i < len(b.owned); i++ {
					if b.owned[i] > b.owned[i-1]+1 {
						slots := make([]uint16, 0, b.owned[i]-b.owned[i-1]+1)
						for slot := b.owned[i-1]; slot <= b.owned[i]; slot++ {
							slots = append(slots, slot)
						}
						return slots
					}
				}
				b.t.Fatal("the fixture table gives this node one unbroken range")
				return nil
			},
			want: cluster.CodeNotOwner,
		},
		{
			name:  "the restart hold of a peer-less awaiting pair",
			setup: func(b *q9Board) { b.hold(b.owned[1], flagAwaiting|flagReplayed, "") },
			mask:  func(b *q9Board) []uint16 { return []uint16{b.owned[1]} },
			want:  cluster.CodeUnavailable, wantCause: restartHoldCause,
		},
		{
			name:    "a membership change not yet applied",
			setup:   func(*q9Board) {},
			settled: func(uint64) bool { return false },
			mask:    func(b *q9Board) []uint16 { return []uint16{b.owned[1]} },
			want:    cluster.CodeUnavailable, wantCause: q9CauseNotSettled,
		},
		{
			name:  "a boot replay waiting for a declaration",
			setup: func(b *q9Board) { b.flags(b.owned[1], flagBootReplay|flagReplayed|flagStopProved) },
			mask:  func(b *q9Board) []uint16 { return []uint16{b.owned[1]} },
			want:  cluster.CodeUnavailable, wantCause: bootReplayHoldCause,
		},
		{
			name:  "a failed apply to replay",
			setup: func(b *q9Board) { b.flags(b.owned[1], flagReplayNeeded|flagReplayed|flagStopProved) },
			mask:  func(b *q9Board) []uint16 { return []uint16{b.owned[1]} },
			want:  cluster.CodeUnavailable, wantCause: q9CauseReplayNeeded,
		},
		{
			name:      "the undecided window after a restart",
			setup:     func(b *q9Board) { b.flags(b.owned[1], flagStopProved) },
			undecided: func() string { return restartUndecidedCause(false, false) },
			mask:      func(b *q9Board) []uint16 { return []uint16{b.owned[1]} },
			want:      cluster.CodeUnavailable, wantCause: restartUndecidedCause(false, false),
		},
		{
			name:  "a log tail not replayed since the restart",
			setup: func(b *q9Board) { b.flags(b.owned[1], flagStopProved) },
			mask:  func(b *q9Board) []uint16 { return []uint16{b.owned[1]} },
			want:  cluster.CodeUnavailable, wantCause: q9CauseNotReplayed,
		},
		{
			name:  "the previous owner not yet proved stopped",
			setup: func(b *q9Board) { b.flags(b.owned[1], flagReplayed) },
			mask:  func(b *q9Board) []uint16 { return []uint16{b.owned[1]} },
			want:  cluster.CodeUnavailable, wantCause: q9CauseStopProved,
		},
		{
			name: "catching up to the highest position the copies report",
			setup: func(b *q9Board) {
				b.flags(b.owned[1], flagReplayed|flagStopProved)
				b.fx.topo.target = cluster.Position{Epoch: testEpoch, Seq: 1}
			},
			mask: func(b *q9Board) []uint16 { return []uint16{b.owned[1]} },
			want: cluster.CodeUnavailable, wantCause: q9CauseCatchingUp,
		},
		{
			name:  "a copy still seeding",
			setup: func(b *q9Board) { b.state(b.owned[1], machine.SlotSeeding) },
			mask:  func(b *q9Board) []uint16 { return []uint16{b.owned[1]} },
			want:  cluster.CodeUnavailable, wantCause: q9CauseSeeding,
		},
		{
			name:  "a copy retired",
			setup: func(b *q9Board) { b.state(b.owned[1], machine.SlotRetired) },
			mask:  func(b *q9Board) []uint16 { return []uint16{b.owned[1]} },
			want:  cluster.CodeUnavailable, wantCause: q9CauseRetired,
		},
		{
			name:  "a copy retiring",
			setup: func(b *q9Board) { b.state(b.owned[1], machine.SlotRetiring) },
			mask:  func(b *q9Board) []uint16 { return []uint16{b.owned[1]} },
			want:  cluster.CodeUnavailable, wantCause: q9CauseRetiring,
		},
		// The five cases below put the slot that must not be cleared in the INTERIOR of one mask
		// of this node's own clean slots. A wrong clear of a run's last slot is rescued by
		// confirmRun admitting it again, so a case that masks only the bad slot cannot see one:
		// the bad slot must be followed by a slot of the run that does admit.
		{
			name: "a copy still seeding inside one owned run",
			setup: func(b *q9Board) {
				b.state(b.consecutiveOwned(3)[1], machine.SlotSeeding)
			},
			mask: func(b *q9Board) []uint16 { return b.consecutiveOwned(3) },
			want: cluster.CodeUnavailable, wantCause: q9CauseSeeding,
		},
		{
			name: "a copy retired inside one owned run",
			setup: func(b *q9Board) {
				b.state(b.consecutiveOwned(3)[1], machine.SlotRetired)
			},
			mask: func(b *q9Board) []uint16 { return b.consecutiveOwned(3) },
			want: cluster.CodeUnavailable, wantCause: q9CauseRetired,
		},
		{
			name: "a copy retiring inside one owned run",
			setup: func(b *q9Board) {
				b.state(b.consecutiveOwned(3)[1], machine.SlotRetiring)
			},
			mask: func(b *q9Board) []uint16 { return b.consecutiveOwned(3) },
			want: cluster.CodeUnavailable, wantCause: q9CauseRetiring,
		},
		{
			// Behind the target the Handoff reports, with a clean pair and no hold flag: only
			// holdCause sees it, and the run has a clean slot after it.
			name: "a pair catching up inside one owned run",
			setup: func(b *q9Board) {
				run := b.consecutiveOwned(3)
				b.fx.topo.target = cluster.Position{Epoch: testEpoch, Seq: 5}
				for _, slot := range []uint16{run[0], run[2]} {
					b.applied(slot, b.fx.topo.target)
				}
			},
			mask: func(b *q9Board) []uint16 { return b.consecutiveOwned(3) },
			want: cluster.CodeUnavailable, wantCause: q9CauseCatchingUp,
		},
		{
			// A slot another node owns, carrying this node's clean copy pair (fx.markReady),
			// between two slots this node owns: only the owner row says it may not be cleared.
			name: "a slot another node owns with a clean copy pair inside one owned run",
			setup: func(b *q9Board) {
				b.fx.markReady(b.foreignAbove(b.owned[0]))
			},
			mask: func(b *q9Board) []uint16 {
				foreign := b.foreignAbove(b.owned[0])
				return []uint16{b.owned[0], foreign, b.ownedAbove(foreign)}
			},
			want: cluster.CodeNotOwner,
		},
		{
			name: "a mask that meets a hold before an admitted slot",
			setup: func(b *q9Board) {
				b.flags(b.owned[1], flagStopProved)
			},
			mask: func(b *q9Board) []uint16 { return []uint16{b.owned[0], b.owned[1], b.owned[2]} },
			want: cluster.CodeUnavailable, wantCause: q9CauseNotReplayed,
		},
		{
			name: "a mask of a slot no node owns",
			setup: func(b *q9Board) {
				b.fx.topo.table = cluster.BuildTable(cluster.ClusterState{Epoch: int64(testEpoch), Members: testMembers()})
			},
			mask: func(b *q9Board) []uint16 { return []uint16{b.owned[0]} },
			want: cluster.CodeUnavailable,
		},
		{
			// The held pair is inside the owned range the mask walks and the scan leaves
			// it out: an admission per range that judges the whole range instead of the
			// mask refuses a scan that today admits.
			name: "a held pair inside one owned range the mask leaves out",
			setup: func(b *q9Board) {
				run := b.consecutiveOwned(3)
				b.hold(run[1], flagSending|flagReplayed, "n2")
			},
			mask: func(b *q9Board) []uint16 {
				run := b.consecutiveOwned(3)
				return []uint16{run[0], run[2]}
			},
		},
		{
			// The catching-up pair is the second masked slot of one owned range: an
			// admission per range that reads the range's first slot only misses it.
			name: "a pair catching up behind an admitted slot of the same range",
			setup: func(b *q9Board) {
				run := b.consecutiveOwned(2)
				b.fx.topo.target = cluster.Position{Epoch: testEpoch, Seq: 5}
				b.flags(run[0], flagReplayed|flagStopProved)
				b.applied(run[0], b.fx.topo.target)
				b.flags(run[1], flagReplayed|flagStopProved)
			},
			mask: func(b *q9Board) []uint16 {
				run := b.consecutiveOwned(2)
				return []uint16{run[0], run[1]}
			},
			want: cluster.CodeUnavailable, wantCause: q9CauseCatchingUp,
		},
		{
			// A send hold, a seeding record and a failed apply in one mask: the scan must
			// stop at the first, with that slot's cause.
			name: "a send hold before a seeding copy and a failed apply",
			setup: func(b *q9Board) {
				run := b.consecutiveOwned(4)
				b.hold(run[1], flagSending|flagReplayed, "n2")
				b.state(run[2], machine.SlotSeeding)
				b.flags(run[3], flagReplayNeeded|flagReplayed|flagStopProved)
			},
			mask: func(b *q9Board) []uint16 {
				run := b.consecutiveOwned(4)
				return []uint16{run[0], run[1], run[2], run[3]}
			},
			want: cluster.CodeUnavailable, wantCause: handoffHoldCause,
		},
		{
			// An unsettled epoch holds the pairs this node owes, not the ownership split: a
			// slot another node owns is still NOT_OWNER, and an admission per range must
			// not turn it into a hold.
			name:    "an unsettled epoch still forwards a slot another node owns",
			settled: func(uint64) bool { return false },
			mask: func(b *q9Board) []uint16 {
				return []uint16{b.foreignAbove(b.owned[0])}
			},
			want: cluster.CodeNotOwner,
		},
	}
	assertEveryHoldCauseHasACase(t, cases)
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			members := 3
			if tc.allOwned {
				members = 1
			}
			board := q9NewBoard(t, members)
			if tc.setup != nil {
				tc.setup(board)
			}
			gate := board.gate(tc.settled, tc.undecided)
			mask := board.maskOf(tc.mask(board)...)
			wantSlot, wantErr := q9PerSlotMask(gate, testDB, testBucket, mask)
			gotErr := gate.AdmitMask(t.Context(), testDB, testBucket, mask)
			q9SameRefusal(t, wantSlot, wantErr, gotErr)
			if code := q9Code(wantErr); code != tc.want {
				t.Fatalf("the case no longer holds: the per-slot loop refuses with %d, the case expects %d", code, tc.want)
			}
			if tc.wantCause != "" && !strings.Contains(wantErr.Error(), tc.wantCause) {
				t.Fatalf("the case no longer holds: the per-slot loop refuses slot %d for another reason than %q: %v", wantSlot, tc.wantCause, wantErr)
			}
		})
	}
}

// BenchmarkAdmitMaskFullMask is the scan Q9 (S1) exists to make cheaper: a node that owns
// every slot admits a mask of all 8,192, which is 8,192 Admit calls per op before Q9.
func BenchmarkAdmitMaskFullMask(b *testing.B) {
	board := q9NewBoard(b, 1)
	gate := board.gate(nil, nil)
	var full cluster.SlotMask
	for slot := uint16(0); slot < storage.SlotCount; slot++ {
		full.Set(slot)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if err := gate.AdmitMask(context.Background(), testDB, testBucket, &full); err != nil {
			b.Fatalf("AdmitMask: %v", err)
		}
	}
}
