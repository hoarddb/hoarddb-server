package harness_test

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/harness"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
	"github.com/hoarddb/hoarddb-server/transport"
)

// This file holds the scenes of the returned-holder rule: a member was away
// while another ordered alone, came back, and the one that ordered went down before the first had
// read its log. The member that is back must refuse those pairs, naming the member it waits for,
// until that member answers; it must never answer NOT_FOUND for a write that was acknowledged.
// Every scene forms at P0, whose dead_ms (10 minutes) no scene comes near. The scenes that end
// with the stand-in's answer may lose no write, so their declared loss set is empty. In those that end
// without it, the loss rule must declare every short write.

// owedLossLines are the parts of the log lines that say a pair opened without a copy. None of
// them is part of the wait's own lines, which only say what would be lost.
var owedLossLines = []string{" opens without n", " opens on the ", " opens after every live copy answered"}

// owedDialsRefused keeps a channel cut for the whole scene: more dials than a peer makes in it.
const owedDialsRefused = 1 << 20

// owedChannels are the channels a member's position and its log travel on. Raft and the probes use
// others, so a member can be committed active while these are cut.
var owedChannels = []transport.Channel{transport.ChannelData, transport.ChannelSeed}

// owedHungDelay is what each write to a hung member takes: longer than any deadline a Tick gives its
// position queries, so all of them end on the deadline and none is refused.
const owedHungDelay = 3 * time.Second

// owedCommitBudget bounds the wait for a membership commit after the partition. Two members elect
// a leader while one is still starting: seconds on a quiet host, 49 s seen on a loaded one.
const owedCommitBudget = 2 * time.Minute

// owedDead is the dead_ms the rows that end at the deadline commit once their scene stands. The scene
// itself forms at P0's: n3 is down while it forms, and on a loaded host for longer than this.
const owedDead = 20 * time.Second

// owedOpenBudget bounds the wait for a pair to open once nothing holds it: the deadline when it is
// still ahead, a stop bound and the catch-up.
const owedOpenBudget = 90 * time.Second

// owedShape is what differs between the scenes.
type owedShape struct {
	owner  string // owns the short ids: n3 is the returning-owner shape, n1 the returned-copy shape
	seed   string // prefixes the ids
	bucket string // holds the short ids; "" is proofBucket
	// killed kills the stand-in where the other scenes cut it off.
	killed bool
}

// owedScene is a three-member RF 2 cluster in which away was committed down while standIn, the
// only other copy of the short ids, acknowledged them alone; away is back and active, and standIn
// is cut off, alive, and committed down.
type owedScene struct {
	c       *harness.Cluster
	l       *harness.Ledger
	log     *capturedLog
	watch   *harness.MemberWatch
	bucket  string
	away    string
	standIn string
	short   []string
}

// linesWith returns the captured log lines that contain any of parts.
func (l *capturedLog) linesWith(parts ...string) []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	var found []string
	for line := range strings.Lines(l.text.String()) {
		for _, part := range parts {
			if strings.Contains(line, part) {
				found = append(found, strings.TrimSpace(line))
				break
			}
		}
	}
	return found
}

// newOwedScene builds the scene of shape, n2 in neither role: away is n3 and the stand-in n1. It
// fails with SCENARIO NOT REACHED when a step did not produce the state the rows judge.
func newOwedScene(t *testing.T, shape owedShape) *owedScene {
	t.Helper()
	h3Gate(t)
	s := &owedScene{log: captureLog(t), bucket: proofBucket, away: "n3", standIn: "n1"}
	s.c = h3Setup(t, harness.P0, harness.Options{WCTimeout: 300 * time.Millisecond})
	c := s.c
	if shape.bucket != "" {
		s.bucket = shape.bucket
		s.createBucketDeclaredOnAway(t)
	}
	s.watch = harness.WatchMembers(c)
	t.Cleanup(s.watch.Stop)
	ids := s.idsOwnedBy(t, shape.owner, 13, shape.seed)
	probe, ids := ids[0], ids[1:]
	s.l = harness.NewLedger(t, harness.LedgerOptions{DB: proofDB, Bucket: s.bucket, ProbeID: probe})
	h3Preack(t, s.l, c, s.standIn, "w-before", []string{probe})

	s.l.Fault("kill " + s.away)
	c.Kill(s.away)
	h3AwaitMember(t, c, s.standIn, s.away, cluster.MemberDown, quorumFailoverBudget)
	// n2 is who activate watches: while it has not applied the down commit it still shows away active
	// from before the kill, and activate would return without asking.
	h3AwaitMember(t, c, "n2", s.away, cluster.MemberDown, quorumFailoverBudget)
	c.AwaitLeasesOn([]string{"n1", "n2"}, 30*time.Second)
	c.Await("three short acknowledgements by "+s.standIn+" alone", 60*time.Second, func() bool {
		for _, id := range ids {
			if len(s.short) == 3 {
				return true
			}
			got, err := h3Write(s.l, c, s.standIn, "w-short", id, 5*time.Second)
			if err == nil && got.Outcome == machine.OutcomeAppliedDegraded && got.CopiesConfirmed == 1 && got.ServedBy == s.standIn {
				s.short = append(s.short, id)
				ids = ids[1:]
			}
		}
		return len(s.short) == 3
	})
	// The hold waits only for a member whose committed bit says it holds the pair.
	c.Await(s.standIn+"'s SEEDED bit for every short write to be committed on n2", 30*time.Second, func() bool {
		state := c.Node("n2").State()
		slots := []uint16{owedSlot(t, "_buckets", s.bucket)}
		for _, id := range s.short {
			slots = append(slots, owedSlot(t, s.bucket, id))
		}
		// The declaration's slot is judged only by the scene whose bucket is placed on n3 and n1.
		if shape.bucket == "" {
			slots = slots[1:]
		}
		return !slices.ContainsFunc(slots, func(slot uint16) bool {
			return !bug0842HasBit(state, s.standIn, owedDatabaseID(t, state), slot)
		})
	})

	if shape.killed {
		s.l.Fault(fmt.Sprintf("kill %s, restart %s", s.standIn, s.away))
		c.Kill(s.standIn)
	} else {
		s.l.Fault(fmt.Sprintf("partition %s | [n2 %s], restart %s", s.standIn, s.away, s.away))
		s.cut()
	}
	c.RestartUnsynced(s.away)
	s.activate(t, s.away, "n2", s.away)
	h3AwaitMember(t, c, "n2", s.standIn, cluster.MemberDown, owedCommitBudget)
	h3AwaitMember(t, c, s.away, s.standIn, cluster.MemberDown, owedCommitBudget)
	if !h3MemberIs(c, s.away, s.away, cluster.MemberActive, 10*time.Second) {
		t.Fatalf("SCENARIO NOT REACHED: %s does not show itself active with %s down", s.away, s.standIn)
	}
	return s
}

// cut separates the stand-in from the other two members.
func (s *owedScene) cut() { s.c.Partition([]string{s.standIn}, []string{"n2", s.away}) }

// owedSlot is the slot of document id in bucket of the proof database.
func owedSlot(t *testing.T, bucket, id string) uint16 {
	t.Helper()
	slot, err := wire.PlacementOf(proofDB, bucket, id)
	if err != nil {
		t.Fatal(err)
	}
	return slot
}

// createBucketDeclaredOnAway creates the scene's bucket under a name, from the prefix it holds,
// whose declaration n3 owns and n1 copies: the slot that n3 will hold for n1.
func (s *owedScene) createBucketDeclaredOnAway(t *testing.T) {
	t.Helper()
	leader := s.c.Node(s.c.AwaitLeader(10 * time.Second))
	prefix := s.bucket
	for i := range 5000 {
		s.bucket = fmt.Sprintf("%s%d", prefix, i)
		owner, copies, err := leader.Owner(proofCtx(t), proofDB, "_buckets", s.bucket)
		if err != nil {
			t.Fatalf("placing the declaration of %s: %v", s.bucket, err)
		}
		if owner != s.away || !slices.Contains(copies, s.standIn) {
			continue
		}
		if err := ledgerRetrySetup(s.c, func() error {
			_, createErr := leader.CreateBucket(proofCtx(t), proofDB, s.bucket, wire.Field{Name: "name", Type: "string"}, wire.Field{Name: "seq", Type: "int"})
			return createErr
		}); err != nil {
			t.Fatalf("creating the bucket %s: %v", s.bucket, err)
		}
		s.c.AwaitLeases(30 * time.Second)
		s.c.AwaitSeedPassesCurrent(30 * time.Second)
		return
	}
	t.Fatalf("SCENARIO NOT REACHED: no bucket name from %q has its declaration on %s and %s", prefix, s.away, s.standIn)
}

// idsOwnedBy returns count ids of the scene's bucket that owner owns and n2 holds no copy of, or,
// for n2 itself, that it owns.
func (s *owedScene) idsOwnedBy(t *testing.T, owner string, count int, seed string) []string {
	t.Helper()
	var ids []string
	for i := 0; len(ids) < count; i++ {
		if i > 20000 {
			t.Fatalf("SCENARIO NOT REACHED: no %d ids of %s owned by %s", count, s.bucket, owner)
		}
		id := fmt.Sprintf("%s-%d", seed, i)
		got, copies, err := s.c.Node("n2").Owner(proofCtx(t), proofDB, s.bucket, id)
		if err != nil {
			t.Fatalf("placing %s: %v", id, err)
		}
		if got == owner && (owner == "n2" || !slices.Contains(copies, "n2")) {
			ids = append(ids, id)
		}
	}
	return ids
}

// owedDatabaseID is the id of the proof database in state.
func owedDatabaseID(t *testing.T, state cluster.ClusterState) uint64 {
	t.Helper()
	for _, db := range state.Databases {
		if db.Name == proofDB {
			return uint64(db.ID)
		}
	}
	t.Fatalf("SCENARIO NOT REACHED: the state has no database %q", proofDB)
	return 0
}

// activate asks whichever node of side leads to make member active, until n2 shows it active. The
// harness holds a member's own ask (Options.JoinerActivation is off), so the scene decides when.
func (s *owedScene) activate(t *testing.T, member string, side ...string) {
	t.Helper()
	var last error
	c := s.c
	deadline := time.Now().Add(owedCommitBudget)
	for !h3MemberIs(c, "n2", member, cluster.MemberActive, 100*time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("SCENARIO NOT REACHED: %s was not committed active in %s; the last refusal: %v", member, owedCommitBudget, last)
		}
		for _, id := range side {
			if !c.Node(id).IsLeader() {
				continue
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			if err := c.Node(id).Activate(ctx, member); err != nil {
				last = err
			}
			cancel()
		}
	}
}

// refusal reads id through the member that is back and returns its refusal. A served read or a
// NOT_FOUND fails the row: the write was acknowledged and only the stand-in holds it. The read
// stays out of the ledger, whose bound on a run of refusals is for a pair that is not waiting.
func (s *owedScene) refusal(t *testing.T, id string) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	doc, err := s.c.Node(s.away).Get(ctx, proofDB, s.bucket, id)
	if err == nil {
		t.Fatalf("%s served %s as %v while %s, the only member that holds the write, cannot answer it", s.away, id, doc, s.standIn)
	}
	if h3DocumentNotFound(err) {
		t.Fatalf("DATA LOSS: %s answered NOT_FOUND for %s, which %s acknowledged applied_degraded and still holds: %v", s.away, id, s.standIn, err)
	}
	return err
}

// requireWaitRefusal fails the row unless err is the refusal of a pair that waits for the
// stand-in: retryable, naming the member, the way out and what the request did.
func (s *owedScene) requireWaitRefusal(t *testing.T, what string, err error, did string) {
	t.Helper()
	if h3Code(err) != cluster.CodeUnavailable {
		t.Fatalf("%s answered %v, want UNAVAILABLE", what, err)
	}
	for _, want := range []string{"waits for " + s.standIn + ", which is down", did, "Start " + s.standIn + " again", "replace-node " + s.standIn} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("the refusal of %s does not say %q: %v", what, want, err)
		}
	}
}

// requireHeldWhileDown is step 6 of the rows: for three stop bounds every read of a short write
// through the member that is back is refused with the wait's text, a write to one of the slots is
// refused inside a second, and 'status' names the stand-in.
func (s *owedScene) requireHeldWhileDown(t *testing.T) {
	t.Helper()
	// Until its first pass over the state the member may refuse for another named reason (its
	// lease, its restart). NOT_FOUND and a served read fail in refusal, whenever they come.
	s.c.Await(s.away+" to refuse every short write because it waits for "+s.standIn, 30*time.Second, func() bool {
		for _, id := range s.short {
			if !strings.Contains(s.refusal(t, id).Error(), "waits for "+s.standIn+", which is down") {
				return false
			}
		}
		return true
	})
	reads, holdUntil := 0, time.Now().Add(3*harness.P0.StopBound())
	s.c.Await("three stop bounds of refused reads", 60*time.Second, func() bool {
		for _, id := range s.short {
			s.requireWaitRefusal(t, "a read of "+id, s.refusal(t, id), "Nothing was returned.")
			reads++
		}
		return time.Now().After(holdUntil)
	})
	began := time.Now()
	// Out of the ledger like the reads: its bound on a run of refusals is for a pair that is not waiting.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	_, err := s.c.Node(s.away).Upsert(ctx, proofDB, s.bucket, docOf(s.short[0], "w-held"))
	cancel()
	took := time.Since(began)
	if err == nil {
		t.Fatalf("%s ordered a write on the slot of %s while %s holds a write it has not read", s.away, s.short[0], s.standIn)
	}
	s.requireWaitRefusal(t, "a write of "+s.short[0], err, "Nothing was written")
	if took >= time.Second {
		t.Errorf("the write to a waiting slot was refused after %s, want inside 1s: it was parked", took)
	}
	if words := cluster.CatchUpStatus(owedCatchUp(t, s.c, s.away)); !strings.Contains(words, "for "+s.standIn+", which is down") {
		t.Errorf("'status' on %s reads %q, want it to name %s as the member its pairs wait for", s.away, words, s.standIn)
	}
	t.Logf("%s refused %d reads over three stop bounds, and a write in %s", s.away, reads, took.Round(time.Microsecond))
}

// heldPairs names the members that still hold pairs they own, with their status line, "" when none.
func (s *owedScene) heldPairs(t *testing.T) string {
	t.Helper()
	var held []string
	for _, id := range s.c.IDs() {
		if catchUp := owedCatchUp(t, s.c, id); catchUp.Held > 0 || catchUp.Waiting > 0 {
			held = append(held, id+": "+cluster.CatchUpStatus(catchUp))
		}
	}
	return strings.Join(held, " | ")
}

// owedCatchUp is the catch-up state 'status' prints for node, read from a describe_node answer.
func owedCatchUp(t *testing.T, c *harness.Cluster, node string) cluster.CatchUp {
	t.Helper()
	handler, err := wire.NewRingHandler(c.Node(node), batchNext, batchAllowAll{})
	if err != nil {
		t.Fatal(err)
	}
	payload, err := wire.EncodeRingAdmin(wire.RingAdminRequest{Cmd: wire.AdminDescribeNode})
	if err != nil {
		t.Fatal(err)
	}
	frame, err := handler(proofCtx(t), transport.NewFrameWithID(transport.OpRingAdmin, [16]byte{0x12, 0x52}, payload))
	if err != nil || frame.Opcode != transport.OpRingReply {
		t.Fatalf("describe_node on %s: %v %v", node, frame, err)
	}
	reply, err := wire.DecodeRingAdminReply(frame.Payload)
	if err != nil || reply.Node == nil || reply.Node.CatchUp == nil {
		t.Fatalf("describe_node on %s answered no catch_up: %+v %v", node, reply, err)
	}
	return *reply.Node.CatchUp
}

// finish is the end of every row that lost nothing: finishServed, and no line of the whole scene says
// a pair opened without a copy.
func (s *owedScene) finish(t *testing.T) {
	t.Helper()
	s.finishServed(t)
	if lines := s.log.linesWith(owedLossLines...); len(lines) > 0 {
		t.Errorf("nothing was lost and the log says %d times that a pair opened without a copy, first: %s", len(lines), lines[0])
	}
}

// finishServed ends a row with the stand-in reachable and committed active: each short write is served
// through the member that was away with its acknowledged value, every hold ends, and the ledger finds
// nothing lost.
func (s *owedScene) finishServed(t *testing.T) {
	t.Helper()
	// The hold ends with the stand-in's answer, so the ledger's bound on refusals after a fault
	// is timed from its return and not from the heal.
	s.l.Fault(s.standIn + " can answer again: the member the hold waits for is back (not an injected fault)")
	for _, id := range s.short {
		h3ReadServed(t, s.l, s.c, s.away, "r-short", id, 60*time.Second)
	}
	s.c.AwaitConverged(30 * time.Second)
	s.c.AwaitLeases(30 * time.Second)
	// The short ids are three pairs of thousands. Every hold must end once all three members are
	// back, on the stand-in's own pairs too: a pair that stays held refuses its clients for good.
	var held string
	deadline := time.Now().Add(60 * time.Second)
	for held = s.heldPairs(t); held != "" && time.Now().Before(deadline); held = s.heldPairs(t) {
		// sleep-lint:allow polling interval of a loop bounded by its own deadline
		time.Sleep(250 * time.Millisecond)
	}
	if held != "" {
		t.Errorf("every member is active and answers, and 60 s later pairs are still held: %s", held)
	}
	h3Check(t, s.c, s.l, nil, nil, nil)
}

// heal lifts the partition and makes the stand-in active again.
func (s *owedScene) heal(t *testing.T) {
	t.Helper()
	s.l.Fault("heal")
	s.c.Heal()
	s.activate(t, s.standIn, s.c.IDs()...)
	h3AwaitMember(t, s.c, s.away, s.standIn, cluster.MemberActive, 30*time.Second)
	// activate asks for the stand-in, which was cut off and has not read the log yet: Raft backs off
	// from a peer it could not reach, for seconds after the heal. Until the stand-in applies its own
	// return it still acts on the epoch before it went down (its own row says active there too), so
	// "it can answer again", which finish times the refusals from, is true only from here.
	returned := s.c.Node(s.away).State().Epoch
	s.c.Await(s.standIn+" to apply the epoch that brought it back", owedCommitBudget, func() bool {
		return s.c.Node(s.standIn).State().Epoch >= returned
	})
}

// TestAReturningOwnerHoldsItsPairsUntilTheStandInIsBack: n3 owns the pairs and was away while n1
// acknowledged three writes alone. n3 takes the pairs back with n1 down, and must refuse them
// until n1 has answered. [BREAK: Handoff.target never sets owed from owedCandidates]
func TestAReturningOwnerHoldsItsPairsUntilTheStandInIsBack(t *testing.T) {
	s := newOwedScene(t, owedShape{owner: "n3", seed: "oh"})
	s.requireHeldWhileDown(t)
	s.heal(t)
	s.finish(t)
}

// TestAReturnedCopyPromotedBeforeItCaughtUpHoldsUntilTheOwnerIsBack: n1 owns the pairs and
// acknowledged three writes alone while its copy n3 was away. n3 is back as a copy and is promoted
// when n1 goes down, before it has read n1's log. [BREAK: Replicator.Vouches answers true for
// every pair]
func TestAReturnedCopyPromotedBeforeItCaughtUpHoldsUntilTheOwnerIsBack(t *testing.T) {
	s := newOwedScene(t, owedShape{owner: "n1", seed: "oc"})
	s.requireHeldWhileDown(t)
	s.heal(t)
	s.finish(t)
}

// TestAHolderBackBeforeThePairOpensKeepsItsShortAcksAndLogsNoLoss: n1 is back before n3 has
// opened the pairs. Its answer ends the hold, nothing is lost and no line may say so.
func TestAHolderBackBeforeThePairOpensKeepsItsShortAcksAndLogsNoLoss(t *testing.T) {
	t.Run("answers", func(t *testing.T) {
		s := newOwedScene(t, owedShape{owner: "n3", seed: "ob"})
		s.heal(t)
		s.finish(t)
	})
	// n1 is active again and n3 gets no positions or data from it: the pair stays held for a live
	// member, and the node's log names it. The client's refusal is the general one of a held pair:
	// the name is in the log only. A silent n1 refuses every call at once; a hung one refuses
	// nothing, so each call ends on its caller's deadline (BUG-1268).
	for _, fault := range []struct {
		name string
		set  func(s *owedScene, on bool)
	}{
		{"silent", func(s *owedScene, on bool) {
			dials := 0
			if on {
				dials = owedDialsRefused
			}
			for _, ch := range owedChannels {
				s.c.DropChannel(s.away, s.standIn, ch, dials)
			}
		}},
		{"hung", func(s *owedScene, on bool) {
			delay := time.Duration(0)
			if on {
				delay = owedHungDelay
			}
			for _, ch := range owedChannels {
				s.c.DelayChannel(s.away, s.standIn, ch, delay)
			}
		}},
	} {
		t.Run(fault.name, func(t *testing.T) {
			s := newOwedScene(t, owedShape{owner: "n3", seed: "os"})
			silent := "waits for " + s.standIn + ": it was committed down and is active again, and it has not answered"
			fault.set(s, true)
			s.heal(t)
			holdUntil := time.Now().Add(3 * harness.P0.StopBound())
			s.c.Await("three stop bounds of refused reads with "+s.standIn+" active and "+fault.name, 60*time.Second, func() bool {
				for _, id := range s.short {
					if err := s.refusal(t, id); h3Code(err) != cluster.CodeUnavailable {
						t.Fatalf("a read of %s held for the %s %s answered %v, want UNAVAILABLE", id, fault.name, s.standIn, err)
					}
				}
				return time.Now().After(holdUntil)
			})
			if len(s.log.linesWith(silent)) == 0 {
				t.Errorf("no log line of %s says %q while it held the pairs for it", s.away, silent)
			}
			s.l.Fault("channels back")
			fault.set(s, false)
			s.finish(t)
		})
	}
}

// commitDead sets the cluster's dead_ms to owedDead. The wait's deadline is the time it began plus the
// committed dead_ms, so a scene that took longer than owedDead to build opens at this commit.
func (s *owedScene) commitDead(t *testing.T) {
	t.Helper()
	for _, id := range []string{s.away, "n2"} {
		want := owedDead.Milliseconds()
		s.c.Await("dead_ms to be committed on "+id, owedCommitBudget, func() bool {
			if s.c.Node(id).State().Settings.DeadMs == want {
				return true
			}
			for _, leader := range []string{s.away, "n2"} {
				if !s.c.Node(leader).IsLeader() {
					continue
				}
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				if err := s.c.Node(leader).SetSetting(ctx, "dead_ms", want); err != nil {
					t.Logf("committing dead_ms through %s: %v (asked again)", leader, err)
				}
				cancel()
			}
			return false
		})
	}
}

// standInDowns are the down commits of the stand-in so far.
func (s *owedScene) standInDowns() []harness.MemberDown {
	return slices.DeleteFunc(s.watch.Downs(), func(down harness.MemberDown) bool { return down.Node != s.standIn })
}

// awaitOpenedWithout waits until the member that was away answers NOT_FOUND for every short write:
// the pairs opened without the stand-in. Until then every read is refused. It returns when the first
// such answer came.
func (s *owedScene) awaitOpenedWithout(t *testing.T) time.Time {
	t.Helper()
	var first time.Time
	var last error
	deadline := time.Now().Add(owedOpenBudget)
	for {
		opened := 0
		for _, id := range s.short {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			doc, err := s.c.Node(s.away).Get(ctx, proofDB, s.bucket, id)
			cancel()
			switch {
			case err == nil:
				t.Fatalf("%s served %s as %v and %s never answered it", s.away, id, doc, s.standIn)
			case h3DocumentNotFound(err):
				if opened++; first.IsZero() {
					first = time.Now()
				}
			case h3Code(err) == cluster.CodeNotFound:
				t.Fatalf("%s answered that the bucket or database of %s does not exist: %v", s.away, id, err)
			default:
				last = err
			}
		}
		if opened == len(s.short) {
			return first
		}
		if time.Now().After(deadline) {
			t.Fatalf("the pairs of %s did not open without %s in %s; the last refusal: %v", s.away, s.standIn, owedOpenBudget, last)
		}
		// sleep-lint:allow polling interval of a loop bounded by its own deadline
		time.Sleep(20 * time.Millisecond)
	}
}

// requireNotBeforeDeadline fails the row when the pairs opened before the wait had lasted dead_ms.
func (s *owedScene) requireNotBeforeDeadline(t *testing.T, opened time.Time) {
	t.Helper()
	if waited := opened.Sub(s.standInDowns()[0].At); waited < owedDead {
		t.Errorf("%s opened the pairs %s after %s was committed down, before dead_ms (%s)", s.away, waited, s.standIn, owedDead)
	}
}

// deadlineLines and goneLines are the lines of a pair that opens without the stand-in: at the
// deadline (text D), and because it was declared dead or replaced (text E).
func (s *owedScene) deadlineLines() []string {
	return s.log.linesWith(fmt.Sprintf(" opens without %s: this node waited %s for it (the cluster's dead_ms) and it did not answer", s.standIn, owedDead))
}

func (s *owedScene) goneLines() []string {
	return s.log.linesWith(" opens without " + s.standIn + ", which held a copy of the pair")
}

// declaredLost is the loss set of the row under the loss rule at dead_ms deadAfter: every short
// write, and not the write both copies had.
func (s *owedScene) declaredLost(t *testing.T, deadAfter time.Duration) map[string]string {
	t.Helper()
	s.watch.Stop()
	profile := maps.Clone(harness.P0)
	profile["dead_ms"] = deadAfter.Milliseconds()
	lost := s.watch.LostWithADownOwner(s.l.Acks(), profile, harness.DefaultSettle)
	for _, id := range s.short {
		if _, declared := lost[id]; !declared {
			t.Errorf("%s was lost with %s and the loss rule does not declare it; it declares %v", id, s.standIn, lost)
		}
	}
	if len(lost) != len(s.short) {
		t.Errorf("the loss rule declares %d writes, want the %d short ones: %v", len(lost), len(s.short), lost)
	}
	return lost
}

// finishLost is the end of a row whose pairs opened without the stand-in: every short write is gone,
// and the ledger finds nothing wrong besides the loss set lost.
func (s *owedScene) finishLost(t *testing.T, lost map[string]string) {
	t.Helper()
	for _, id := range s.short {
		if _, err := h3Read(s.l, s.c, s.away, "r-short", id, 3*time.Second); !h3DocumentNotFound(err) {
			t.Errorf("a read of %s after the pairs opened answered %v, want NOT_FOUND", id, err)
		}
	}
	h3Check(t, s.c, s.l, lost, nil, nil)
}

// settle makes the stand-in active again and waits until no member holds a pair.
func (s *owedScene) settle(t *testing.T) {
	t.Helper()
	s.activate(t, s.standIn, s.c.IDs()...)
	s.c.AwaitConverged(30 * time.Second)
	s.c.AwaitLeases(30 * time.Second)
	s.c.Await("every hold to end", 60*time.Second, func() bool { return s.heldPairs(t) == "" })
}

// TestTheWaitEndsWhenTheMemberStaysDown: n1 never comes back. n3's own deadline and the detector's
// dead commit fall together, dead_ms after n1's down commit; whichever n3 sees first, the pairs open
// without n1 and the log says so. No single break turns it red: with the deadline removed the dead
// commit still opens the pairs. The next scene, where n1 is never declared dead, is the one that
// fails without the deadline.
func TestTheWaitEndsWhenTheMemberStaysDown(t *testing.T) {
	s := newOwedScene(t, owedShape{owner: "n3", seed: "od"})
	s.requireHeldWhileDown(t)
	s.commitDead(t)
	s.requireNotBeforeDeadline(t, s.awaitOpenedWithout(t))
	atDeadline, gone := s.deadlineLines(), s.goneLines()
	if len(atDeadline) > 1 || len(gone) > 1 || len(atDeadline)+len(gone) == 0 {
		t.Errorf("the log says %d times that the wait ran out and %d times that %s is gone, want one line of either:\n%s",
			len(atDeadline), len(gone), s.standIn, strings.Join(append(atDeadline, gone...), "\n"))
	}
	h3AwaitMember(t, s.c, s.away, s.standIn, cluster.MemberDead, 60*time.Second)
	// A dead member is refused for good, so it takes no part in the end of the row.
	s.l.Fault("kill " + s.standIn)
	s.c.Kill(s.standIn)
	s.c.AwaitLeasesOn([]string{"n2", s.away}, 30*time.Second)
	s.finishLost(t, s.declaredLost(t, owedDead))
}

// TestTheWaitEndsAtItsDeadlineWhenTheMemberIsUpAndNeverActive: n1 is reachable again, so the
// detector never declares it dead, and nobody makes it active. Only n3's own deadline ends the wait.
// [BREAK: Handoff.expireWaitClocksLocked never expires a clock]
func TestTheWaitEndsAtItsDeadlineWhenTheMemberIsUpAndNeverActive(t *testing.T) {
	s := newOwedScene(t, owedShape{owner: "n3", seed: "ou"})
	s.requireHeldWhileDown(t)
	s.l.Fault("heal")
	s.c.Heal()
	// An answered probe ends the detector's dead timer, and a member that reads the log is one the
	// probes reach. Shortening dead_ms before that could let the dead commit end the wait instead.
	s.c.Await(s.standIn+" to read that it was committed down", owedCommitBudget, func() bool {
		return h3MemberIs(s.c, s.standIn, s.standIn, cluster.MemberDown, 100*time.Millisecond)
	})
	answered := time.Now()
	s.c.Await("a round of probes to reach "+s.standIn, 30*time.Second, func() bool {
		return time.Since(answered) > 2*harness.P0.Detection()
	})
	s.commitDead(t)
	s.requireNotBeforeDeadline(t, s.awaitOpenedWithout(t))
	if !h3MemberIs(s.c, s.away, s.standIn, cluster.MemberDown, time.Second) {
		t.Fatalf("SCENARIO NOT REACHED: %s is not down any more, so the deadline is not what opened the pairs", s.standIn)
	}
	if lines := s.deadlineLines(); len(lines) != 1 {
		t.Errorf("the log says %d times that the wait ran out, want once:\n%s", len(lines), strings.Join(lines, "\n"))
	}
	if lines := s.goneLines(); len(lines) > 0 {
		t.Errorf("%s was neither declared dead nor replaced and the log says so: %s", s.standIn, lines[0])
	}
	s.settle(t)
	s.finishLost(t, s.declaredLost(t, owedDead))
}

// TestReplaceEndsTheWaitAndGivesUpTheCopy: the operator runs the statement the refusal names. The
// pairs open at its commit, far from the 10-minute deadline. [BREAK: Handoff.feedEpoch keeps
// waiting for a member that is joining in a new incarnation]
func TestReplaceEndsTheWaitAndGivesUpTheCopy(t *testing.T) {
	s := newOwedScene(t, owedShape{owner: "n3", seed: "or"})
	s.requireHeldWhileDown(t)
	s.l.Fault("wipe " + s.standIn + ", heal, replace-node " + s.standIn)
	s.c.WipeRing(s.standIn)
	s.c.Heal()
	s.c.RestartUnsynced(s.standIn)
	// The statement without --accept-loss, as the refusal quotes it.
	s.c.Await("replace-node "+s.standIn+" to be accepted", owedCommitBudget, func() bool {
		_, err := s.c.Membership(s.c.AwaitLeader(30*time.Second)).ReplaceNode(replaceCtx(t), s.standIn, s.c.Addr(s.standIn), s.c.KeyID(s.standIn), false)
		if err != nil {
			t.Logf("replace-node %s: %v (asked again)", s.standIn, err)
		}
		return err == nil
	})
	s.awaitOpenedWithout(t)
	if lines := s.goneLines(); len(lines) != 1 || !strings.Contains(lines[0], "replaced by a new member of the same name") {
		t.Errorf("the log says %d times that %s is gone, want once, and that it was replaced:\n%s", len(lines), s.standIn, strings.Join(lines, "\n"))
	}
	if lines := s.log.linesWith(" opens without " + s.standIn + ": this node waited"); len(lines) > 0 {
		t.Errorf("the replace ended the wait and the log says the deadline did: %s", lines[0])
	}
	s.c.ActivateWhileSeedingMoves(s.standIn, replaceSeedStall, replaceSeedCeiling)
	s.settle(t)
	s.finishLost(t, s.declaredLost(t, time.Duration(harness.P0["dead_ms"])*time.Millisecond))
}

// TestRestartingTheWaitingNodeKeepsTheWait: n3 restarts while it waits and is never committed down.
// It still refuses the pairs, on a clock that goes on, and serves the writes once n1 is back.
// [BREAK: Handoff.attachHoldFactsStore loads the covered epoch and not the stored waits]
func TestRestartingTheWaitingNodeKeepsTheWait(t *testing.T) {
	s := newOwedScene(t, owedShape{owner: "n3", seed: "ow"})
	s.requireHeldWhileDown(t)
	liveSince := owedMember(t, s.c, s.away).LiveSinceEpoch
	s.l.Fault("kill and restart " + s.away)
	s.c.Kill(s.away)
	s.c.RestartUnsynced(s.away)
	s.c.AwaitLeasesOn([]string{"n2", s.away}, owedCommitBudget)
	s.requireHeldWhileDown(t)
	if row := owedMember(t, s.c, s.away); row.State != cluster.MemberActive || row.LiveSinceEpoch != liveSince {
		t.Fatalf("SCENARIO NOT REACHED: %s was committed down by its restart (%v, live since epoch %d, was %d)", s.away, row.State, row.LiveSinceEpoch, liveSince)
	}
	// A restart is charged a minute (the grain of the record), so a clock that went on has at most nine
	// of the ten minutes left, and one that began again at the boot has more.
	left := time.Duration(owedCatchUp(t, s.c, s.away).WaitingLeftMS) * time.Millisecond
	if most := time.Duration(harness.P0["dead_ms"])*time.Millisecond - time.Minute; left <= 0 || left > most {
		t.Errorf("the wait has %s left after the restart, want at most %s: its clock began again", left, most)
	}
	s.heal(t)
	s.finish(t)
}

// owedMember is n2's committed row of member id.
func owedMember(t *testing.T, c *harness.Cluster, id string) cluster.Member {
	t.Helper()
	row, found := memberOf(c.Node("n2").State(), id)
	if !found {
		t.Fatalf("n2's state has no member %s", id)
	}
	return row
}

// TestARestartAfterTheReturnReadsTheStandInFirst is the cluster case of BUG-1277: n1 is back
// and active, and n3 restarts before it has read n1, from a Raft snapshot in which its own return is
// already committed. The new process sees no move, and the short ids are not read through it until n1
// is down again: nothing but the node itself can open their holds.
func TestARestartAfterTheReturnReadsTheStandInFirst(t *testing.T) {
	restarted := func(t *testing.T, seed string) *owedScene {
		t.Helper()
		s := newOwedScene(t, owedShape{owner: "n3", seed: seed})
		s.dropAwayChannels(owedDialsRefused)
		s.heal(t)
		liveSince := owedMember(t, s.c, s.away).LiveSinceEpoch
		s.l.Fault("restart " + s.away + " from a snapshot before it read " + s.standIn)
		if err := s.c.Node(s.away).TakeRaftSnapshot(); err != nil {
			t.Fatalf("SCENARIO NOT REACHED: %v", err)
		}
		s.c.Kill(s.away)
		s.c.RestartUnsynced(s.away)
		s.c.Await(s.away+" to hold the cluster's state again", 60*time.Second, func() bool {
			return s.c.Node(s.away).State().Epoch >= s.c.Node("n2").State().Epoch
		})
		if row := owedMember(t, s.c, s.away); row.State != cluster.MemberActive || row.LiveSinceEpoch != liveSince {
			t.Fatalf("SCENARIO NOT REACHED: %s was committed down by its restart (%v, live since epoch %d, was %d)", s.away, row.State, row.LiveSinceEpoch, liveSince)
		}
		return s
	}
	cutAgain := func(t *testing.T, s *owedScene) {
		t.Helper()
		s.l.Fault("partition " + s.standIn + " again")
		s.cut()
		h3AwaitMember(t, s.c, s.away, s.standIn, cluster.MemberDown, owedCommitBudget)
	}

	// n3 reads n1 before n1 goes down again, so it serves the writes alone. Without the holds it
	// answers NOT_FOUND; with a covered epoch that never rises again it refuses.
	// [BREAK: Handoff.noteOwnStateLocked never sets returnUnread]
	// [BREAK: supervisor.step does not call openUnreadReturnHolds]
	t.Run("it reads the stand-in and then serves alone", func(t *testing.T) {
		s := restarted(t, "zp")
		s.dropAwayChannels(0)
		var caughtUpAt time.Time
		s.c.Await(s.away+" to have nothing behind, held or seeding for ten heartbeats", 5*time.Minute, func() bool {
			catchUp := owedCatchUp(t, s.c, s.away)
			if !catchUp.Checked || catchUp.PairsBehind != 0 || catchUp.Held != 0 || catchUp.Waiting != 0 || catchUp.Seeding != 0 {
				caughtUpAt = time.Time{}
				return false
			}
			if caughtUpAt.IsZero() {
				caughtUpAt = time.Now()
			}
			// The covered epoch rises on the supervisor's next step after the last hold ended.
			return time.Since(caughtUpAt) >= 10*time.Duration(harness.P0["heartbeat_ms"])*time.Millisecond
		})
		cutAgain(t, s)
		var last error
		deadline := time.Now().Add(owedOpenBudget)
		for _, id := range s.short {
			for {
				ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
				_, err := s.c.Node(s.away).Get(ctx, proofDB, s.bucket, id)
				cancel()
				if err == nil {
					break
				}
				if last = err; h3DocumentNotFound(err) {
					t.Fatalf("DATA LOSS: %s answered NOT_FOUND for %s, which %s acknowledged applied_degraded and still holds: %v", s.away, id, s.standIn, err)
				}
				if time.Now().After(deadline) {
					t.Fatalf("%s read %s before the cut and does not serve %s alone %s after it: %v", s.away, s.standIn, id, owedOpenBudget, last)
				}
				// sleep-lint:allow polling interval of a loop bounded by its own deadline
				time.Sleep(200 * time.Millisecond)
			}
		}
		s.heal(t)
		// Not finish: the first use of a pair after its return hold opens a second restart hold, and with
		// n1 down that one logs that a copy is missing, as any restarted node that serves alone does.
		s.finishServed(t)
	})
	// n3 never reaches n1's log, so it must refuse until n1 is back.
	t.Run("it cannot read the stand-in and refuses", func(t *testing.T) {
		s := restarted(t, "zq")
		cutAgain(t, s)
		s.requireHeldWhileDown(t)
		s.dropAwayChannels(0)
		s.heal(t)
		s.finish(t)
	})
}

// dropAwayChannels cuts the position and log channels between the member that is back and the stand-in
// for that many dials, in both directions; 0 lifts the cut.
func (s *owedScene) dropAwayChannels(dials int) {
	for _, ch := range owedChannels {
		s.c.DropChannel(s.away, s.standIn, ch, dials)
		s.c.DropChannel(s.standIn, s.away, ch, dials)
	}
}

// TestAFlappingMemberLetsThePairOpenAtTheDeadline: n1 is made active and cut off again, over and
// over, and never answers n3. The wait's clock runs from the first down commit through all of it, so
// the pairs open sooner after the last one than dead_ms. [BREAK: Handoff.startOwedClockLocked starts
// the clock again on every down commit]
func TestAFlappingMemberLetsThePairOpenAtTheDeadline(t *testing.T) {
	s := newOwedScene(t, owedShape{owner: "n3", seed: "of"})
	s.requireHeldWhileDown(t)
	for _, ch := range owedChannels {
		s.c.DropChannel(s.away, s.standIn, ch, owedDialsRefused)
		s.c.DropChannel(s.standIn, s.away, ch, owedDialsRefused)
	}
	const flaps = 3
	for flap := 1; flap <= flaps; flap++ {
		s.l.Fault(fmt.Sprintf("flap %d: heal, %s active, cut", flap, s.standIn))
		s.c.Heal()
		s.activate(t, s.standIn, s.c.IDs()...)
		s.cut()
		s.c.Await(s.away+" to show "+s.standIn+" down again, refusing every read until then", owedCommitBudget, func() bool {
			for _, id := range s.short {
				if err := s.refusal(t, id); h3Code(err) != cluster.CodeUnavailable {
					t.Fatalf("a read of %s during flap %d answered %v, want UNAVAILABLE", id, flap, err)
				}
			}
			return len(s.standInDowns()) == flap+1 && h3MemberIs(s.c, s.away, s.standIn, cluster.MemberDown, 50*time.Millisecond)
		})
	}
	s.commitDead(t)
	opened := s.awaitOpenedWithout(t)
	s.requireNotBeforeDeadline(t, opened)
	downs := s.standInDowns()
	if len(downs) != flaps+1 {
		t.Fatalf("SCENARIO NOT REACHED: %s was committed down %d times, want %d", s.standIn, len(downs), flaps+1)
	}
	if since := opened.Sub(downs[flaps].At); since >= owedDead {
		t.Errorf("the pairs opened %s after the last down commit, want less than dead_ms (%s): the clock started again", since, owedDead)
	}
	if lines := s.deadlineLines(); len(lines) != 1 {
		t.Errorf("the log says %d times that the wait ran out, want once:\n%s", len(lines), strings.Join(lines, "\n"))
	}
	s.l.Fault("heal, channels back")
	for _, ch := range owedChannels {
		s.c.DropChannel(s.away, s.standIn, ch, 0)
		s.c.DropChannel(s.standIn, s.away, ch, 0)
	}
	s.c.Heal()
	s.settle(t)
	// The loss rule sees commits and not answers: n1 was active for longer than a stop bound in each
	// flap, so the rule calls it back and excuses nothing. Here the cut channels say it never answered.
	lost := map[string]string{}
	for _, id := range s.short {
		lost[id] = s.standIn + " flapped for dead_ms and never answered " + s.away
	}
	s.finishLost(t, lost)
}

// TestTheAwaitedMemberComesBackWhileItsDeclarationSlotWaitsForIt: the slot that holds the bucket's
// declaration is one of the pairs n3 holds for n1, and n1 is a process that died, so its boot
// replay needs a declaration that waits for n1 itself. It must come back all the same. Until then
// a member with a cold declaration cache refuses the whole bucket and never calls it missing.
func TestTheAwaitedMemberComesBackWhileItsDeclarationSlotWaitsForIt(t *testing.T) {
	s := newOwedScene(t, owedShape{owner: "n3", seed: "ox", bucket: "Declared", killed: true})
	// n2 owns this document's slot, which waits for nobody: only the declaration is in its way.
	cold := s.idsOwnedBy(t, "n2", 1, "cold")[0]
	if err := s.c.Node("n2").ForgetDeclarationsForTest(proofDB); err != nil {
		t.Fatalf("emptying the declaration cache of n2: %v", err)
	}
	slot := fmt.Sprintf("_buckets slot %d", owedSlot(t, "_buckets", s.bucket))
	named, holdUntil := 0, time.Now().Add(3*harness.P0.StopBound())
	s.c.Await("three stop bounds of refused reads", 60*time.Second, func() bool {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_, err := s.c.Node("n2").Get(ctx, proofDB, s.bucket, cold)
		cancel()
		if err == nil || h3Code(err) == cluster.CodeNotFound {
			t.Fatalf("n2 answered %v for a document of %s while the bucket's declaration waits for %s, want a refusal", err, s.bucket, s.standIn)
		}
		// Reads that find n2's connection to n3 cut are refused too; the ones that count name the hold.
		if errors.Is(err, wire.ErrDeclUnavailable) && strings.Contains(err.Error(), slot) && strings.Contains(err.Error(), "is not yet current") {
			if named++; named == 1 {
				t.Logf("a read through the cold n2: %v", err)
			}
		}
		for _, id := range s.short {
			if err := s.refusal(t, id); h3Code(err) == cluster.CodeNotFound {
				t.Fatalf("%s answered NOT_FOUND for %s while it waits for %s: %v", s.away, id, s.standIn, err)
			}
		}
		return named > 0 && time.Now().After(holdUntil)
	})
	s.l.Fault("restart " + s.standIn)
	s.c.RestartUnsynced(s.standIn)
	began := time.Now()
	s.heal(t)
	s.finish(t)
	if _, err := h3Read(s.l, s.c, "n2", "r-cold", cold, 5*time.Second); !h3DocumentNotFound(err) {
		t.Errorf("n2 answered %v for a document nobody wrote once the declaration is served, want NOT_FOUND", err)
	}
	t.Logf("%s was back and every pair open %s after its restart", s.standIn, time.Since(began).Round(time.Millisecond))
}
