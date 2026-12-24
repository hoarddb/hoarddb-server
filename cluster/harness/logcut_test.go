package harness_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/harness"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
	"github.com/hoarddb/hoarddb-server/cluster/peer"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
	"github.com/hoarddb/hoarddb-server/transport"
)

// The harness tests of the armed log cut of BUG-0829: the ones that need other members, because the
// cut asks every other copy of this node's slots what it holds before it removes anything.

const (
	cutSoloDB     = "solo"
	cutSoloBucket = "notes"
)

// cutLogFiles lists the files of a node's log directory, sorted.
func cutLogFiles(t *testing.T, c *harness.Cluster, id string) []string {
	t.Helper()
	entries, err := os.ReadDir(filepath.Join(c.DataDir(id), "wal"))
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, entry := range entries {
		names = append(names, entry.Name())
	}
	slices.Sort(names)
	return names
}

// cutCreateSolo creates a database that keeps one copy, with one bucket.
func cutCreateSolo(t *testing.T, c *harness.Cluster) {
	t.Helper()
	leader := c.Node(c.AwaitLeader(10 * time.Second))
	if _, err := leader.CreateDatabaseRF(proofCtx(t), cutSoloDB, 1); err != nil {
		t.Fatalf("creating the one-copy database: %v", err)
	}
	c.AwaitConverged(10 * time.Second)
	err := proofRetryTransient(c, func() error {
		_, err := leader.CreateBucket(proofCtx(t), cutSoloDB, cutSoloBucket, wire.Field{Name: "name", Type: "string"})
		return err
	})
	if err != nil {
		t.Fatalf("creating the bucket of the one-copy database: %v", err)
	}
	c.AwaitLeases(30 * time.Second)
}

// cutDatabaseID is the id of a database by name.
func cutDatabaseID(t *testing.T, c *harness.Cluster, id, name string) uint64 {
	t.Helper()
	for _, database := range c.Node(id).State().Databases {
		if database.Name == name {
			return uint64(database.ID)
		}
	}
	t.Fatalf("no database %q in the state of %s", name, id)
	return 0
}

// cutOwnedSolo inserts count documents of the one-copy database whose slots node id owns, through
// that node, so its log grows and no other member is written: a test can keep another member's disk
// failing meanwhile.
func cutOwnedSolo(t *testing.T, c *harness.Cluster, id, prefix string, count int) {
	t.Helper()
	db := cutDatabaseID(t, c, id, cutSoloDB)
	written := 0
	for i := 0; written < count; i++ {
		if i > 200*count {
			t.Fatalf("SCENARIO NOT REACHED: found %d of %d ids of %s in slots %s owns", written, count, cutSoloDB, id)
		}
		candidate := fmt.Sprintf("%s-%d", prefix, i)
		slot, err := wire.PlacementOf(cutSoloDB, cutSoloBucket, candidate)
		if err != nil {
			t.Fatalf("placing %s: %v", candidate, err)
		}
		if owner, known := c.Node(id).OwnerOfSlot(slot, db); !known || owner != id {
			continue
		}
		doc := bson.D{{Key: "_id_", Value: candidate}, {Key: "name", Value: "Ada"}}
		if err := proofRetryTransient(c, func() error {
			_, err := c.Node(id).Insert(proofCtx(t), cutSoloDB, cutSoloBucket, doc)
			return err
		}); err != nil {
			t.Fatalf("inserting %s into %s on its owner %s: %v (background: %v)", candidate, cutSoloDB, id, err, c.BackgroundErrors())
		}
		written++
	}
}

// cutSlotOf is the slot of a document id of the proof bucket.
func cutSlotOf(t *testing.T, id string) uint16 {
	t.Helper()
	slot, err := wire.PlacementOf(proofDB, proofBucket, id)
	if err != nil {
		t.Fatalf("placing %s: %v", id, err)
	}
	return slot
}

// cutPositionOf is node's applied position of the pair of a document id of the proof bucket.
func cutPositionOf(t *testing.T, c *harness.Cluster, node, id string) cluster.Position {
	t.Helper()
	position, err := c.Node(node).PairPosition(proofCtx(t), proofDB, proofBucket, id)
	if err != nil {
		t.Fatalf("reading the position of %s on %s: %v", id, node, err)
	}
	return position
}

// cutAwaitLevel waits until node holds the pair of id at the position reference holds it at.
func cutAwaitLevel(t *testing.T, c *harness.Cluster, node, reference, id string) {
	t.Helper()
	c.Await(node+" catching up on the pair of "+id, 30*time.Second, func() bool {
		want := cutPositionOf(t, c, reference, id)
		return !cutPositionOf(t, c, node, id).Less(want)
	})
}

// cutRequireRefused fails unless the attempt removed nothing, left the log's files as they were and
// gave a refusal that contains every part.
func cutRequireRefused(t *testing.T, c *harness.Cluster, node string, before []string, outcome wire.LogCutOutcome, what string, parts ...string) {
	t.Helper()
	if outcome.Removed != 0 {
		t.Fatalf("removed %d segments %s (refusal %q)", outcome.Removed, what, outcome.Refusal)
	}
	if after := cutLogFiles(t, c, node); !slices.Equal(before, after) {
		t.Fatalf("the log's files changed %s:\nbefore %v\nafter  %v", what, before, after)
	}
	for _, part := range parts {
		if !strings.Contains(outcome.Refusal, part) {
			t.Fatalf("the refusal %s is %q (nothing below: %v), want it to contain %q", what, outcome.Refusal, outcome.NothingBelow, part)
		}
	}
}

// cutRequireRemoved fails unless the attempt removed at least one segment.
func cutRequireRemoved(t *testing.T, outcome wire.LogCutOutcome, what string) {
	t.Helper()
	if outcome.Removed == 0 {
		t.Fatalf("the cut removed nothing %s: refusal %q, nothing below %v, cut at %d, holders %+v", what, outcome.Refusal, outcome.NothingBelow, outcome.CutAt, outcome.Holders)
	}
}

// cutInsertAtOne inserts a document of the proof bucket through node and asks for one copy's
// confirmation only, so the write is acknowledged while its other copy cannot take it.
func cutInsertAtOne(t *testing.T, c *harness.Cluster, node, id string) {
	t.Helper()
	if err := proofRetryTransient(c, func() error {
		_, err := c.Node(node).Insert(proofCtx(t), proofDB, proofBucket, docOf(id, "Ada"), wire.WithConcern(machine.ConcernOne))
		return err
	}); err != nil {
		t.Fatalf("inserting %s through %s at a concern of one copy: %v (background: %v)", id, node, err, c.BackgroundErrors())
	}
}

// TestACutRefusesWhileACopyIsBehind is T-H1, the walk of the armed cut: a node cuts its log only
// when every other copy of each of its slots answers ready, at or above the position this node
// sampled, for the slots it owns and for the ones it only holds a copy of.
func TestACutRefusesWhileACopyIsBehind(t *testing.T) {
	// (a) A slot this node owns: its copy missed the slot's last write, which the owner acknowledged
	// at a concern of one copy while the copy's disk refused the record.
	t.Run("an owned slot whose copy is behind", func(t *testing.T) {
		c := proofSetup(t, harness.Options{})
		cutCreateSolo(t, c)
		ids := c.IDs()
		owner, copyNode := ids[0], ids[1]
		c.SmallLogSegments(owner, 1024)
		id := proofIDsOwnedBy(t, c, owner, copyNode, "behind", 1)[0]
		slot := cutSlotOf(t, id)
		cutOwnedSolo(t, c, owner, "before", 80)
		c.FailDisk(copyNode, true)
		cutInsertAtOne(t, c, owner, id)
		cutOwnedSolo(t, c, owner, "after", 80)
		ours, theirs := cutPositionOf(t, c, owner, id), cutPositionOf(t, c, copyNode, id)
		if !theirs.Less(ours) {
			t.Fatalf("SCENARIO NOT REACHED: the copy %s holds slot %d at %s and the owner %s at %s: the copy is not behind", copyNode, slot, theirs, owner, ours)
		}
		before := cutLogFiles(t, c, owner)

		outcome := c.AttemptLogCut(owner)
		cutRequireRefused(t, c, owner, before, outcome, fmt.Sprintf("with %s behind on slot %d", copyNode, slot),
			fmt.Sprintf("log cut: not run. Node %s holds slot %d of database app at position %s and this node at %s.", copyNode, slot, theirs, ours),
			fmt.Sprintf("It runs by itself when %s has caught up; 'status seeding' on %s shows it.", copyNode, copyNode))

		c.FailDisk(copyNode, false)
		cutAwaitLevel(t, c, copyNode, owner, id)
		cutRequireRemoved(t, c.AttemptLogCut(owner), "after the copy caught up")
	})

	// (b) A slot this node only holds a copy of: the far copy missed a write the owner and this node
	// hold. A walk that asked only about the slots this node owns would pass it.
	t.Run("a slot this node only copies, whose other copy is behind", func(t *testing.T) {
		c := cutSetup(t, harness.Options{}, 3)
		near := c.IDs()[0]
		c.SmallLogSegments(near, 1024)
		id, owner, far := "", "", ""
		for i := 0; id == ""; i++ {
			if i > 2000 {
				t.Fatal("SCENARIO NOT REACHED: no id placed in a slot another node owns")
			}
			candidate := fmt.Sprintf("far-%d", i)
			o, copies, err := c.Node(near).Owner(proofCtx(t), proofDB, proofBucket, candidate)
			if err != nil {
				t.Fatalf("placing %s: %v", candidate, err)
			}
			if o != near && len(copies) == 3 {
				id, owner = candidate, o
				for _, member := range copies {
					if member != near && member != owner {
						far = member
					}
				}
			}
		}
		slot := cutSlotOf(t, id)
		cutOwnedSolo(t, c, near, "before", 80)
		c.FailDisk(far, true)
		var inserted wire.Inserted
		if err := proofRetryTransient(c, func() error {
			var err error
			inserted, err = c.Node(owner).Insert(proofCtx(t), proofDB, proofBucket, docOf(id, "Ada"))
			return err
		}); err != nil {
			t.Fatalf("inserting %s through its owner %s: %v (background: %v)", id, owner, err, c.BackgroundErrors())
		}
		if inserted.CopiesConfirmed != 2 {
			t.Fatalf("SCENARIO NOT REACHED: the write was confirmed by %d copies, want 2 (the owner and this node)", inserted.CopiesConfirmed)
		}
		cutAwaitLevel(t, c, near, owner, id)
		cutOwnedSolo(t, c, near, "after", 80)
		ours, theirs := cutPositionOf(t, c, near, id), cutPositionOf(t, c, far, id)
		if !theirs.Less(ours) {
			t.Fatalf("SCENARIO NOT REACHED: the far copy %s holds slot %d at %s and this node at %s: it is not behind", far, slot, theirs, ours)
		}
		before := cutLogFiles(t, c, near)

		outcome := c.AttemptLogCut(near)
		cutRequireRefused(t, c, near, before, outcome, fmt.Sprintf("with %s behind on slot %d, which %s owns", far, slot, owner),
			fmt.Sprintf("log cut: not run. Node %s holds slot %d of database app at position %s and this node at %s.", far, slot, theirs, ours))

		c.FailDisk(far, false)
		cutAwaitLevel(t, c, far, near, id)
		cutRequireRemoved(t, c.AttemptLogCut(near), "after the far copy caught up")
	})

	// (c) A copy within its lag passes: the owner writes the slot again after the sample, so its
	// position now is above the one it sampled, and the copy holds the sampled one. The walk compares
	// with the sampled position, or it would refuse every busy slot for ever.
	t.Run("a copy at the sampled position passes while the owner writes on", func(t *testing.T) {
		c := proofSetup(t, harness.Options{})
		cutCreateSolo(t, c)
		ids := c.IDs()
		owner, copyNode := ids[0], ids[1]
		c.SmallLogSegments(owner, 1024)
		id := proofIDsOwnedBy(t, c, owner, copyNode, "lag", 1)[0]
		cutOwnedSolo(t, c, owner, "before", 80)
		proofInsert(t, c, owner, id, "Ada")
		cutAwaitLevel(t, c, copyNode, owner, id)
		cutOwnedSolo(t, c, owner, "after", 80)
		sampled := cutPositionOf(t, c, owner, id)

		wroteOn := false
		restore := wire.SetLogCutHookForTest(func(node, stage string) {
			if node != owner || stage != "sampled" || wroteOn {
				return
			}
			wroteOn = true
			c.FailDisk(copyNode, true)
			if err := proofRetryTransient(c, func() error {
				_, err := c.Node(owner).Upsert(proofCtx(t), proofDB, proofBucket, docOf(id, "Grace"), wire.WithConcern(machine.ConcernOne))
				return err
			}); err != nil {
				t.Errorf("writing %s again after the sample: %v", id, err)
			}
		})
		defer restore()
		outcome := c.AttemptLogCut(owner)
		restore()
		now, theirs := cutPositionOf(t, c, owner, id), cutPositionOf(t, c, copyNode, id)
		if !wroteOn || !sampled.Less(now) || theirs != sampled {
			t.Fatalf("SCENARIO NOT REACHED: wrote after the sample %v; the owner sampled %s and holds %s now, the copy holds %s", wroteOn, sampled, now, theirs)
		}
		cutRequireRemoved(t, outcome, fmt.Sprintf("with the copy at the sampled position %s and the owner at %s", sampled, now))
	})
}

// cutSetup is proofSetup with the proof database at replication factor rf, and the one-copy database.
func cutSetup(t *testing.T, opts harness.Options, rf int) *harness.Cluster {
	t.Helper()
	c := harness.NewCluster(t, 3, opts)
	leader := c.Node(c.AwaitLeader(10 * time.Second))
	if _, err := leader.CreateDatabaseRF(proofCtx(t), proofDB, rf); err != nil {
		t.Fatalf("creating the database that keeps %d copies: %v", rf, err)
	}
	c.AwaitConverged(10 * time.Second)
	if err := proofCreateBucket(t, c, leader); err != nil {
		t.Fatalf("creating the bucket: %v", err)
	}
	c.AwaitLeases(30 * time.Second)
	cutCreateSolo(t, c)
	return c
}

// cutMemberDown is the sentence of a cut that found member committed down.
func cutMemberDown(member string) string {
	return fmt.Sprintf("log cut: not run. Node %s is down, so it cannot be asked whether it holds what this node's log would lose. It runs by itself when %s is back. "+
		"If %s will not come back, take it out with 'remove-node %s'", member, member, member, member)
}

// cutAwaitRemoved attempts the cut until one attempt removes a segment, and fails when none does within
// a minute. Every attempt before it must have removed nothing. It is for the steps whose condition
// lifts through several members' own work (a restart's replays, a reseed, a lane's backoff), where the
// walk itself is the only reader of "every copy is ready and level".
func cutAwaitRemoved(t *testing.T, c *harness.Cluster, node, what string) wire.LogCutOutcome {
	t.Helper()
	var outcome wire.LogCutOutcome
	c.Await("the cut to run "+what, time.Minute, func() bool {
		outcome = c.AttemptLogCut(node)
		if outcome.Removed == 0 {
			t.Logf("not yet %s: %s (nothing below: %v)", what, outcome.Refusal, outcome.NothingBelow)
		}
		return outcome.Removed > 0
	})
	return outcome
}

// cutReturnOptions lets a member that was committed down ask for itself back after its restart.
func cutReturnOptions() harness.Options {
	return harness.Options{FastDetection: true, JoinerActivation: true, WCTimeout: 5 * time.Second}
}

// TestACutWaitsWhileAMemberIsDown: a member committed down is in the copy sets and cannot be asked,
// so no cut runs past it, whether it is found before the sample or by the walk.
func TestACutWaitsWhileAMemberIsDown(t *testing.T) {
	setup := func(t *testing.T) (c *harness.Cluster, node, victim string) {
		c = proofSetup(t, cutReturnOptions())
		cutCreateSolo(t, c)
		ids := c.IDs()
		node, victim = ids[0], ids[1]
		c.SmallLogSegments(node, 1024)
		cutOwnedSolo(t, c, node, "before", 80)
		// A written slot of the replicated database whose other copy is the member that goes down.
		proofInsert(t, c, node, proofIDsOwnedBy(t, c, node, victim, "down", 1)[0], "Ada")
		cutOwnedSolo(t, c, node, "after", 80)
		return c, node, victim
	}

	t.Run("down before the attempt", func(t *testing.T) {
		c, node, victim := setup(t)
		before := cutLogFiles(t, c, node)
		c.Kill(victim)
		h3AwaitMember(t, c, node, victim, cluster.MemberDown, 30*time.Second)
		var outcome wire.LogCutOutcome
		c.Await("this node to have applied the epoch that put "+victim+" down", 30*time.Second, func() bool {
			outcome = c.AttemptLogCut(node)
			if outcome.Removed != 0 {
				t.Fatalf("removed %d segments with %s down", outcome.Removed, victim)
			}
			return !strings.Contains(outcome.Refusal, "has not finished applying cluster epoch")
		})
		cutRequireRefused(t, c, node, before, outcome, "with "+victim+" down", cutMemberDown(victim), "'replace-node "+victim+" --with ", "'nodes' lists the members.")

		c.Restart(victim)
		h3AwaitMember(t, c, node, victim, cluster.MemberActive, quorumFailoverBudget)
		cutAwaitRemoved(t, c, node, "after "+victim+" came back")
	})

	t.Run("committed down after the sample", func(t *testing.T) {
		c, node, victim := setup(t)
		before := cutLogFiles(t, c, node)
		var stages []string
		restore := wire.SetLogCutHookForTest(func(id, stage string) {
			if id != node {
				return
			}
			stages = append(stages, stage)
			if stage == "sampled" {
				c.Kill(victim)
				h3AwaitMember(t, c, node, victim, cluster.MemberDown, 30*time.Second)
			}
		})
		defer restore()
		outcome := c.AttemptLogCut(node)
		restore()
		if !slices.Contains(stages, "sampled") {
			t.Fatalf("SCENARIO NOT REACHED: the attempt never reached its sample (stages %v): %s", stages, outcome.Refusal)
		}
		cutRequireRefused(t, c, node, before, outcome, "with "+victim+" committed down after the sample", cutMemberDown(victim))
		// The walk must be what refused: the check before the first removal would say the same sentence
		// two stages later, after a store sync that had no reason to run.
		if slices.Contains(stages, "walked") {
			t.Fatalf("the walk passed a member committed down (stages %v): the refusal came from the check before the first removal", stages)
		}
	})
}

// cutAnswerLink rewrites the answers of the cut's walk, for the states a copy answers that a harness
// cluster reaches only through a restart with a rolled-back store or a member returning to a copy
// set. It stands for the member's answer, not for the member.
type cutAnswerLink struct {
	wire.CutWalkLink
	state *atomic.Uint32 // the state to answer for every slot, 0xFF for the member's own answer
	calls *atomic.Int32
	lanes *sync.Map // peer.Lane -> true
	delay *atomic.Int64
}

func (l cutAnswerLink) QueryPositionsOn(ctx context.Context, target string, lane peer.Lane, db uint64, slots []uint16) ([]wire.PositionBatchEntry, error) {
	l.calls.Add(1)
	l.lanes.Store(lane, true)
	if wait := time.Duration(l.delay.Load()); wait > 0 {
		timer := time.NewTimer(wait)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-timer.C:
		}
	}
	entries, err := l.CutWalkLink.QueryPositionsOn(ctx, target, lane, db, slots)
	if state := l.state.Load(); err == nil && state != 0xFF {
		for i := range entries {
			entries[i].State = uint8(state)
		}
	}
	return entries, err
}

// cutWalkProbe is what a test reads of one node's walk: its calls, their lanes, and the knobs of cutAnswerLink.
type cutWalkProbe struct {
	node  string
	state atomic.Uint32
	calls atomic.Int32
	lanes sync.Map
	delay atomic.Int64
}

// wrap is Options.CutWalk for the probed node.
func (p *cutWalkProbe) wrap(id string, link wire.CutWalkLink) wire.CutWalkLink {
	if id != p.node {
		return link
	}
	return cutAnswerLink{CutWalkLink: link, state: &p.state, calls: &p.calls, lanes: &p.lanes, delay: &p.delay}
}

func newCutWalkProbe(node string) *cutWalkProbe {
	probe := &cutWalkProbe{node: node}
	probe.state.Store(0xFF)
	return probe
}

// usedLanes lists the lanes the walk asked on.
func (p *cutWalkProbe) usedLanes() []peer.Lane {
	var lanes []peer.Lane
	p.lanes.Range(func(lane, _ any) bool {
		lanes = append(lanes, lane.(peer.Lane))
		return true
	})
	slices.Sort(lanes)
	return lanes
}

// TestACutRefusesUnlessEveryCopyAnswersReady: an answer that is not "ready" refuses the cut, whatever
// it is, and so does no answer at all. A copy that reports itself retired or replaying may be a ready
// copy that is behind, so none of them is passed over.
func TestACutRefusesUnlessEveryCopyAnswersReady(t *testing.T) {
	setup := func(t *testing.T, opts harness.Options) (c *harness.Cluster, owner, copyNode, id string) {
		c = proofSetup(t, opts)
		cutCreateSolo(t, c)
		ids := c.IDs()
		owner, copyNode = ids[0], ids[1]
		c.SmallLogSegments(owner, 1024)
		id = proofIDsOwnedBy(t, c, owner, copyNode, "ready", 1)[0]
		cutOwnedSolo(t, c, owner, "before", 80)
		proofInsert(t, c, owner, id, "Ada")
		cutAwaitLevel(t, c, copyNode, owner, id)
		cutOwnedSolo(t, c, owner, "after", 80)
		return c, owner, copyNode, id
	}

	t.Run("a copy that is seeding", func(t *testing.T) {
		c, owner, copyNode, id := setup(t, harness.Options{})
		slot, db := cutSlotOf(t, id), cutDatabaseID(t, c, owner, proofDB)
		// The copy's pair goes back to seeding and its pull cannot reach the owner, so it stays there
		// and the owner serves no seed (an open seed is a refusal of its own).
		c.DropChannel(copyNode, owner, transport.ChannelSeed, 1<<20)
		c.Await("the copy's record of the slot to be seeding", 30*time.Second, func() bool {
			if c.Node(copyNode).SlotRecordState(slot, db) == machine.SlotReady {
				_ = c.Node(copyNode).ReseedPair(slot, db) // a refused ask is asked again at the next poll
			}
			return c.Node(copyNode).SlotRecordState(slot, db) == machine.SlotSeeding
		})
		before := cutLogFiles(t, c, owner)
		outcome := c.AttemptLogCut(owner)
		cutRequireRefused(t, c, owner, before, outcome, fmt.Sprintf("while %s answered seeding", copyNode),
			fmt.Sprintf("log cut: not run. Node %s did not give a ready position for slot %d of database app (it answered: seeding).", copyNode, slot),
			fmt.Sprintf("'status seeding' on %s shows it.", copyNode))

		c.DropChannel(copyNode, owner, transport.ChannelSeed, 0)
		c.Await("the copy's record of the slot to be ready again", time.Minute, func() bool {
			return c.Node(copyNode).SlotRecordState(slot, db) == machine.SlotReady
		})
		cutAwaitRemoved(t, c, owner, "after the copy was seeded again")
	})

	t.Run("a copy whose answers are lost", func(t *testing.T) {
		c, owner, copyNode, _ := setup(t, harness.Options{})
		const message, attempt = 300 * time.Millisecond, 10 * time.Second
		c.Node(owner).SetLogCutWalkBoundsForTest(message, attempt)
		c.DropReplies(owner, copyNode, transport.ChannelData, true)
		before := cutLogFiles(t, c, owner)
		started := time.Now()
		outcome := c.AttemptLogCut(owner)
		took := time.Since(started)
		cutRequireRefused(t, c, owner, before, outcome, fmt.Sprintf("while the answers of %s were lost", copyNode),
			fmt.Sprintf("log cut: not run. Node %s did not answer for the slots of database app it holds copies of (", copyNode),
			fmt.Sprintf("It runs by itself when %s answers; 'nodes' shows whether %s is up.", copyNode, copyNode))
		if took >= attempt {
			t.Fatalf("the refusal took %s: a question that is not answered ends at its own deadline of %s, not at the walk's %s", took.Round(time.Millisecond), message, attempt)
		}

		c.DropReplies(owner, copyNode, transport.ChannelData, false)
		cutAwaitRemoved(t, c, owner, "after the copy's answers arrived again")
	})

	// What a copy answers while its boot replay is deferred, and what a member answers that came back
	// into a copy set and waits at its gate. The answers are put in the copy's mouth (cutAnswerLink).
	// This harness reaches none of them for real in a state where it decides anything (BUG-0829): retiring is
	// answered only out of the copy set the walk asks; retired needs the new owner's own hold open, and the
	// slot's other copy is its previous owner (the ranking keeps the members' order), so that copy either
	// hands the slot over (its handover rule refuses before the walk) or, after a later epoch ended its hold,
	// keeps retired records whose gate waits on the same new owner (rule 5 refuses); and a copy restarted on
	// a store older than its log, cut off from every member, replayed its records at once in every layout
	// tried instead of deferring them. [BREAK: accept PositionStateRetired as ready in walkDatabase] turns
	// the retired arm here red.
	for _, answer := range []struct {
		name  string
		state uint8
		word  string
	}{
		{"a copy that answers replaying", wire.PositionBatchReplaying, "replaying its log after a restart"},
		{"a copy that answers retired", wire.PositionStateRetired, "retired"},
		{"a copy that answers retiring", wire.PositionStateRetiring, "retiring"},
	} {
		t.Run(answer.name, func(t *testing.T) {
			var probe *cutWalkProbe
			c, owner, _, _ := setup(t, harness.Options{CutWalk: func(id string, link wire.CutWalkLink) wire.CutWalkLink {
				if probe == nil {
					probe = newCutWalkProbe(id) // the first node opened is the owner of setup
				}
				return probe.wrap(id, link)
			}})
			if probe.node != owner {
				t.Fatalf("SCENARIO NOT REACHED: the probe is on %s and the cut runs on %s", probe.node, owner)
			}
			probe.state.Store(uint32(answer.state))
			before := cutLogFiles(t, c, owner)
			outcome := c.AttemptLogCut(owner)
			cutRequireRefused(t, c, owner, before, outcome, "while a copy answered "+answer.word,
				"did not give a ready position for slot ", " of database app (it answered: "+answer.word+").")
			probe.state.Store(0xFF)
			cutRequireRemoved(t, c.AttemptLogCut(owner), "once the copy answered ready")
		})
	}
}

// cutStatusLine reads ring/CUT_LOG_STATUS of a node, "" while it does not exist.
func cutStatusLine(t *testing.T, c *harness.Cluster, id string) string {
	t.Helper()
	line, err := os.ReadFile(filepath.Join(c.DataDir(id), "CUT_LOG_STATUS"))
	if err != nil && !os.IsNotExist(err) {
		t.Fatalf("reading the status file of %s: %v", id, err)
	}
	return string(line)
}

// TestTheWalkStopsAtTheFirstRefusalAndIsBoundedInTotal: a walk over many databases ends at the first
// answer that refuses, asks on its own lane and never on the replication lane, and has one deadline for
// all its questions, so members that answer slowly cost an attempt that bound and not the bound of one
// question times their number.
func TestTheWalkStopsAtTheFirstRefusalAndIsBoundedInTotal(t *testing.T) {
	const databases = 20
	var probe *cutWalkProbe
	c := proofSetup(t, harness.Options{RetentionCheck: 100 * time.Millisecond, CutWalk: func(id string, link wire.CutWalkLink) wire.CutWalkLink {
		if probe == nil {
			probe = newCutWalkProbe(id)
		}
		return probe.wrap(id, link)
	}})
	cutCreateSolo(t, c)
	ids := c.IDs()
	node, second := ids[0], ids[1]
	if probe.node != node {
		t.Fatalf("SCENARIO NOT REACHED: the probe is on %s and the cut runs on %s", probe.node, node)
	}
	c.SmallLogSegments(node, 1024)
	leader := c.Node(c.AwaitLeader(10 * time.Second))
	for i := range databases {
		name := fmt.Sprintf("wide%02d", i)
		if _, err := leader.CreateDatabaseRF(proofCtx(t), name, 2); err != nil {
			t.Fatalf("creating %s: %v", name, err)
		}
		c.AwaitConverged(10 * time.Second)
		if err := proofRetryTransient(c, func() error {
			_, err := leader.CreateBucket(proofCtx(t), name, proofBucket, wire.Field{Name: "name", Type: "string"})
			return err
		}); err != nil {
			t.Fatalf("creating the bucket of %s: %v", name, err)
		}
		// One written slot of the database that this node owns, so the walk has a question about it.
		written := false
		for try := 0; !written; try++ {
			if try > 2000 {
				t.Fatalf("SCENARIO NOT REACHED: no id of %s placed in a slot %s owns", name, node)
			}
			id := fmt.Sprintf("w-%d", try)
			if owner, _, err := c.Node(node).Owner(proofCtx(t), name, proofBucket, id); err != nil || owner != node {
				continue
			}
			if err := proofRetryTransient(c, func() error {
				_, err := c.Node(node).Insert(proofCtx(t), name, proofBucket, docOf(id, "Ada"))
				return err
			}); err != nil {
				t.Fatalf("inserting %s into %s: %v (background: %v)", id, name, err, c.BackgroundErrors())
			}
			written = true
		}
	}
	c.AwaitLeases(30 * time.Second)
	cutOwnedSolo(t, c, node, "before", 80)
	behind := proofIDsOwnedBy(t, c, node, second, "first", 1)[0]
	c.FailDisk(second, true)
	cutInsertAtOne(t, c, node, behind)
	cutOwnedSolo(t, c, node, "after", 80)
	before := cutLogFiles(t, c, node)

	// The first member asked, about the first database, answers behind: one question and no more.
	outcome := c.AttemptLogCut(node)
	cutRequireRefused(t, c, node, before, outcome, "with "+second+" behind",
		fmt.Sprintf("log cut: not run. Node %s holds slot %d of database app at position ", second, cutSlotOf(t, behind)))
	if calls := probe.calls.Load(); calls != 1 {
		t.Fatalf("the walk made %d calls after the first refusal, want 1", calls)
	}
	if lanes := probe.usedLanes(); !slices.Equal(lanes, []peer.Lane{peer.LaneLogCut}) {
		t.Fatalf("the walk asked on lanes %v, want only the cut's own lane %v", lanes, peer.LaneLogCut)
	}
	c.FailDisk(second, false)
	cutAwaitLevel(t, c, second, node, behind)

	// Every member answers, slowly: the walk ends at its own deadline, long before the last question.
	const slow, attempt = 100 * time.Millisecond, time.Second
	c.Node(node).SetLogCutWalkBoundsForTest(2*time.Second, attempt)
	probe.delay.Store(int64(slow))
	probe.calls.Store(0)
	started := time.Now()
	outcome = c.AttemptLogCut(node)
	took := time.Since(started)
	cutRequireRefused(t, c, node, before, outcome, "with every answer "+slow.String()+" late",
		"log cut: not run. The other copies were not all asked within 1 s; the last question went to node ", "It is tried again at the next retention tick; 'nodes' shows whether ")
	if calls := probe.calls.Load(); calls >= databases {
		t.Fatalf("the walk made %d calls before it gave up, want fewer than the %d databases: it has no deadline of its own", calls, databases)
	}
	if took > 3*attempt {
		t.Fatalf("the attempt took %s, want about the walk's bound of %s", took.Round(time.Millisecond), attempt)
	}

	// Armed: the retention tick starts the same attempt, the status file says why it waits, and once
	// the members answer in time the cut runs and disarms itself.
	sentinel := filepath.Join(c.DataDir(node), "CUT_LOG_ONCE")
	if err := os.WriteFile(sentinel, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	c.Await("the status file to say the walk ran out of time", 30*time.Second, func() bool {
		return strings.Contains(cutStatusLine(t, c, node), "waiting: log cut: not run. The other copies were not all asked within 1 s")
	})
	if after := cutLogFiles(t, c, node); !slices.Equal(before, after) {
		t.Fatalf("the log's files changed while the armed cut waited:\nbefore %v\nafter  %v", before, after)
	}
	probe.delay.Store(0)
	c.Await("the armed cut to run and remove its sentinel", 30*time.Second, func() bool {
		_, err := os.Stat(sentinel)
		return os.IsNotExist(err) && strings.Contains(cutStatusLine(t, c, node), " done: log cut: removed ")
	})
	if after := cutLogFiles(t, c, node); len(after) >= len(before) {
		t.Fatalf("the armed cut said done and the log holds %d files, %d before", len(after), len(before))
	}
	if lanes := probe.usedLanes(); !slices.Equal(lanes, []peer.Lane{peer.LaneLogCut}) {
		t.Fatalf("the walk asked on lanes %v, want only the cut's own lane %v", lanes, peer.LaneLogCut)
	}
	t.Logf("the passing walk: %s", cutStatusLine(t, c, node))
}

// TestAMemberCommittedDownAfterTheWalkStopsTheCut is the member arm of T-C16: the walk asked every
// copy and all were level, and before the first removal a member is committed down. The check before
// the first removal reads the members again and removes nothing: a member that went down since it
// answered may be the one whose answer the next owner will need this node's log for.
// [BREAK: drop the member read of the checks before the first removal]
func TestAMemberCommittedDownAfterTheWalkStopsTheCut(t *testing.T) {
	c := proofSetup(t, cutReturnOptions())
	cutCreateSolo(t, c)
	ids := c.IDs()
	node, victim := ids[0], ids[1]
	c.SmallLogSegments(node, 1024)
	cutOwnedSolo(t, c, node, "before", 80)
	proofInsert(t, c, node, proofIDsOwnedBy(t, c, node, victim, "down", 1)[0], "Ada")
	cutOwnedSolo(t, c, node, "after", 80)
	before := cutLogFiles(t, c, node)

	var stages []string
	restore := wire.SetLogCutHookForTest(func(id, stage string) {
		if id != node {
			return
		}
		stages = append(stages, stage)
		if stage == "walked" {
			c.Kill(victim)
			h3AwaitMember(t, c, node, victim, cluster.MemberDown, 30*time.Second)
			// The state that shows the member down can be ahead of the handoff's feed of its epoch by
			// a moment, and the cheap refusals answer "has not finished applying" until then, before
			// the member-down refusal is the one answered: wait until the answer has settled.
			cutAwaitSettledRefusal(t, c, node)
		}
	})
	defer restore()
	outcome := c.AttemptLogCut(node)
	restore()
	if !slices.Contains(stages, "walked") {
		t.Fatalf("SCENARIO NOT REACHED: the walk did not pass (stages %v): %s", stages, outcome.Refusal)
	}
	cutRequireRefused(t, c, node, before, outcome, "with "+victim+" committed down after the walk", cutMemberDown(victim))
}

// TestTheCheapRefusalsAskNoCopy is the network half of T-C15: while a refusal that is read from memory
// stands, no copy is asked anything. The lock half is in cluster/wire.
// [BREAK: walk before the cheap refusals]
func TestTheCheapRefusalsAskNoCopy(t *testing.T) {
	var probe *cutWalkProbe
	c := proofSetup(t, harness.Options{FastDetection: true, CutWalk: func(id string, link wire.CutWalkLink) wire.CutWalkLink {
		if probe == nil {
			probe = newCutWalkProbe(id)
		}
		return probe.wrap(id, link)
	}})
	cutCreateSolo(t, c)
	ids := c.IDs()
	node, second, third := ids[0], ids[1], ids[2]
	if probe.node != node {
		t.Fatalf("SCENARIO NOT REACHED: the probe is on %s and the cut runs on %s", probe.node, node)
	}
	c.SmallLogSegments(node, 1024)
	cutOwnedSolo(t, c, node, "before", 80)
	owned := proofIDsOwnedBy(t, c, node, second, "owned", 1)[0]
	proofInsert(t, c, node, owned, "Ada")
	// A slot this node holds a copy of, whose owner is the second node: its record here goes back to seeding.
	copied := proofIDsOwnedBy(t, c, second, node, "copied", 1)[0]
	proofInsert(t, c, second, copied, "Ada")
	cutAwaitLevel(t, c, node, second, copied)
	cutOwnedSolo(t, c, node, "after", 80)
	if outcome := c.AttemptLogCut(node); outcome.Refusal != "" || probe.calls.Load() == 0 {
		t.Fatalf("SCENARIO NOT REACHED: with nothing in the way the attempt asked %d questions and said %q", probe.calls.Load(), outcome.Refusal)
	}
	cutOwnedSolo(t, c, node, "more", 80)

	// A slot of this node that is not ready: the fifth cheap refusal.
	slot, db := cutSlotOf(t, copied), cutDatabaseID(t, c, node, proofDB)
	c.DropChannel(node, second, transport.ChannelSeed, 1<<20)
	c.Await("this node's record of the slot to be seeding", 30*time.Second, func() bool {
		if c.Node(node).SlotRecordState(slot, db) == machine.SlotReady {
			_ = c.Node(node).ReseedPair(slot, db) // a refused ask is asked again at the next poll
		}
		return c.Node(node).SlotRecordState(slot, db) == machine.SlotSeeding
	})
	probe.calls.Store(0)
	before := cutLogFiles(t, c, node)
	outcome := c.AttemptLogCut(node)
	cutRequireRefused(t, c, node, before, outcome, "with a slot of its own seeding",
		fmt.Sprintf("log cut: not run. Slot %d of database app is seeding on this node", slot))
	if calls := probe.calls.Load(); calls != 0 {
		t.Fatalf("an attempt stopped by a slot that is not ready asked %d questions of the other copies, want 0", calls)
	}
	c.DropChannel(node, second, transport.ChannelSeed, 0)
	c.Await("this node's record of the slot to be ready again", time.Minute, func() bool {
		return c.Node(node).SlotRecordState(slot, db) == machine.SlotReady
	})

	// A member committed down: the third cheap refusal.
	c.Kill(third)
	h3AwaitMember(t, c, node, third, cluster.MemberDown, 30*time.Second)
	probe.calls.Store(0)
	c.Await("this node to have applied the epoch that put "+third+" down", 30*time.Second, func() bool {
		outcome = c.AttemptLogCut(node)
		return strings.Contains(outcome.Refusal, "is down")
	})
	cutRequireRefused(t, c, node, cutLogFiles(t, c, node), outcome, "with "+third+" down", cutMemberDown(third))
	if calls := probe.calls.Load(); calls != 0 {
		t.Fatalf("the attempts stopped by a member that is down asked %d questions of the other copies, want 0", calls)
	}
}

// TestNoCutHappensBeforeFinalize is T-C9b, the rollback rule of the cut end to end: a cluster formed at
// the version before the cut's, every member upgraded to a build that carries the cut, and one node
// armed. Until 'finalize to 8' is committed a member may still be rolled back to a build that cannot
// open a directory whose log was cut, so the armed node removes nothing and its status file says what
// to run; after the finalize the same sentinel cuts.
// [BREAK: compare the feature with cluster.StateLevel, the build's level, instead of the cluster's version]
func TestNoCutHappensBeforeFinalize(t *testing.T) {
	before := cluster.FeatureLogCut.Level - 1
	old := cluster.StateRange{Min: before, Max: before, Writes: before}
	c := harness.NewCluster(t, 3, harness.Options{NoDetection: true, RetentionCheck: 100 * time.Millisecond,
		StateRanges: map[string]cluster.StateRange{"n1": old, "n2": old, "n3": old}})
	leader := c.Node(c.AwaitLeader(30 * time.Second))
	if _, err := leader.CreateDatabaseRF(proofCtx(t), proofDB, 2); err != nil {
		t.Fatalf("creating the RF=2 database: %v", err)
	}
	c.AwaitConverged(10 * time.Second)
	if err := proofCreateBucket(t, c, leader); err != nil {
		t.Fatalf("creating the bucket: %v", err)
	}
	c.AwaitLeases(30 * time.Second)
	cutCreateSolo(t, c)
	for _, id := range c.IDs() {
		c.Kill(id)
		c.SetStateRange(id, cluster.BuildStateRange())
		c.Restart(id)
		c.AwaitLeader(30 * time.Second)
		c.AwaitConverged(30 * time.Second)
	}
	c.AwaitLeases(30 * time.Second)
	node := c.IDs()[0]
	if got := c.Node(node).State().ClusterVersion; got != before {
		t.Fatalf("SCENARIO NOT REACHED: the cluster runs version %d after every member was upgraded, want %d until it is finalized", got, before)
	}
	c.SmallLogSegments(node, 1024)
	cutOwnedSolo(t, c, node, "load", 160)
	files := cutLogFiles(t, c, node)

	sentinel := filepath.Join(c.DataDir(node), "CUT_LOG_ONCE")
	if err := os.WriteFile(sentinel, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	want := fmt.Sprintf("'finalize to %d'", cluster.FeatureLogCut.Level)
	c.Await("the status file of the armed node", 30*time.Second, func() bool { return cutStatusLine(t, c, node) != "" })
	if line := cutStatusLine(t, c, node); !strings.Contains(line, "waiting: log cut: not run. the log cut (CUT_LOG_ONCE) needs cluster version") || !strings.Contains(line, want) {
		t.Fatalf("the armed node's status before the finalize is %q, want it waiting for %s", line, want)
	}
	if after := cutLogFiles(t, c, node); !slices.Equal(files, after) {
		t.Fatalf("the armed node cut its log before the cluster was finalized:\nbefore %v\nafter  %v", files, after)
	}

	if _, err := c.Node(node).Finalize(proofCtx(t), cluster.FeatureLogCut.Level); err != nil {
		t.Fatalf("finalize to %d: %v", cluster.FeatureLogCut.Level, err)
	}
	c.Await("the armed cut to run after the finalize", time.Minute, func() bool {
		_, err := os.Stat(sentinel)
		return os.IsNotExist(err) && strings.Contains(cutStatusLine(t, c, node), " done: log cut: removed ")
	})
	if after := cutLogFiles(t, c, node); len(after) >= len(files) {
		t.Fatalf("the cut said done after the finalize and the log holds %d files, %d before", len(after), len(files))
	}
}

// cutAdvanceFault fails the advance of one pair, on whichever node makes it, after the pair's record
// was appended to that node's log and before the step commits: the record is in the log and not in
// the store. It lets the first pass advances of the pair through after it is armed, so a test can
// let the owner apply a write and fail it on the copy.
type cutAdvanceFault struct {
	armed  atomic.Bool
	slot   atomic.Uint32
	db     atomic.Uint64
	pass   atomic.Int32
	failed atomic.Int32
}

// cutInstallAdvanceFault installs the fault. Call it before the cluster is made: the nodes read the
// seam with no lock, and the cleanup that restores it must run after the cluster's own.
func cutInstallAdvanceFault(t *testing.T) *cutAdvanceFault {
	t.Helper()
	fault := &cutAdvanceFault{}
	restore := wire.SetAdvanceFaultForTest(func(slot uint16, db uint64) error {
		if !fault.armed.Load() || uint32(slot) != fault.slot.Load() || db != fault.db.Load() {
			return nil
		}
		if fault.pass.Add(-1) >= 0 {
			return nil
		}
		fault.failed.Add(1)
		return errors.New("harness: injected fault: the step failed after its record was appended")
	})
	t.Cleanup(restore)
	return fault
}

// arm fails every advance of the pair from now on, after the first pass of them.
func (f *cutAdvanceFault) arm(slot uint16, db uint64, pass int32) {
	f.slot.Store(uint32(slot))
	f.db.Store(db)
	f.pass.Store(pass)
	f.failed.Store(0)
	f.armed.Store(true)
}

func (f *cutAdvanceFault) disarm() { f.armed.Store(false) }

// cutRequireHeldBy fails unless the attempt's cut point is held by the pair, which is to say the cut
// point is the log sequence of the pair's last applied record and every record of the pair after it,
// applied or not, was kept.
func cutRequireHeldBy(t *testing.T, outcome wire.LogCutOutcome, slot uint16, db uint64, what string) {
	t.Helper()
	for _, holder := range outcome.Holders {
		if holder.Term == wire.TermPair && holder.Slot == slot && holder.DB == db && holder.At == outcome.CutAt {
			return
		}
	}
	t.Fatalf("removed the segment of an unapplied record: %s, the attempt cut at log sequence %d held by %+v (removed %d, refusal %q), want it held by slot %d of database %d",
		what, outcome.CutAt, outcome.Holders, outcome.Removed, outcome.Refusal, slot, db)
}

// TestAnArmedCutKeepsARecordTheCopyHasNotApplied is the armed leg of T-C3: on a copy, a replicated
// record is appended and its apply fails, which fences the pair and does not raise its appended
// position. The copy's cut asks the owner, who is ahead and answers level, so only the fence flag,
// the first condition of the quiet rule, keeps the record in the copy's log.
// [BREAK: drop condition 1 of the quiet rule]
func TestAnArmedCutKeepsARecordTheCopyHasNotApplied(t *testing.T) {
	fault := cutInstallAdvanceFault(t)
	c := proofSetup(t, harness.Options{})
	cutCreateSolo(t, c)
	ids := c.IDs()
	owner, copyNode := ids[1], ids[0]
	c.SmallLogSegments(copyNode, 1024)
	id := proofIDsOwnedBy(t, c, owner, copyNode, "fenced", 1)[0]
	slot, db := cutSlotOf(t, id), cutDatabaseID(t, c, copyNode, proofDB)
	cutOwnedSolo(t, c, copyNode, "before", 80)
	proofInsert(t, c, owner, id, "Ada")
	cutAwaitLevel(t, c, copyNode, owner, id)
	applied := cutPositionOf(t, c, copyNode, id)

	// The owner writes while the copy's disk refuses the record, so the owner's step is done before the
	// fault is armed and the only step left to fail is the copy's. A count of steps would not tell the two
	// apart: the owner ships a record as soon as it is in its log, before its own step commits.
	c.FailDisk(copyNode, true)
	if err := proofRetryTransient(c, func() error {
		_, err := c.Node(owner).Upsert(proofCtx(t), proofDB, proofBucket, docOf(id, "Grace"), wire.WithConcern(machine.ConcernOne))
		return err
	}); err != nil {
		t.Fatalf("writing %s again through its owner: %v", id, err)
	}
	fault.arm(slot, db, 0)
	c.FailDisk(copyNode, false)
	c.Await("the copy to have appended the record and failed its apply", time.Minute, func() bool { return fault.failed.Load() > 0 })
	cutOwnedSolo(t, c, copyNode, "after", 80)
	if now, ahead := cutPositionOf(t, c, copyNode, id), cutPositionOf(t, c, owner, id); now != applied || !now.Less(ahead) {
		t.Fatalf("SCENARIO NOT REACHED: the copy holds the pair at %s (%s before the failed apply) and the owner at %s", now, applied, ahead)
	}

	outcome := c.AttemptLogCut(copyNode)
	cutRequireHeldBy(t, outcome, slot, db, "on the copy "+copyNode+" after a failed apply")

	// The copy restarts and applies the record it kept, from its own log or from the owner.
	fault.disarm()
	c.Kill(copyNode)
	c.Restart(copyNode)
	cutAwaitLevel(t, c, copyNode, owner, id)
}

// TestAnArmedCutKeepsAStrandedRecord is the armed leg of T-C3b: on the owner a write's step fails after
// its record was appended (the shape of BUG-0837), which leaves the pair unfenced with its appended
// position above its applied one. Every copy is level with the owner's applied position, so the walk
// passes and only the second condition of the quiet rule keeps the record in the owner's log.
// [BREAK: drop condition 2 of the quiet rule]
func TestAnArmedCutKeepsAStrandedRecord(t *testing.T) {
	fault := cutInstallAdvanceFault(t)
	c := proofSetup(t, harness.Options{})
	cutCreateSolo(t, c)
	ids := c.IDs()
	owner, copyNode := ids[0], ids[1]
	c.SmallLogSegments(owner, 1024)
	id := proofIDsOwnedBy(t, c, owner, copyNode, "stranded", 1)[0]
	slot, db := cutSlotOf(t, id), cutDatabaseID(t, c, owner, proofDB)
	cutOwnedSolo(t, c, owner, "before", 80)
	proofInsert(t, c, owner, id, "Ada")
	cutAwaitLevel(t, c, copyNode, owner, id)
	applied := cutPositionOf(t, c, owner, id)

	fault.arm(slot, db, 0)
	if _, err := c.Node(owner).Upsert(proofCtx(t), proofDB, proofBucket, docOf(id, "Grace")); err == nil {
		t.Fatal("SCENARIO NOT REACHED: the write succeeded although its step was failed after the append")
	}
	if fault.failed.Load() == 0 {
		t.Fatal("SCENARIO NOT REACHED: the owner's step was not failed after its append")
	}
	cutOwnedSolo(t, c, owner, "after", 80)
	if now := cutPositionOf(t, c, owner, id); now != applied {
		t.Fatalf("SCENARIO NOT REACHED: the owner holds the pair at %s, %s before the failed write", now, applied)
	}

	outcome := c.AttemptLogCut(owner)
	cutRequireHeldBy(t, outcome, slot, db, "on the owner "+owner+" after a write whose step failed")
}

// TestACutRefusesWhileACopyWithHistoryMissedTheLastWrite pins rule 4 of the walk on the sequence, not only
// on the epoch: the slot has a record on both nodes, then the copy misses one more write of the same epoch.
// [BREAK: compare the epochs of the two positions only]
func TestACutRefusesWhileACopyWithHistoryMissedTheLastWrite(t *testing.T) {
	c := proofSetup(t, harness.Options{})
	cutCreateSolo(t, c)
	ids := c.IDs()
	owner, copyNode := ids[0], ids[1]
	c.SmallLogSegments(owner, 1024)
	id := proofIDsOwnedBy(t, c, owner, copyNode, "history", 1)[0]
	slot := cutSlotOf(t, id)
	cutOwnedSolo(t, c, owner, "before", 80)
	proofInsert(t, c, owner, id, "Ada")
	cutAwaitLevel(t, c, copyNode, owner, id)
	c.FailDisk(copyNode, true)
	if err := proofRetryTransient(c, func() error {
		_, err := c.Node(owner).Upsert(proofCtx(t), proofDB, proofBucket, docOf(id, "Grace"), wire.WithConcern(machine.ConcernOne))
		return err
	}); err != nil {
		t.Fatalf("writing %s again through its owner: %v", id, err)
	}
	cutOwnedSolo(t, c, owner, "after", 80)
	ours, theirs := cutPositionOf(t, c, owner, id), cutPositionOf(t, c, copyNode, id)
	if theirs.Zero() || theirs.Epoch != ours.Epoch || !theirs.Less(ours) {
		t.Fatalf("SCENARIO NOT REACHED: the copy %s holds slot %d at %s and the owner %s at %s, want the same epoch and the copy one write behind", copyNode, slot, theirs, owner, ours)
	}
	before := cutLogFiles(t, c, owner)

	outcome := c.AttemptLogCut(owner)
	cutRequireRefused(t, c, owner, before, outcome, fmt.Sprintf("with %s one write behind on slot %d in the same epoch", copyNode, slot),
		fmt.Sprintf("log cut: not run. Node %s holds slot %d of database app at position %s and this node at %s.", copyNode, slot, theirs, ours))

	c.FailDisk(copyNode, false)
	cutAwaitLevel(t, c, copyNode, owner, id)
	cutRequireRemoved(t, cutAwaitRemoved(t, c, owner, "after the copy caught up"), "after the copy caught up")
}

// TestACutOnACopyAsksTheSlotsOwner: the walk asks every other member of a slot's copy set, the owner
// included. Here the node that cuts holds only copies of the replicated slots it has records of, the
// owner of one is not ready for it, and the cut on the copy refuses naming the owner and the slot.
// [BREAK: never ask the member ranked first]
func TestACutOnACopyAsksTheSlotsOwner(t *testing.T) {
	c := proofSetup(t, harness.Options{})
	cutCreateSolo(t, c)
	ids := c.IDs()
	copyNode, owner := ids[0], ids[1]
	c.SmallLogSegments(copyNode, 1024)
	id := proofIDsOwnedBy(t, c, owner, copyNode, "owner", 1)[0]
	slot, db := cutSlotOf(t, id), cutDatabaseID(t, c, copyNode, proofDB)
	cutOwnedSolo(t, c, copyNode, "before", 80)
	proofInsert(t, c, owner, id, "Ada")
	cutAwaitLevel(t, c, copyNode, owner, id)
	cutOwnedSolo(t, c, copyNode, "after", 80)

	// The owner's own record of the slot goes back to seeding, and its pull cannot reach the copy.
	c.DropChannel(owner, copyNode, transport.ChannelSeed, 1<<20)
	c.Await("the owner's record of the slot to be seeding", 30*time.Second, func() bool {
		if c.Node(owner).SlotRecordState(slot, db) == machine.SlotReady {
			_ = c.Node(owner).ReseedPair(slot, db) // a refused ask is asked again at the next poll
		}
		return c.Node(owner).SlotRecordState(slot, db) == machine.SlotSeeding
	})
	before := cutLogFiles(t, c, copyNode)
	outcome := c.AttemptLogCut(copyNode)
	cutRequireRefused(t, c, copyNode, before, outcome, fmt.Sprintf("on the copy %s while the owner %s answered seeding", copyNode, owner),
		fmt.Sprintf("log cut: not run. Node %s did not give a ready position for slot %d of database app (it answered: seeding).", owner, slot))

	c.DropChannel(owner, copyNode, transport.ChannelSeed, 0)
	c.Await("the owner's record of the slot to be ready again", time.Minute, func() bool {
		return c.Node(owner).SlotRecordState(slot, db) == machine.SlotReady
	})
	cutAwaitRemoved(t, c, copyNode, "after the owner was seeded again")
}
