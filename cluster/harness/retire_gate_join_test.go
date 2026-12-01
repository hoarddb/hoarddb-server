package harness_test

// Retire-gate proofs built around a join at replication factor 2 (owner ruling 2026-11-25; they
// replace two proofs that shrank a copy set by lowering the factor, which the state machine now
// refuses). A fourth data node joins a three-voter cluster holding an RF 2 database; once it is
// active about half the slots have it in their copy set, and the member each of those slots
// displaced keeps its copy, retired, until the gate has the joiner's own confirmation that it holds
// the slot. The tests hold that confirmation by losing the joiner's answers to one old member's (n1)
// POSITION_QUERY, with no write in flight (a write is a data-channel push whose ack would be lost
// too), then release it. Run them on a VM disk: see join_statement_test.go.

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/harness"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
	"github.com/hoarddb/hoarddb-server/storage"
	"github.com/hoarddb/hoarddb-server/transport"
)

// heldMember is the old member whose confirmations from the joiner are held.
const heldMember = "n1"

// heldJoin is a join whose deletion gate is held: the joiner is active and heldMember, which
// left some copy sets, keeps its retired copies because the joiner's confirmations to it are lost.
type heldJoin struct {
	c      *harness.Cluster
	ids    []string
	joiner string
	dbID   int64
	// node, id and slot are one departed copy: node left the copy set of slot, which holds
	// the preloaded document id.
	node, id string
	slot     uint16
}

// holdJoinGate joins a fourth node to an RF 2 cluster and stops, with the gate held, at the
// moment the first departed copy is retired and a gate pass has been blind to the joiner.
func holdJoinGate(t *testing.T) *heldJoin {
	t.Helper()
	c, ids := joinDataCluster(t, 2, func(o *harness.Options) { o.Late = 1 })
	joiner := c.OpenJoiner()
	awaitStableLeader(t, c)
	dbID := c.Node("n1").State().Databases[0].ID

	// The copy sets before the join, so the set that left a member is known afterwards.
	before := map[string][]string{}
	for _, id := range ids {
		_, copies, err := c.Node("n1").Owner(proofCtx(t), proofDB, proofBucket, id)
		if err != nil {
			t.Fatalf("placing %s before the join: %v", id, err)
		}
		before[id] = copies
	}

	// n1 asks the joiner in vain; the other old members get their answers, so the passes of n1, which
	// each fail one ask per slot it retired, are a third as long as they would be with every member
	// blind. The cut is made before the join, so the gate's first look is already blind.
	c.DropReplies(heldMember, joiner, transport.ChannelData, true)
	joinStatementOn(t, c, joinFollower(t, c), joiner)
	c.AwaitActiveWhileSeedingMoves(joiner, 90*time.Second, 300*time.Second)

	// The joiner places a document by its own committed state, which the leader's activation commit
	// reaches a moment after the leader's row turns active.
	c.Await("the joiner's own state to hold it active", 60*time.Second, func() bool {
		member, ok := memberOf(c.Node(joiner).State(), joiner)
		return ok && member.State == cluster.MemberActive
	})
	held := &heldJoin{c: c, ids: ids, joiner: joiner, dbID: dbID}
	for _, id := range ids {
		_, after, err := c.Node(joiner).Owner(proofCtx(t), proofDB, proofBucket, id)
		if err != nil {
			t.Fatalf("placing %s after the join: %v", id, err)
		}
		for _, member := range before[id] {
			if held.node == "" && member == heldMember && !slices.Contains(after, member) {
				slot, err := wire.PlacementOf(proofDB, proofBucket, id)
				if err != nil {
					t.Fatal(err)
				}
				held.node, held.id, held.slot = member, id, slot
			}
		}
	}
	if held.node == "" {
		t.Fatalf("no preloaded document left the copy set of %s when %s joined; the test proves nothing", heldMember, joiner)
	}
	c.Await("the departed copy's record to be retired", 60*time.Second, func() bool {
		return c.Node(held.node).SlotRecordState(held.slot, uint64(dbID)) == machine.SlotRetired
	})

	// A gate pass that asked the joiner and heard nothing reports it once per member per pass, for the
	// first slot it asked about, which is the lowest slot the node holds retired. Only the departed
	// member asks about that slot. A pass decides and deletes after its asks, so an error proves a pass
	// began, not that it ended. Passes run one after another on a node: the pass that reports error
	// n+1 began after the pass that reported error n was over, so a pass over a record that was retired
	// before the count was taken, and every delete it would have made, is over once three more errors
	// are in. A setting commit moves state_seq, which wakes every gate, so each pass is woken at once.
	lowest := lowestRetiredSlot(held)
	asked := gateAskError(joiner, lowest)
	c.WatchErrors(asked)
	for pass := 1; pass <= 3; pass++ {
		wakeGates(t, c, int64(1000+pass))
		// A pass asks once for each pair the member holds retired, so on a loaded host one takes a
		// minute or more; the bound is for one pass and ends the wait early when a broken gate deleted.
		c.Await(fmt.Sprintf("gate pass %d to ask the joiner about slot %d and hear nothing", pass, lowest), 240*time.Second, func() bool {
			return c.ErrorsSeen(asked) >= pass || slotGone(held)
		})
	}
	return held
}

// gateAskError is the start of the error a gate pass reports for an ask of member about slot.
func gateAskError(member string, slot uint16) string {
	return fmt.Sprintf("seed gate: asking %s for the position of slot %d:", member, slot)
}

// lowestRetiredSlot is the lowest slot the departed member holds retired.
func lowestRetiredSlot(h *heldJoin) uint16 {
	for slot := range uint16(storage.SlotCount) {
		if h.c.Node(h.node).SlotRecordState(slot, uint64(h.dbID)) == machine.SlotRetired {
			return slot
		}
	}
	return h.slot
}

// slotGone is true once the departed copy no longer holds its document, which ends a wait that a
// broken gate would otherwise leave to time out.
func slotGone(h *heldJoin) bool {
	_, found, err := h.c.Node(h.node).LocalDocument(context.Background(), proofDB, proofBucket, h.id)
	return err == nil && !found
}

// release lets the joiner's answers through again and wakes the gates with a setting commit.
func (h *heldJoin) release(t *testing.T) {
	t.Helper()
	h.c.DropReplies(heldMember, h.joiner, transport.ChannelData, false)
	wakeGates(t, h.c, 1200)
}

// wakeGates commits a probe interval, which moves state_seq and so wakes every gate. A refusal that
// only says leadership is moving is settled by committing again.
func wakeGates(t *testing.T, c *harness.Cluster, interval int64) {
	t.Helper()
	var err error
	for deadline := time.Now().Add(60 * time.Second); time.Now().Before(deadline); time.Sleep(250 * time.Millisecond) {
		if err = c.Node(c.AwaitLeader(30*time.Second)).SetSetting(proofCtx(t), "probe_interval_ms", interval); err == nil || !noLeaderRefusal(err) {
			break
		}
	}
	if err != nil {
		t.Fatalf("committing a setting to wake the gates: %v", err)
	}
}

// requireReadableThrough reads every id through one member, retrying a transient refusal. The
// joiner is read through itself while the hold lasts: a read another member forwards to it would
// lose its answer to the same cut.
func (h *heldJoin) requireReadableThrough(t *testing.T, node string) {
	t.Helper()
	for _, id := range h.ids {
		var err error
		for try := 0; try < 5; try++ {
			if _, err = h.c.Node(node).Get(proofCtx(t), proofDB, proofBucket, id); err == nil || !harness.IsTransientRefusal(err) {
				break
			}
			h.c.AwaitLeases(20 * time.Second)
		}
		if err != nil {
			t.Errorf("%s is not readable through %s: %v", id, node, err)
		}
	}
}

// TestACopyThatLeftTheSetKeepsItsRangeUntilTheJoinerConfirms: a join at RF 2 takes a slot's copy
// away from an old member, which retires it; while the joiner's confirmations are lost the old
// member keeps the document, its committed bit and its retired record, and every document is
// readable; once they return the range goes, then the bit, then the record, and every document is
// readable through every member.
// [BREAK: in gate.go askPair feed every copy as a ready answer whether or not Ask failed]
func TestACopyThatLeftTheSetKeepsItsRangeUntilTheJoinerConfirms(t *testing.T) {
	h := holdJoinGate(t)
	c := h.c
	if _, found, err := c.Node(h.node).LocalDocument(proofCtx(t), proofDB, proofBucket, h.id); err != nil || !found {
		t.Fatalf("%s deleted %s before the joiner %s confirmed: found %v err %v", h.node, h.id, h.joiner, found, err)
	}
	if !seedRowHas(c.Node(h.node).State(), h.node, h.dbID, int(h.slot)) {
		t.Fatalf("the committed bit of %s slot %d is clear before the joiner confirmed", h.node, h.slot)
	}
	if got := c.Node(h.node).SlotRecordState(h.slot, uint64(h.dbID)); got != machine.SlotRetired {
		t.Fatalf("the record is %v before the joiner confirmed, want retired", got)
	}
	h.requireReadableThrough(t, h.joiner)

	h.release(t)
	c.Await("the departed copy's range to be deleted", 240*time.Second, func() bool {
		_, found, err := c.Node(h.node).LocalDocument(proofCtx(t), proofDB, proofBucket, h.id)
		return err == nil && !found
	})
	c.Await("the departed copy's bit to be cleared and its record removed", 240*time.Second, func() bool {
		return !seedRowHas(c.Node(h.node).State(), h.node, h.dbID, int(h.slot)) &&
			c.Node(h.node).SlotRecordState(h.slot, uint64(h.dbID)) == machine.SlotAbsent
	})
	awaitRetired(t, c)
	if _, found, err := c.Node(h.joiner).LocalDocument(proofCtx(t), proofDB, proofBucket, h.id); err != nil || !found {
		t.Fatalf("the joiner lost %s while its old holder retired: found %v err %v", h.id, found, err)
	}
	requireReadableThroughEveryMember(t, c, h.ids)
}

// TestSeedingStatusNamesTheJoinerTheGateWaitsFor: while the joiner's confirmations are lost, the
// status of the member that left a copy set holds a retired row for that slot which says it waits
// for the joiner; when they return the row leaves.
// [BREAK: in seedview_node.go Status leave the wait text out of a retired row]
func TestSeedingStatusNamesTheJoinerTheGateWaitsFor(t *testing.T) {
	h := holdJoinGate(t)
	c := h.c
	view := c.Node(h.node).SeedingView()
	var row wire.SeedRow
	c.Await("the departed copy's status to hold a retired row that names the joiner", 30*time.Second, func() bool {
		for _, candidate := range view.Status() {
			if candidate.Slot == int(h.slot) && candidate.State == wire.SeedRetired && strings.Contains(candidate.Refusal, "waiting for "+h.joiner+" to confirm it holds this slot") {
				row = candidate
				return true
			}
		}
		return false
	})
	if row.Database != proofDB {
		t.Errorf("row names database %q, want %q", row.Database, proofDB)
	}
	h.requireReadableThrough(t, h.joiner)

	h.release(t)
	c.Await("the retired row of the slot to leave once the joiner confirmed", 240*time.Second, func() bool {
		for _, candidate := range view.Status() {
			if candidate.Slot == int(h.slot) {
				return false
			}
		}
		return true
	})
	awaitRetired(t, c)
	requireReadableThroughEveryMember(t, c, h.ids)
}
