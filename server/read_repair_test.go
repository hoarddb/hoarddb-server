package server

import (
	"fmt"
	"io"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/ring"
)

func docField(t *testing.T, data []byte, field string) string {
	t.Helper()
	var doc map[string]interface{}
	if err := bson.Unmarshal(data, &doc); err != nil {
		t.Fatalf("decode doc: %v", err)
	}
	return fmt.Sprintf("%v", doc[field])
}

// placeOwnerChange finds, for the ring addresses of four nodes, the placement
// setUpAnOwnerChange needs. The replay-first order needs a filler whose owner
// survives the removal: the removed node delivers nothing (addressing), so a
// filler it owns reaches the new owner by the pull alone, the replay never
// comes and the hold on the pull runs out its 60 s (BUG-0487). That is so on
// about two draws of ring addresses in five, and some draws have no filler with
// a surviving owner at all, so the addresses are drawn for one (class A).
func placeOwnerChange(t *testing.T, order handOffOrder, addrs []string) (scene filledRing, found bool) {
	t.Helper()
	scene.full = ringWith(t, 3, addrs...)
	scene.oldOwnerID = ownerOn(scene.full, testBucket)
	var remaining []string
	for _, addr := range addrs {
		if addr != scene.oldOwnerID {
			remaining = append(remaining, addr)
		}
	}
	scene.newOwnerID = ownerOn(ringWith(t, 3, remaining...), testBucket)
	scene.filler, found = findBucketName("filler", func(name string) bool {
		set, err := scene.full.Replicas(placementOf(testDatabase, name).encoded, 3)
		if err != nil || !nodeListed(set, scene.oldOwnerID) || nodeListed(set, scene.newOwnerID) {
			return false
		}
		return order != theReplayComesFirst || set[0].ID != scene.oldOwnerID
	})
	return scene, found
}

// TestTheReplayFirstFillerIsOwnedByASurvivor is the deterministic form of the
// replay-first hold's 60 s failure (BUG-0487): over many draws of ring
// addresses, a filler the replay-first setup picks is never owned by the node
// it removes, while the pull-first setup, which has no such rule, does pick
// one on draws the replay-first setup rejects, so the rule is what separates
// them.
func TestTheReplayFirstFillerIsOwnedByASurvivor(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 487))
	var ownedByRemoved, replayFirstFound int
	const draws = 400
	for range draws {
		addrs := make([]string, 4)
		for index := range addrs {
			addrs[index] = fmt.Sprintf("127.0.0.1:%d", 20000+rng.IntN(40000))
		}
		replayFirst, found := placeOwnerChange(t, theReplayComesFirst, addrs)
		if found {
			replayFirstFound++
			set, err := replayFirst.full.Replicas(placementOf(testDatabase, replayFirst.filler).encoded, 3)
			if err != nil {
				t.Fatalf("placing %s: %v", replayFirst.filler, err)
			}
			if set[0].ID == replayFirst.oldOwnerID {
				t.Errorf("addresses %v: the replay-first filler %s is owned by the removed node %s, which delivers nothing", addrs, replayFirst.filler, set[0].ID)
			}
		}
		pullFirst, pullFirstFound := placeOwnerChange(t, theNewOwnerPullsFirst, addrs)
		if !pullFirstFound || found {
			continue
		}
		set, err := pullFirst.full.Replicas(placementOf(testDatabase, pullFirst.filler).encoded, 3)
		if err != nil {
			t.Fatalf("placing %s: %v", pullFirst.filler, err)
		}
		if set[0].ID == pullFirst.oldOwnerID {
			ownedByRemoved++
		}
	}
	if ownedByRemoved == 0 {
		t.Errorf("no draw of %d had only a pull-first filler owned by the removed node: the rule changes nothing here", draws)
	}
	if replayFirstFound < draws/2 {
		t.Errorf("a replay-first filler with a surviving owner exists on %d of %d draws; the 16 draws of newTestClusterPlaced would miss too often", replayFirstFound, draws)
	}
}

// settleMember is one node as the settle diagnostic shows it.
type settleMember struct {
	addr   string
	roles  []string
	log    uint64
	open   bool
	hasKey bool
}

// settleReport is what setUpAnOwnerChange knows when its settle wait runs out.
type settleReport struct {
	draw             int
	filler           string
	ownerRuleApplies bool
	drawn            filledRing
	holdsEntered     int32
	holdsEnded       int32
	unsettled        string
	members          []settleMember
}

// awaitSettleOrReport waits up to limit for settled to hold. When it does not, report
// writes the diagnostic to w, so the next sighting of a hand-off that does not
// settle (BUG-0487) names the draw, each node's role and log, and the holds.
func awaitSettleOrReport(limit time.Duration, settled func() bool, w io.Writer, report func(io.Writer) error) (bool, error) {
	if holdsWithin(limit, settled) {
		return true, nil
	}
	if err := report(w); err != nil {
		return false, fmt.Errorf("writing the settle diagnostic: %w", err)
	}
	return false, nil
}

// writeSettleReport writes the settle diagnostic, one line per fact, in the
// style of holdUntil's goroutine dump.
func writeSettleReport(w io.Writer, r settleReport) error {
	var out strings.Builder
	fillerOwner := ""
	for _, member := range r.members {
		if slices.Contains(member.roles, "filler owner") {
			fillerOwner = member.addr
		}
	}
	survivor := fillerOwner != "" && fillerOwner != r.drawn.oldOwnerID
	fmt.Fprintf(&out, "SETTLE-DIAG the hand-off did not settle after %s; ring-address draw %d, filler %s owned by %s (a survivor: %v; the owner rule applies: %v)\n",
		takeOverWait, r.draw, r.filler, fillerOwner, survivor, r.ownerRuleApplies)
	for _, member := range r.members {
		fmt.Fprintf(&out, "SETTLE-DIAG member %s roles [%s] log %d filler open %v holds the last filler key %v\n",
			member.addr, strings.Join(member.roles, ", "), member.log, member.open, member.hasKey)
	}
	fmt.Fprintf(&out, "SETTLE-DIAG holds: %d entered, %d ended (all released: %v)\n", r.holdsEntered, r.holdsEnded, r.holdsEntered == r.holdsEnded)
	fmt.Fprintf(&out, "SETTLE-DIAG unsettled: %s\n", r.unsettled)
	_, err := io.WriteString(w, out.String())
	return err
}

// TestASettleWaitThatRunsOutWritesItsDiagnostic makes the settle wait time out
// at once and checks the diagnostic names the draw, the filler's owner, each
// node's role and log, and the holds (BUG-0487).
func TestASettleWaitThatRunsOutWritesItsDiagnostic(t *testing.T) {
	drawn := filledRing{oldOwnerID: "old:1", newOwnerID: "new:2"}
	report := settleReport{
		draw: 3, filler: "filler010", ownerRuleApplies: true, drawn: drawn, holdsEntered: 3, holdsEnded: 3,
		unsettled: "new:2 does not hold filler010",
		members: []settleMember{
			{addr: "old:1", roles: []string{"old owner", "removed"}, log: 604},
			{addr: "new:2", roles: []string{"new owner"}, log: 3, open: true},
			{addr: "own:3", roles: []string{"filler owner"}, log: 604, open: true, hasKey: true},
			{addr: "fourth:4", roles: []string{"fourth node"}, log: 604},
		},
	}
	var written strings.Builder
	settled, err := awaitSettleOrReport(20*time.Millisecond, func() bool { return false }, &written, func(w io.Writer) error { return writeSettleReport(w, report) })
	if settled || err != nil {
		t.Fatalf("a wait on a condition that never holds returned settled %v, error %v", settled, err)
	}
	for _, want := range []string{
		"draw 3, filler filler010 owned by own:3 (a survivor: true; the owner rule applies: true)",
		"member old:1 roles [old owner, removed] log 604",
		"member new:2 roles [new owner] log 3 filler open true holds the last filler key false",
		"member fourth:4 roles [fourth node]",
		"holds: 3 entered, 3 ended (all released: true)",
		"unsettled: new:2 does not hold filler010",
	} {
		if !strings.Contains(written.String(), want) {
			t.Errorf("the diagnostic lacks %q; it wrote:\n%s", want, written.String())
		}
	}
	var quiet strings.Builder
	settled, err = awaitSettleOrReport(time.Second, func() bool { return true }, &quiet, func(io.Writer) error {
		t.Error("a settled wait wrote the diagnostic")
		return nil
	})
	if !settled || err != nil || quiet.Len() != 0 {
		t.Errorf("a wait that settles returned settled %v, error %v and wrote %q", settled, err, quiet.String())
	}
}

// filledRing is the placement setUpAnOwnerChange needs from a draw of ring
// addresses: who owns testBucket before and after the removal, and a filler.
type filledRing struct {
	full                   *ring.Ring
	oldOwnerID, newOwnerID string
	filler                 string
}

// handOffOrder says which of two arrivals at a new member of the filler's set
// the setup holds back until the other has landed.
type handOffOrder int

const (
	// theNewOwnerPullsFirst holds the old owner's replay to the new owner until
	// the new owner's pull of the filler has landed, so the entries the replay
	// carries are passed over as covered by the pull and never logged.
	theNewOwnerPullsFirst handOffOrder = iota
	// theReplayComesFirst holds the new owner's pull until the replay has
	// logged the filler entries, which is the order a loaded run falls into.
	theReplayComesFirst
)
