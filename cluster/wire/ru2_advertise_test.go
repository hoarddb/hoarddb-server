package wire

import (
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// RU-2 acceptance tests in this package (the ru2-note record): what a node advertises on the
// identity channel and in its handshake follows the cluster version it applied (contract R1), the
// join refusal of a joiner more than one release newer (R6, cluster-version spec 7.6, worded for a
// build without the finalize statement), and the v1.2 refusal, which RU-2 must leave as it is.

// ru2Persona is the stand-in for the next release, {L, L+1}, declaring Writes L (its Min): what it
// advertises must come from the version it applied, never from this field.
func ru2Persona() *cluster.StateRange {
	return ru1Range(cluster.StateLevel, cluster.StateLevel+1, cluster.StateLevel)
}

// ru2PersonaRows gives the persona's upper level the format one above the build's.
func ru2PersonaRows() map[uint8]int {
	return ru1Rows(map[uint8]int{cluster.StateLevel + 1: ringFormat + 1})
}

// TestANodeAdvertisesTheVersionItApplied (R1, the wire half; after the version moved, and across a
// restart): a fresh one-voter stand-in for the next release bootstraps its own cluster at its Max,
// L+1, which is the state a finalized cluster is in. The range it holds joiners to and answers
// identity requests with (Node.stateRange) and the range its handshake carries (Node.hello) both
// write L+1; reopened on the same directory, the replay brings back the same answer, because it is
// derived from the applied version and nothing of RU-2's is stored. Against: the declared override
// read as it stands (Writes L), the case a node that bootstrapped at L+1 then admits only peers that
// accept L.
func TestANodeAdvertisesTheVersionItApplied(t *testing.T) {
	level := cluster.StateLevel
	want := cluster.StateRange{Min: level, Max: level + 1, Writes: level + 1}
	dir := filepath.Join(t.TempDir(), "ring")
	node := ru1MustOpen(t, dir, ru2Persona(), ru2PersonaRows())
	ru2AwaitVersion(t, node, level+1)
	if got := node.stateRange(); got != want {
		t.Errorf("at cluster version %d the node holds joiners to and answers identity requests with %+v, want %+v", level+1, got, want)
	}
	if got := cluster.RangeOf(node.hello()); got != want {
		t.Errorf("at cluster version %d the node's handshake carries %+v, want %+v", level+1, got, want)
	}
	ru1Close(t, node)

	reopened := ru1MustOpen(t, dir, ru2Persona(), ru2PersonaRows())
	defer ru1Close(t, reopened)
	ru2AwaitVersion(t, reopened, level+1)
	if got := reopened.stateRange(); got != want {
		t.Errorf("reopened on the same directory at cluster version %d the node advertises %+v, want %+v", level+1, got, want)
	}
	if got := cluster.RangeOf(reopened.hello()); got != want {
		t.Errorf("reopened on the same directory the node's handshake carries %+v, want %+v", got, want)
	}
}

func ru2AwaitVersion(t *testing.T, node *Node, version uint8) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for node.raft.ClusterVersion() != version {
		if time.Now().After(deadline) {
			t.Fatalf("SCENARIO NOT REACHED: the node is at cluster version %d, want %d", node.raft.ClusterVersion(), version)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// TestAJoinerMoreThanOneReleaseNewerIsToldBothWaysOut (the join refusal of R6, worded so the
// operator can act on it unaided): a joiner whose oldest version is above the cluster's cannot act at
// it, and the text says why (a cluster moves one release at a time) and names the two fixes: bring
// the cluster up one release at a time until it runs the joiner's Min, or start the joiner on a build
// that runs the cluster's version. The same words hold for a joiner two releases ahead ({9, 10} at
// 7), where naming a single upgrade would be a skip. The release is named when the table records one
// and left out when it does not. The text quotes only 'join <node>@<addr>': this build has no
// finalize statement, so it names the step without quoting a command (TestOneGrammarForEveryQuotedFix
// in ./cli). Against: today's "a newer build cannot join an older cluster" branch, which tells the
// operator to upgrade every member to the joiner's build, a release the cluster cannot reach in one
// step.
func TestAJoinerMoreThanOneReleaseNewerIsToldBothWaysOut(t *testing.T) {
	const id, addr = "n4", "n4-host:7000"
	leader := cluster.StateRange{Min: 7, Max: 7, Writes: 7}
	text := func(lo, hi uint8, released string) string {
		return fmt.Sprintf("cannot join n4@n4-host:7000: node n4 runs build 1.5.0, which supports cluster versions %d to %d and is more than one release newer than this cluster, "+
			"and this cluster runs version 7%s. A cluster moves one release at a time: "+
			"upgrade every member to the next release and finalize the cluster ('status upgrade', 'finalize to <n>'), one release at a time, until it runs version %d, "+
			"or start n4 on a build whose state_range includes 7 (hoarddb-server -v prints state_range on each), "+
			"then run 'join n4@n4-host:7000' again.", lo, hi, released, lo)
	}
	for _, tc := range []struct {
		name    string
		joiner  cluster.StateRange
		release string
		want    string
	}{
		{"one release ahead, release recorded", cluster.StateRange{Min: 8, Max: 9, Writes: 8}, "1.3", text(8, 9, " (first released in 1.3)")},
		{"one release ahead, no release recorded", cluster.StateRange{Min: 8, Max: 9, Writes: 8}, "", text(8, 9, "")},
		{"two releases ahead", cluster.StateRange{Min: 9, Max: 10, Writes: 9}, "1.3", text(9, 10, " (first released in 1.3)")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			refusal := joinRangeText(joinRefusal{ID: id, Addr: addr, Build: "1.5.0", Joiner: tc.joiner, Leader: leader, Release: tc.release})
			var coded *cluster.Error
			if !errors.As(refusal, &coded) || coded.Code != cluster.CodeClusterMismatch {
				t.Fatalf("the refusal is %v, want a CLUSTER_MISMATCH *cluster.Error", refusal)
			}
			if coded.Message != tc.want {
				t.Errorf("the text is\n%s\nwant\n%s", coded.Message, tc.want)
			}
		})
	}
}

// TestTheNextReleaseStillRefusesAV12DirectoryAtTheMarker (guard, green before RU-2): the stand-in
// for the next release, which runs this release's level and the one above, refuses a ring directory
// hoardDB 1.2 wrote at the FORMAT marker with the v1.2 text and touches nothing, as this build does
// (TestV12RingDirectoryRefusedAtTheMarker). RU-2 changes what a node advertises, not which formats it
// opens: a v1.2 directory never reaches the hold or the join rule. Against: a dynamic range that
// widened the formats a node reads to its Writes or below its Min.
func TestTheNextReleaseStillRefusesAV12DirectoryAtTheMarker(t *testing.T) {
	dir := v12Dir(t)
	before := treeDigest(t, dir)
	node, err := ru1Open(t, dir, ru2Persona(), ru2PersonaRows())
	if err == nil {
		ru1Close(t, node)
		t.Fatal("the next release's stand-in opened a v1.2 ring directory")
	}
	var refusal *RingFormatV12Refusal
	if !errors.As(err, &refusal) {
		t.Fatalf("OpenNode = %v, want a *RingFormatV12Refusal", err)
	}
	if after := treeDigest(t, dir); !reflect.DeepEqual(before, after) {
		t.Error("the refused open changed the directory")
	}
}
