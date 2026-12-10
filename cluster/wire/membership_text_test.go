package wire

import (
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// TestTheJoinRefusalNamesTheReleaseWhenKnownAndTheFallbackWhenNot is the join half of mixed-build
// spec 9.3 item 4 and test 21: the text names the first release that carries the cluster's version
// when the release table records one, and says how to find the build when it does not.
func TestTheJoinRefusalNamesTheReleaseWhenKnownAndTheFallbackWhenNot(t *testing.T) {
	const id, addr = "n2", "n2-host:7000"
	below := cluster.StateRange{Min: 1, Max: 1, Writes: 1}
	leader := cluster.StateRange{Min: 2, Max: 2, Writes: 2}

	known := joinRangeText(joinRefusal{ID: id, Addr: addr, Build: "devel", Joiner: below, Leader: leader, Release: "1.2.0"})
	wantKnown := "cannot join n2@n2-host:7000: node n2 runs build devel, which supports cluster versions 1 to 1, " +
		"and this cluster runs version 2 (first released in 1.2.0). Upgrade n2 to 1.2.0 or later, " +
		"then run 'join n2@n2-host:7000' again."
	if got := knownMessage(t, known); got != wantKnown {
		t.Fatalf("the text is\n%s\nwant\n%s", got, wantKnown)
	}

	unknown := joinRangeText(joinRefusal{ID: id, Addr: addr, Build: "devel", Joiner: below, Leader: leader})
	wantUnknown := "cannot join n2@n2-host:7000: node n2 runs build devel, which supports cluster versions 1 to 1, " +
		"and this cluster runs version 2. This build records no release for version 2: run hoarddb-server -v " +
		"on a cluster member and start n2 on that build or later, then run 'join n2@n2-host:7000' again."
	unknownText := knownMessage(t, unknown)
	if unknownText != wantUnknown {
		t.Fatalf("the text is\n%s\nwant\n%s", unknownText, wantUnknown)
	}
	if strings.Contains(unknownText, "first released") {
		t.Fatal("a release the table does not record was named")
	}

	// A joiner more than one release newer is told the one-release-at-a-time text with the same two
	// ways out whether or not a release is recorded (RU-2 note D7; the full text is pinned in
	// TestAJoinerMoreThanOneReleaseNewerIsToldBothWaysOut), never to upgrade every member to its build.
	newer := cluster.StateRange{Min: 2, Max: 2, Writes: 2}
	for _, released := range []string{"1.2.0", ""} {
		ahead := joinRangeText(joinRefusal{ID: id, Addr: addr, Build: "devel", Joiner: newer, Leader: cluster.StateRange{Min: 1, Max: 1, Writes: 1}, Release: released})
		got := knownMessage(t, ahead)
		if !strings.Contains(got, "is more than one release newer than this cluster") || !strings.Contains(got, "or start n2 on a build whose state_range includes 1") {
			t.Fatalf("a newer joiner (release %q) is not told both ways out: %s", released, got)
		}
		if strings.Contains(got, "to n2's build first") {
			t.Fatalf("a newer joiner (release %q) is told to upgrade every member to its build, a skip: %s", released, got)
		}
	}
}

// knownMessage returns the refusal's message, failing the test when the join refused nothing.
func knownMessage(t *testing.T, err error) string {
	t.Helper()
	if err == nil {
		t.Fatal("the join was not refused")
	}
	return err.Error()
}
