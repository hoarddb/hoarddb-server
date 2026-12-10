package harness_test

import (
	"bytes"
	"errors"
	"log/slog"
	"net"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/harness"
)

// lockedBuffer is a log sink the node's goroutines and the test both touch.
type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// captureNodeLog routes the process's slog output into a buffer for the test, where the node's
// operator lines (L-A1, W1) go.
func captureNodeLog(t *testing.T) *lockedBuffer {
	t.Helper()
	sink := &lockedBuffer{}
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(sink, &slog.HandlerOptions{Level: slog.LevelDebug})))
	t.Cleanup(func() { slog.SetDefault(previous) })
	return sink
}

// otherLoopback is another address of the same host as dataAddr on the same port: 127.0.0.1
// becomes 127.0.0.2, which every Linux host answers.
func otherLoopback(t *testing.T, dataAddr string) string {
	t.Helper()
	_, port, err := net.SplitHostPort(dataAddr)
	if err != nil {
		t.Fatalf("splitting %q: %v", dataAddr, err)
	}
	return net.JoinHostPort("127.0.0.2", port)
}

// clientBeside gives a node a client address on its data address's host, as the cluster requires.
func clientBeside(_, dataAddr string) string {
	host, port, err := net.SplitHostPort(dataAddr)
	if err != nil {
		return ""
	}
	n, err := strconv.Atoi(port)
	if err != nil {
		return ""
	}
	return net.JoinHostPort(host, strconv.Itoa(n%1000+20000))
}

// routable is an address no other machine could confuse with loopback: a documentation address
// (RFC 5737), reached in the harness through the alias SetAdvertise installs.
func routable(listensOn string) string {
	_, port, _ := net.SplitHostPort(listensOn)
	return net.JoinHostPort("192.0.2.7", port)
}

func seatOf(t *testing.T, c *harness.Cluster, id, member string) string {
	t.Helper()
	seat, found, err := c.Node(id).SeatOf(member)
	if err != nil || !found {
		t.Fatalf("reading the configuration seat of %s on %s: %q found=%v err=%v", member, id, seat, found, err)
	}
	return seat
}

// TestASoleMemberRestartedWithANewAddressUpdatesItsRowAndSeat (A1b-1): a one-node cluster is
// stopped and opened again on the same directory advertising another address of the same host. The
// row's data and client addresses and the library's seat all name the new values, one ledger entry
// was appended, and the node's data survived.
func TestASoleMemberRestartedWithANewAddressUpdatesItsRowAndSeat(t *testing.T) {
	sink := captureNodeLog(t)
	c := harness.NewCluster(t, 1, harness.Options{ClientAddr: clientBeside})
	before := c.Node("n1").State()
	oldRow, _ := memberOf(before, "n1")
	moved := otherLoopback(t, c.Addr("n1"))

	c.Stop("n1")
	c.SetAdvertise("n1", moved)
	c.RestartFounder("n1")

	state := c.Node("n1").State()
	row, _ := memberOf(state, "n1")
	if row.DataAddr != moved || row.ClientAddr != clientBeside("n1", moved) {
		t.Fatalf("row is %s / %s, want %s / %s (it was %s / %s)", row.DataAddr, row.ClientAddr, moved, clientBeside("n1", moved), oldRow.DataAddr, oldRow.ClientAddr)
	}
	if seat := seatOf(t, c, "n1", "n1"); seat != moved {
		t.Errorf("seat is %s, want %s", seat, moved)
	}
	if len(state.Ledger) != len(before.Ledger)+1 {
		t.Errorf("ledger has %d entries, want %d", len(state.Ledger), len(before.Ledger)+1)
	}
	if got := sink.String(); !strings.Contains(got, oldRow.DataAddr) || !strings.Contains(got, moved) {
		t.Errorf("no log line names the old address %s and the new one %s:\n%s", oldRow.DataAddr, moved, got)
	}
}

// TestAMemberWithPeersNeverRewritesItsOwnAddress (A1b-4): with a second member, a restart with
// another advertise leaves the row where it was and logs W1 naming both addresses and the repair.
func TestAMemberWithPeersNeverRewritesItsOwnAddress(t *testing.T) {
	sink := captureNodeLog(t)
	c := harness.NewCluster(t, 2, harness.Options{NoDetection: true})
	oldRow, _ := memberOf(c.Node("n2").State(), "n2")
	moved := otherLoopback(t, c.Addr("n2"))

	c.Stop("n2")
	c.SetAdvertise("n2", moved)
	c.Restart("n2")

	row, _ := memberOf(c.Node("n1").State(), "n2")
	if row.DataAddr != oldRow.DataAddr {
		t.Fatalf("n2's row is %s, want it unchanged at %s", row.DataAddr, oldRow.DataAddr)
	}
	got := sink.String()
	for _, want := range []string{oldRow.DataAddr, moved, "replace-node"} {
		if !strings.Contains(got, want) {
			t.Errorf("the log does not contain %q:\n%s", want, got)
		}
	}
}

// TestJoinOfARoutableNodeToALoopbackFounderIsRefusedWithN1 (A1b-5): a founder committed at a
// loopback address refuses a routable joiner and changes nothing; after the founder is restarted
// with an advertise, the same join completes.
func TestJoinOfARoutableNodeToALoopbackFounderIsRefusedWithN1(t *testing.T) {
	c := harness.NewCluster(t, 1, harness.Options{Late: 1, Voters: 3, NoDetection: true, JoinerActivation: true})
	joinerAddr := routable(c.Addr("n2"))
	c.SetAdvertise("n2", joinerAddr)
	seq := c.Node("n1").State().StateSeq

	_, err := c.Membership("n1").Join(askCtx(t), "n2", c.DataAddr("n2"), c.KeyID("n2"), false)
	var refusal *cluster.Error
	if !errors.As(err, &refusal) {
		t.Fatalf("a routable joiner of a loopback founder gave %v, want a refusal", err)
	}
	for _, want := range []string{"HOARDDB_CLUSTER_ADVERTISE", "HOARDDB_LISTEN", "HOARDDB_TCP_LISTEN", "restart it", "join n2@" + joinerAddr, c.DataAddr("n1")} {
		if !strings.Contains(refusal.Message, want) {
			t.Errorf("the refusal does not contain %q: %s", want, refusal.Message)
		}
	}
	if state := c.Node("n1").State(); state.StateSeq != seq || len(state.Members) != 1 {
		t.Errorf("the refusal changed the cluster: state_seq %d -> %d, %d members", seq, state.StateSeq, len(state.Members))
	}

	c.Stop("n1")
	c.SetAdvertise("n1", routable(c.Addr("n1")))
	c.RestartFounder("n1")
	c.OpenJoiner() // opened now: the harness waits for every running node to hold the cluster's state
	if _, err := c.Membership("n1").Join(askCtx(t), "n2", c.DataAddr("n2"), c.KeyID("n2"), false); err != nil {
		t.Fatalf("the same join after the founder was given an address: %v", err)
	}
}

// TestDuplicateNodeIDRefusalNamesHOARDDBNODEID (A1b-6): the refusal a second machine meets when
// it took a member's name from its host name says how to give it another.
func TestDuplicateNodeIDRefusalNamesHOARDDBNODEID(t *testing.T) {
	c := harness.NewCluster(t, 2, harness.Options{NoDetection: true})
	typed := "192.0.2.99:4433"
	_, err := c.Membership("n1").Join(askCtx(t), "n2", typed, c.KeyID("n2"), false)
	var refusal *cluster.Error
	if !errors.As(err, &refusal) {
		t.Fatalf("joining a member's id at another address gave %v, want a refusal", err)
	}
	for _, want := range []string{"HOARDDB_NODE_ID", typed} {
		if !strings.Contains(refusal.Message, want) {
			t.Errorf("the refusal does not contain %q: %s", want, refusal.Message)
		}
	}
}

// TestAnEmptyOneNodeClusterRestartedRoutableThenJoinedGrows (A1b-9): an empty one-node cluster that
// started on loopback is restarted with a routable advertise, two more nodes join, all three are
// active, and a write on one is read on the other.
func TestAnEmptyOneNodeClusterRestartedRoutableThenJoinedGrows(t *testing.T) {
	c := harness.NewCluster(t, 1, harness.Options{Late: 2, Voters: 3, NoDetection: true, JoinerActivation: true})
	for _, id := range []string{"n2", "n3"} {
		c.SetAdvertise(id, routable(c.Addr(id)))
	}

	c.Stop("n1")
	c.SetAdvertise("n1", routable(c.Addr("n1")))
	c.RestartFounder("n1")
	for _, id := range []string{"n2", "n3"} {
		c.OpenJoiner()
		if _, err := c.Membership("n1").Join(askCtx(t), id, c.DataAddr(id), c.KeyID(id), false); err != nil {
			t.Fatalf("joining %s: %v", id, err)
		}
		c.AwaitConverged(30 * time.Second)
	}
	c.AwaitConverged(30 * time.Second)
	c.AwaitLeases(30 * time.Second)
	for _, id := range []string{"n1", "n2", "n3"} {
		row, ok := memberOf(c.Node("n1").State(), id)
		if !ok || row.State != cluster.MemberActive {
			t.Fatalf("%s is %+v (found %v), want an active member", id, row, ok)
		}
	}
	leader := c.Node(c.AwaitLeader(10 * time.Second))
	if _, err := leader.CreateDatabaseRF(proofCtx(t), proofDB, 2); err != nil {
		t.Fatalf("creating a database at two copies: %v", err)
	}
	if err := proofCreateBucket(t, c, leader); err != nil {
		t.Fatalf("creating the bucket: %v", err)
	}
	c.AwaitLeases(30 * time.Second)
	if _, err := leader.Insert(proofCtx(t), proofDB, proofBucket, bson.D{{Key: "_id_", Value: "ada"}, {Key: "name", Value: "Ada"}}); err != nil {
		t.Fatalf("writing: %v", err)
	}
	if _, err := c.Node("n3").Get(proofCtx(t), proofDB, proofBucket, "ada"); err != nil {
		t.Fatalf("reading the write on the third node: %v", err)
	}
}
