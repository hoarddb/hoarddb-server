package server

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-go/ring"

	"github.com/hoarddb/hoarddb-server/authrules"
	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/clusterpepper"
	"github.com/hoarddb/hoarddb-server/config"
)

// The one-voter offline reset (cluster-always-on spec, step A2b): a stopped cluster whose library
// configuration has exactly one voter, this node, changes a password by proposing the ordinary
// user-alter through a Raft-only open. Each test names its row of the spec's table.

const (
	resetNewPassword = "a-brand-new-password"

	lockRefusal    = "this node's data directory is in use by another process: stop that process, then run the reset again"
	noActorRefusal = "no enabled user-administrator can change"
)

// resetProbe stands in for the terminal: it records whether the prompt was reached and runs an
// optional check at that moment, when the narrow open is live.
type resetProbe struct {
	prompted bool
	password string
	during   func()
}

func (p *resetProbe) request(user string) OneVoterResetRequest {
	return OneVoterResetRequest{
		Username: user,
		Logger:   discardLogger(),
		ReadPassword: func() (string, error) {
			p.prompted = true
			if p.during != nil {
				p.during()
			}
			return p.password, nil
		},
	}
}

func newResetProbe() *resetProbe { return &resetProbe{password: resetNewPassword} }

// oneNode starts a one-member cluster with root, optionally edited, and returns the host with root
// logged in once so the cluster holds its users. The node is left running.
func oneNode(t *testing.T, edit func(id string, cfg *config.Config)) *trio {
	t.Helper()
	tr := newTrio(t, []string{"node-a"}, edit)
	tr.start(rootTestPassword, "node-a")
	tr.login("node-a", "root", rootTestPassword, 30*time.Second)
	return tr
}

// wireGoroutines counts the goroutines with a frame in cluster/wire: the failure detector, the
// handoff, the sweepers and every other supervisor of a running node live there.
func wireGoroutines() int {
	buf := make([]byte, 1<<22)
	buf = buf[:runtime.Stack(buf, true)]
	count := 0
	for _, stack := range strings.Split(string(buf), "\n\n") {
		if strings.Contains(stack, "github.com/hoarddb/hoarddb-server/cluster/wire.") {
			count++
		}
	}
	return count
}

func mustRefuse(t *testing.T, err error, probe *resetProbe, want string) {
	t.Helper()
	if err == nil || !strings.Contains(err.Error(), want) {
		t.Fatalf("the reset answered %v, want a refusal containing:\n%s", err, want)
	}
	if probe.prompted {
		t.Fatalf("the reset showed the prompt before refusing with %q", want)
	}
}

// refusedAsManyVoters checks the refusal of a cluster with two or more voters: the existing
// error, before any prompt, and no longer promising a reset that now exists.
func refusedAsManyVoters(t *testing.T, err error, probe *resetProbe) {
	t.Helper()
	if !errors.Is(err, ErrResetPasswordInCluster) {
		t.Fatalf("the reset answered %v, want ErrResetPasswordInCluster", err)
	}
	if probe.prompted {
		t.Fatal("the reset showed the prompt before refusing")
	}
	if strings.Contains(err.Error(), "is planned") {
		t.Errorf("the refusal still says the one-voter reset is planned, and it is built: %v", err)
	}
}

// createAs makes user name with roles through client.
func createAs(t *testing.T, client *ring.Client, name string, roles []ring.UserGrant) {
	t.Helper()
	createUser(t, client, name, name+"-password-12", roles)
}

// TestOfflineResetOfAnAdministratorOnAOneVoterClusterChangesThePasswordThroughItsLog (A2b-1): the
// stopped one-voter cluster's root is its own actor; afterwards the new password logs in and the
// old one does not, the log grew by exactly the alter, no supervisor committed anything, and the
// login generation moved, which ends every token of the user.
func TestOfflineResetOfAnAdministratorOnAOneVoterClusterChangesThePasswordThroughItsLog(t *testing.T) {
	tr := oneNode(t, nil)
	was := tr.rowOf("node-a", "root")
	tr.stop("node-a")

	probe := newResetProbe()
	result, err := ResetOneVoterPassword(tr.nodes["node-a"].cfg, probe.request("root"))
	if err != nil {
		t.Fatalf("the offline reset of root on a one-voter cluster: %v", err)
	}
	if !probe.prompted {
		t.Fatal("the reset never asked for the new password")
	}
	if result.User != "root" || result.Actor != "root" {
		t.Errorf("the reset names user %q and actor %q, want root as its own actor", result.User, result.Actor)
	}
	if result.RaftIndex != result.IndexBeforeAlter+1 {
		t.Errorf("the raft index went from %d to %d, want exactly one entry", result.IndexBeforeAlter, result.RaftIndex)
	}
	if result.StateSeqAfter != result.StateSeqBefore+1 {
		t.Errorf("the committed state moved from %d to %d, want exactly one command", result.StateSeqBefore, result.StateSeqAfter)
	}

	tr.start("", "node-a")
	tr.login("node-a", "root", resetNewPassword, 30*time.Second)
	if _, err := tr.dial("node-a", "root", rootTestPassword); err == nil {
		t.Error("the old password still logs in after the reset")
	}
	now := tr.rowOf("node-a", "root")
	if now.LoginGeneration != was.LoginGeneration+1 {
		t.Errorf("login generation %d after the reset, was %d: old tokens would still be valid", now.LoginGeneration, was.LoginGeneration)
	}
	if now.ChangedSeq != result.StateSeqAfter {
		t.Errorf("the row was last changed at state_seq %d, the reset committed %d", now.ChangedSeq, result.StateSeqAfter)
	}
}

// TestOfflineResetOfANonAdministratorIsActedByTheLowestCoveringAdministrator (A2b-2): ann holds a
// reader role; the administrators are aaa (root, disabled), bob (user-manager only, which does not
// hold reader) and root. The actor is root: the lowest-named that is enabled and covers her.
func TestOfflineResetOfANonAdministratorIsActedByTheLowestCoveringAdministrator(t *testing.T) {
	tr := oneNode(t, nil)
	root := tr.login("node-a", "root", rootTestPassword, 30*time.Second)
	createAs(t, root, "aaa", []ring.UserGrant{{Role: authrules.RoleRoot, DB: authrules.AllDatabases}})
	createAs(t, root, "bob", []ring.UserGrant{{Role: authrules.RoleUserManager, DB: authrules.AllDatabases}})
	createAs(t, root, "ann", []ring.UserGrant{{Role: authrules.RoleReader, DB: "app"}})
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	off := false
	if _, err := root.AlterUser(ctx, "aaa", ring.UserChange{Enabled: &off}); err != nil {
		t.Fatalf("disabling aaa: %v", err)
	}
	tr.stop("node-a")

	result, err := ResetOneVoterPassword(tr.nodes["node-a"].cfg, newResetProbe().request("ann"))
	if err != nil {
		t.Fatalf("the offline reset of ann: %v", err)
	}
	if result.Actor != "root" {
		t.Errorf("the actor is %q, want root: aaa is disabled and bob does not cover ann's reader role", result.Actor)
	}
	tr.start("", "node-a")
	tr.login("node-a", "ann", resetNewPassword, 30*time.Second)
}

// TestOfflineResetRefusesWhenNoAdministratorCoversTheTarget (A2b-3): the only administrator holds
// user-manager and not the reader role ann holds, so no actor exists; the refusal names the
// fix, and nothing is committed. (Every administrator disabled cannot be built: the last
// administrator cannot be disabled, so a cluster never has that state.)
func TestOfflineResetRefusesWhenNoAdministratorCoversTheTarget(t *testing.T) {
	tr := oneNode(t, nil)
	root := tr.login("node-a", "root", rootTestPassword, 30*time.Second)
	createAs(t, root, "ann", []ring.UserGrant{{Role: authrules.RoleReader, DB: "app"}})
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	demoted := []ring.UserGrant{{Role: authrules.RoleUserManager, DB: authrules.AllDatabases}}
	if _, err := root.AlterUser(ctx, "root", ring.UserChange{Roles: &demoted}); err != nil {
		t.Fatalf("demoting root to user-manager: %v", err)
	}
	seq := tr.qs("node-a").ringNode.Users().StateSeq
	tr.stop("node-a")

	probe := newResetProbe()
	_, err := ResetOneVoterPassword(tr.nodes["node-a"].cfg, probe.request("ann"))
	mustRefuse(t, err, probe, noActorRefusal)
	if !strings.Contains(err.Error(), "hoarddb-server -reset-password") || !strings.Contains(err.Error(), "No account was changed") {
		t.Errorf("the no-actor refusal does not name the command that fixes it and say nothing changed: %v", err)
	}
	tr.start("", "node-a")
	if got := tr.qs("node-a").ringNode.Users().StateSeq; got != seq {
		t.Errorf("state_seq is %d after a refused reset and a restart, was %d: something was committed", got, seq)
	}
	tr.login("node-a", "root", rootTestPassword, 30*time.Second)
}

// membersWithCap starts node-a and node-b with cluster.voters at limit and joins node-b. A limit of
// 1 leaves node-b a data member with no vote: the join promotes it and the cap refuses.
func membersWithCap(t *testing.T, limit int) (*trio, *ring.Client) {
	t.Helper()
	tr := newTrio(t, []string{"node-a", "node-b"}, func(_ string, cfg *config.Config) { cfg.Cluster.Voters = limit })
	tr.start(rootTestPassword, "node-a")
	tr.start("", "node-b")
	root := tr.login("node-a", "root", rootTestPassword, 30*time.Second)
	tr.join(root, "node-b")
	return tr, root
}

// TestOfflineResetRefusesTwoVotersBeforeAnyPrompt (A2b-4, first row): two voters in the library
// configuration is the existing refusal, with no prompt.
func TestOfflineResetRefusesTwoVotersBeforeAnyPrompt(t *testing.T) {
	tr, _ := membersWithCap(t, 3)
	tr.awaitVoters(30*time.Second, "node-a", "node-b")
	tr.stop("node-a", "node-b")

	probe := newResetProbe()
	_, err := ResetOneVoterPassword(tr.nodes["node-a"].cfg, probe.request("root"))
	refusedAsManyVoters(t, err, probe)
}

// TestOfflineResetDecidesVotersOnTheLibraryConfigurationNotTheRows (A2b-4, second row): a promotion
// that stopped between the library's AddVoter and SET_VOTERS leaves two voters in the library and
// one in the committed rows; the reset refuses, because only the library elects.
func TestOfflineResetDecidesVotersOnTheLibraryConfigurationNotTheRows(t *testing.T) {
	tr := newTrio(t, []string{"node-a", "node-b"}, nil)
	tr.start(rootTestPassword, "node-a")
	tr.start("", "node-b")
	root := tr.login("node-a", "root", rootTestPassword, 30*time.Second)

	reached := make(chan struct{})
	var once sync.Once
	cluster.HoldPromotionsForTest(func(string) {
		once.Do(func() { close(reached) })
		runtime.Goexit() // the promotion dies here, as a leader that crashed between the two steps
	})
	t.Cleanup(func() { cluster.HoldPromotionsForTest(nil) })
	node := tr.nodes["node-b"]
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		_, _ = root.JoinWithKey(ctx, "node-b", node.listen, node.keyID, false)
	}()
	select {
	case <-reached:
	case <-time.After(30 * time.Second):
		t.Fatal("no promotion reached the library's AddVoter")
	}
	if rows := tr.qs("node-a").ringNode.State().Voters; slices.Contains(rows, "node-b") {
		t.Fatalf("the committed rows already list node-b as a voter: %v", rows)
	}
	tr.stop("node-a", "node-b")

	probe := newResetProbe()
	_, err := ResetOneVoterPassword(tr.nodes["node-a"].cfg, probe.request("root"))
	refusedAsManyVoters(t, err, probe)
}

// TestOfflineResetOnANonvoterNamesTheVoter (A2b-4, third row): one voter plus a nonvoter, run on the
// nonvoter: refused, naming the voter to run it on.
func TestOfflineResetOnANonvoterNamesTheVoter(t *testing.T) {
	tr, _ := membersWithCap(t, 1)
	tr.stop("node-a", "node-b")

	probe := newResetProbe()
	_, err := ResetOneVoterPassword(tr.nodes["node-b"].cfg, probe.request("root"))
	mustRefuse(t, err, probe, "node-a")
	if !strings.Contains(err.Error(), "is not a voter") {
		t.Errorf("the refusal on a nonvoter does not say so: %v", err)
	}
}

// TestOfflineResetRefusesAnotherDataMemberWithoutForce (A2b-5): the reset's entry reaches another
// data member when it next connects, so it is refused unless --force; with it the output says so.
func TestOfflineResetRefusesAnotherDataMemberWithoutForce(t *testing.T) {
	tr, _ := membersWithCap(t, 1)
	seqBefore := tr.qs("node-a").ringNode.Users().StateSeq
	tr.stop("node-a", "node-b")
	cfg := tr.nodes["node-a"].cfg

	probe := newResetProbe()
	_, err := ResetOneVoterPassword(cfg, probe.request("root"))
	mustRefuse(t, err, probe, "other data member")
	if !strings.Contains(err.Error(), "--force") || !strings.Contains(err.Error(), "No account was changed") {
		t.Errorf("the refusal does not name --force and say no account changed: %v", err)
	}

	forced := newResetProbe().request("root")
	forced.Force = true
	result, err := ResetOneVoterPassword(cfg, forced)
	if err != nil {
		t.Fatalf("the reset with --force: %v", err)
	}
	if result.StateSeqBefore != seqBefore {
		t.Errorf("the forced run found state_seq %d, the cluster was at %d before the refused call: the refusal committed something", result.StateSeqBefore, seqBefore)
	}
	if result.ReplicatesTo != 1 || !strings.Contains(result.Summary(), "replicates to 1 other members when they next connect") {
		t.Errorf("the output does not say the change replicates to node-b: ReplicatesTo %d, summary:\n%s", result.ReplicatesTo, result.Summary())
	}
}

// TestOfflineResetRefusesAMissingOrForeignPepper (A2b-6): without auth.cluster.pepper, or with one
// whose kid is not the state's (a file restored from an old backup), the reset refuses with the
// restore text and commits nothing: root still logs in with the old password afterwards.
func TestOfflineResetRefusesAMissingOrForeignPepper(t *testing.T) {
	tr := oneNode(t, nil)
	tr.stop("node-a")
	dataDir := tr.nodes["node-a"].cfg.Storage.DataDir
	pepperPath := clusterPepperCredential.path(dataDir)
	original, err := os.ReadFile(pepperPath)
	if err != nil {
		t.Fatal(err)
	}

	if err := os.Remove(pepperPath); err != nil {
		t.Fatal(err)
	}
	probe := newResetProbe()
	_, err = ResetOneVoterPassword(tr.nodes["node-a"].cfg, probe.request("root"))
	mustRefuse(t, err, probe, "is the cluster's password key, and on a cluster with no other data member this node holds the only copy")
	for _, want := range []string{"Only if another data member is running and holds a copy", "No account was changed"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("the missing-pepper refusal lacks %q: %v", want, err)
		}
	}
	if _, statErr := os.Stat(pepperPath); !errors.Is(statErr, fs.ErrNotExist) {
		t.Errorf("the refused reset left a pepper file behind: %v", statErr)
	}

	other, err := clusterpepper.Generate()
	if err != nil {
		t.Fatal(err)
	}
	if err := newClusterPepperFile(CredentialKeys{}, dataDir).Store(other); err != nil {
		t.Fatal(err)
	}
	probe = newResetProbe()
	_, err = ResetOneVoterPassword(tr.nodes["node-a"].cfg, probe.request("root"))
	mustRefuse(t, err, probe, "Restore the auth.cluster.pepper that belonged to this data directory (kid ")
	if strings.Contains(err.Error(), "Move auth.cluster.pepper aside") || !strings.Contains(err.Error(), "No account was changed") {
		t.Errorf("the foreign-pepper refusal gives the ordinary start's advice or does not say no account changed: %v", err)
	}

	if err := os.WriteFile(pepperPath, original, 0o600); err != nil {
		t.Fatal(err)
	}
	tr.start("", "node-a")
	tr.login("node-a", "root", rootTestPassword, 30*time.Second)
}

// TestOfflineResetRunsOnlyWithTheKeystoreAndLeavesCredentialsSealed (A2b-7): with encryption on,
// the reset works given the keystore options and refuses without them; the pepper and anchor
// files are sealed before and after.
func TestOfflineResetRunsOnlyWithTheKeystoreAndLeavesCredentialsSealed(t *testing.T) {
	keyPath := makeKeyFile(t, t.TempDir(), 0x40)
	tr := oneNode(t, func(_ string, cfg *config.Config) {
		cfg.Encryption.Keystore, cfg.Encryption.KeyFile, cfg.Encryption.Mode = "keyfile", keyPath, "require"
	})
	tr.stop("node-a")
	cfg := tr.nodes["node-a"].cfg
	dataDir := cfg.Storage.DataDir
	sealedFiles := []credentialFile{clusterPepperCredential, clusterAnchorCredential}
	assertSealed := func(when string) {
		t.Helper()
		for _, file := range sealedFiles {
			contents, err := os.ReadFile(file.path(dataDir))
			if err != nil {
				t.Fatalf("%s: reading %s: %v", when, file.relPath, err)
			}
			if !isSealedCredential(contents) {
				t.Errorf("%s: %s is not sealed", when, file.relPath)
			}
		}
	}
	assertSealed("before the reset")

	withoutKeys := *cfg
	withoutKeys.Encryption.Keystore, withoutKeys.Encryption.KeyFile, withoutKeys.Encryption.Mode = "off", "", "off"
	probe := newResetProbe()
	_, err := ResetOneVoterPassword(&withoutKeys, probe.request("root"))
	mustRefuse(t, err, probe, "auth.cluster.pepper")

	if _, err := ResetOneVoterPassword(cfg, newResetProbe().request("root")); err != nil {
		t.Fatalf("the reset with the keystore options: %v", err)
	}
	assertSealed("after the reset")
	tr.start("", "node-a")
	tr.login("node-a", "root", resetNewPassword, 30*time.Second)
}

// TestOfflineResetRefusesAHeldDataDirectoryBeforeAnyPrompt (A2b-8): a server on another
// tcp.listen holds the directory; the driver-port check passes for the reset's own configuration,
// so only the lock catches it.
func TestOfflineResetRefusesAHeldDataDirectoryBeforeAnyPrompt(t *testing.T) {
	tr := oneNode(t, nil)
	other := *tr.nodes["node-a"].cfg
	spare, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	other.TCP.Listen = spare.Addr().String()
	if err := spare.Close(); err != nil {
		t.Fatal(err)
	}

	probe := newResetProbe()
	_, err = ResetOneVoterPassword(&other, probe.request("root"))
	mustRefuse(t, err, probe, lockRefusal)
	tr.login("node-a", "root", rootTestPassword, 30*time.Second)
}

// TestOfflineResetNarrowOpenStartsNoSupervisorAndCommitsOnlyTheAlter (A2b-9): while the reset
// holds its Raft open, no goroutine runs in cluster/wire (the failure detector, the handoff and
// every sweeper live there), and the log and the state grew by exactly the alter.
func TestOfflineResetNarrowOpenStartsNoSupervisorAndCommitsOnlyTheAlter(t *testing.T) {
	tr := oneNode(t, nil)
	tr.stop("node-a")
	baseline := wireGoroutines()
	for deadline := time.Now().Add(10 * time.Second); baseline > 0 && time.Now().Before(deadline); {
		time.Sleep(50 * time.Millisecond)
		baseline = wireGoroutines()
	}

	probe := newResetProbe()
	inside := -1
	probe.during = func() { inside = wireGoroutines() }
	result, err := ResetOneVoterPassword(tr.nodes["node-a"].cfg, probe.request("root"))
	if err != nil {
		t.Fatal(err)
	}
	// A stopped node's goroutines end shortly after Stop, so the settled count is 0; a count that
	// never settled (another test's leftovers) still bounds what the reset may add.
	if inside < 0 || inside > baseline || (baseline == 0 && inside != 0) {
		t.Errorf("%d goroutines run in cluster/wire during the reset, %d before it: a supervisor started", inside, baseline)
	}
	if result.RaftIndex != result.IndexBeforeAlter+1 || result.StateSeqAfter != result.StateSeqBefore+1 {
		t.Errorf("the reset committed more than the alter: index %d to %d, state_seq %d to %d",
			result.IndexBeforeAlter, result.RaftIndex, result.StateSeqBefore, result.StateSeqAfter)
	}
}

// listeningSockets counts the TCP sockets in LISTEN state that this process owns, by matching the
// inodes of its descriptors against /proc/net/tcp and /proc/net/tcp6.
func listeningSockets(t *testing.T) int {
	t.Helper()
	descriptors, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		t.Skipf("no /proc to count listening sockets: %v", err)
	}
	owned := map[string]bool{}
	for _, entry := range descriptors {
		target, err := os.Readlink("/proc/self/fd/" + entry.Name())
		if err == nil && strings.HasPrefix(target, "socket:[") {
			owned[strings.TrimSuffix(strings.TrimPrefix(target, "socket:["), "]")] = true
		}
	}
	count := 0
	for _, table := range []string{"/proc/net/tcp", "/proc/net/tcp6"} {
		contents, err := os.ReadFile(table)
		if err != nil {
			continue
		}
		for _, line := range strings.Split(string(contents), "\n")[1:] {
			fields := strings.Fields(line)
			if len(fields) > 9 && fields[3] == "0A" && owned[fields[9]] {
				count++
			}
		}
	}
	return count
}

// TestOfflineResetBindsNoSocketWhileItHoldsTheLog: while the prompt waits, the narrow open must
// accept no connection at all: a bound loopback port would let any local user speak Raft to a
// node whose log is open for writing.
func TestOfflineResetBindsNoSocketWhileItHoldsTheLog(t *testing.T) {
	tr := oneNode(t, nil)
	tr.stop("node-a")
	before := listeningSockets(t)

	probe := newResetProbe()
	inside := -1
	probe.during = func() { inside = listeningSockets(t) }
	if _, err := ResetOneVoterPassword(tr.nodes["node-a"].cfg, probe.request("root")); err != nil {
		t.Fatal(err)
	}
	if inside != before {
		t.Errorf("%d listening sockets during the reset, %d before it: the open bound a port", inside, before)
	}
}

// TestOfflineResetRefusesAHeldDirectoryThatHoldsASnapshot: once the node has written a snapshot
// (it does after about 128 commits), RaftStateOnDisk answers before it probes the log's file lock,
// and the open then waits for the lock for ever. The lock text must still come, in seconds.
func TestOfflineResetRefusesAHeldDirectoryThatHoldsASnapshot(t *testing.T) {
	tr := oneNode(t, nil)
	if err := tr.qs("node-a").ringNode.TakeRaftSnapshot(); err != nil {
		t.Fatal(err)
	}
	other := *tr.nodes["node-a"].cfg
	spare, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	other.TCP.Listen = spare.Addr().String()
	if err := spare.Close(); err != nil {
		t.Fatal(err)
	}

	type answer struct{ err error }
	done := make(chan answer, 1)
	probe := newResetProbe()
	go func() {
		_, err := ResetOneVoterPassword(&other, probe.request("root"))
		done <- answer{err}
	}()
	select {
	case got := <-done:
		mustRefuse(t, got.err, probe, lockRefusal)
	case <-time.After(20 * time.Second):
		t.Fatal("the reset on a held directory with a snapshot waited 20 s without the lock text")
	}
}

// TestOfflineResetKeepsACommittedResultWhenTheCloseFails: the password changed, so a failure of the
// final close is reported beside the result and never in place of it.
func TestOfflineResetKeepsACommittedResultWhenTheCloseFails(t *testing.T) {
	tr := oneNode(t, nil)
	tr.stop("node-a")
	real := closeResetRaft
	closeResetRaft = func(raft *cluster.Raft) error {
		return errors.Join(raft.Close(), errors.New("disk said no"))
	}
	t.Cleanup(func() { closeResetRaft = real })

	result, err := ResetOneVoterPassword(tr.nodes["node-a"].cfg, newResetProbe().request("root"))
	var closeFailed *ResetClosedError
	if !errors.As(err, &closeFailed) {
		t.Fatalf("a failed close answered %v, want a *ResetClosedError", err)
	}
	if result.User != "root" || result.RaftIndex == 0 {
		t.Errorf("the committed result was dropped: %+v", result)
	}
	if !strings.Contains(err.Error(), "the reset was committed; closing the cluster state failed: ") {
		t.Errorf("the close failure does not say the reset was committed: %v", err)
	}
}

// TestOfflineResetCrashBeforeTheAppendLeavesThePasswordAndTheNodeIntact (A2b-1's crash-stop
// fixture): the proposal dies after its dry run and before the log appends it, as a process killed
// there would leave the log. The node still starts, the old password still logs in, and a second
// reset then works.
func TestOfflineResetCrashBeforeTheAppendLeavesThePasswordAndTheNodeIntact(t *testing.T) {
	tr := oneNode(t, nil)
	tr.stop("node-a")
	cluster.FailProposalsForTest(func() error { return errors.New("process killed before the append") })
	t.Cleanup(func() { cluster.FailProposalsForTest(nil) })

	_, err := ResetOneVoterPassword(tr.nodes["node-a"].cfg, newResetProbe().request("root"))
	if err == nil || !strings.Contains(err.Error(), "process killed before the append") {
		t.Fatalf("the cut proposal answered %v", err)
	}
	cluster.FailProposalsForTest(nil)

	tr.start("", "node-a")
	tr.login("node-a", "root", rootTestPassword, 30*time.Second)
	tr.stop("node-a")
	if _, err := ResetOneVoterPassword(tr.nodes["node-a"].cfg, newResetProbe().request("root")); err != nil {
		t.Fatalf("a reset after the cut one: %v", err)
	}
	tr.start("", "node-a")
	tr.login("node-a", "root", resetNewPassword, 30*time.Second)
}

// dataDirListing is every file under dir with its size and modification time.
func dataDirListing(t *testing.T, dir string) map[string]string {
	t.Helper()
	listing := map[string]string{}
	err := filepath.WalkDir(dir, func(path string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return err
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		listing[path] = fmt.Sprintf("%d %d", info.Size(), info.ModTime().UnixNano())
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return listing
}

// TestARefusedOfflineResetChangesOnlyTheRaftLog: a refusal after the election has run the node's
// Raft (a term, a vote, a no-op and a barrier go into the log), so the log file changes and no
// other file does: no file is created, removed or rewritten outside ring/raft, and the credential
// files are untouched. The log's contents are not read: the claim is about which files change.
func TestARefusedOfflineResetChangesOnlyTheRaftLog(t *testing.T) {
	tr := oneNode(t, nil)
	tr.stop("node-a")
	dataDir := tr.nodes["node-a"].cfg.Storage.DataDir
	before := dataDirListing(t, dataDir)

	probe := newResetProbe()
	_, err := ResetOneVoterPassword(tr.nodes["node-a"].cfg, probe.request("no-such-user"))
	mustRefuse(t, err, probe, "is not in this cluster")
	after := dataDirListing(t, dataDir)

	raftDir := filepath.Join(dataDir, ringDirName, "raft") + string(filepath.Separator)
	for path, was := range before {
		if now, ok := after[path]; (!ok || now != was) && !strings.HasPrefix(path, raftDir) {
			t.Errorf("%s changed or vanished outside ring/raft (%q, was %q)", path, now, was)
		}
	}
	for path := range after {
		if _, ok := before[path]; !ok && !strings.HasPrefix(path, raftDir) {
			t.Errorf("%s was created outside ring/raft", path)
		}
	}
	if after[filepath.Join(raftDir, "raft.db")] == before[filepath.Join(raftDir, "raft.db")] {
		t.Error("the Raft log file did not change: the test no longer sees the election it describes")
	}
}
