package cluster

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/hashicorp/go-hclog"
	hraft "github.com/hashicorp/raft"
	raftboltdb "github.com/hashicorp/raft-boltdb/v2"
	"github.com/hoarddb/hoarddb-server/transport"
)

// Raft tuning fixed by membership Formats 3: a catch-up costs one snapshot
// plus a few dozen entries.
const (
	raftTrailingLogs      = 64
	raftSnapshotThreshold = 128
	raftSnapshotsRetained = 2
	raftApplyTimeout      = 10 * time.Second
	raftStartTimeout      = 15 * time.Second
	raftMaxPool           = 3
)

// afterRaftStreamStart is a test seam: OpenRaft calls it once the Raft listener accepts, before the
// open has read the Raft directory. Nil in production.
var afterRaftStreamStart func()

// betweenAddVoterAndSetVoters is a test seam: PromoteWithin calls it with the id once the library's
// AddVoter has committed and before SET_VOTERS is proposed, with voterMu held. Nil in production.
var betweenAddVoterAndSetVoters func(id string)

// HoldPromotionsForTest makes every PromoteWithin in this process call gate between the library's
// AddVoter and the SET_VOTERS proposal (nil removes it), so a test can hold the window in which the
// library counts a node as a voter and the committed state does not. Public because the harness
// lives in another package; set and clear it while no promotion runs.
func HoldPromotionsForTest(gate func(id string)) {
	betweenAddVoterAndSetVoters = gate
}

// betweenDryRunAndApply is a test seam: proposeNow calls it after the dry run accepted a command and
// before the library appends it, and an error it returns ends the proposal there, as a crash at
// that point would leave the log. Nil in production.
var betweenDryRunAndApply func() error

// FailProposalsForTest makes every proposal in this process return gate's error after its dry run
// and before it is appended (nil removes it). Public because the offline reset's test lives in
// another package; set and clear it while no other proposal runs.
func FailProposalsForTest(gate func() error) { betweenDryRunAndApply = gate }

// RaftConfig opens one node's seat in the cluster state group.
type RaftConfig struct {
	// NodeID is this node's identity in the ring and in the library.
	NodeID string
	// Dir is the node's data directory; the Raft log, stable store and
	// snapshots live under <Dir>/raft.
	Dir string
	// RaiseFormat raises the node's on-disk format marker to the format of version, durably, when
	// it is below it; nil when the node has no format to raise. It runs on the FSM goroutine
	// after CLUSTER_VERSION is durable and before the version is published, and an error keeps
	// the old version published until a later entry's retry succeeds. The marker and its table
	// live in cluster/wire, which imports this package, hence the callback.
	RaiseFormat func(version uint8) error
	// Listener carries the Raft channel. The caller binds it, so a test can
	// use port 0.
	Listener net.Listener
	// StateRange overrides the state-level range this node declares; nil takes the build's
	// (BuildStateRange). Tests use it to stand in for a build at another level.
	StateRange *StateRange
	// DataAddr is this node's data-channel address, written into the ring.
	DataAddr string
	// ClientAddr is where drivers connect to this node, written into the ring beside
	// DataAddr; empty means drivers use DataAddr.
	ClientAddr string
	// Incarnation is this process's incarnation.
	Incarnation int64
	// NodeKey is this node's own ed25519 key, the one its serving certificate carries. Its public
	// half is the key the cluster commits for this node, and a leader signs the ledger entries it
	// proposes with it.
	NodeKey ed25519.PrivateKey
	// Anchor keeps the cluster's anchor key on the node that founds the cluster. Nil keeps it
	// nowhere: the founder signs the genesis record and the key is gone, which only a test wants.
	Anchor AnchorStore
	// Bootstrap is true when no operator join was issued for this node. The
	// node then starts a new cluster, but only when there is no existing
	// state and SeedNodes is empty.
	Bootstrap bool
	// Member says this node runs with cluster.enabled, so it is a member of a cluster (a cluster
	// of one included, which errs on the safe side, as NodeConfig.Cluster does). It only decides
	// what a refused start tells its operator: a member the replace procedure, a single node to
	// keep its directory. False is the safe default: a caller that forgets it never sends a single
	// node to a member's command.
	Member bool
	// SeedNodes is the start-up contact list. It never bootstraps: a seed
	// list means "find the cluster", not "make one".
	SeedNodes []string
	// Logger receives the library's log; nil logs warnings to stderr.
	Logger hclog.Logger
	// HeartbeatTimeout, ElectionTimeout and LeaderLease override the
	// library's one-second defaults when non-zero.
	HeartbeatTimeout, ElectionTimeout, LeaderLease time.Duration
	// Limits bound the connections the Raft channel holds; zero fields take the defaults.
	Limits RaftLimits
	// VerifyKeys binds keys to members: the Raft channel and AdmitPeer admit only a current
	// member whose connection authenticated with the key the cluster committed for the id it
	// claims (Raft.KeyOf), and require the committed cluster id once it exists. A networked node
	// always sets it; without it the handshake rules alone are applied (a test without TLS).
	VerifyKeys bool
	// ClusterIdentity is --cluster-identity: the key id of the anchor whose cluster this node may
	// join. Empty, the node joins the first cluster that admits it and is bound to it from then
	// on.
	ClusterIdentity string
	// AskVoteSignature asks committed voter voter to sign the ledger entry that records this node's
	// own vote, at ledger position position (Raft.SignVoteFor on that voter). A leader the Raft
	// configuration counts and the committed voters do not list yet (the leader that promoted it
	// died between AddVoter and SET_VOTERS) records itself with it; no node signs its own vote.
	// Nil leaves such a leader unrecorded, and ReconcileVoters says so.
	AskVoteSignature func(ctx context.Context, voter string, position int) (LedgerSignature, error)
	// OnBound, when set, is called once when a node that expected no cluster identity binds itself
	// to the one a leader's pushed ledger carried, with that identity, so the server can print it.
	OnBound func(clusterIdentity string)
	// BeforeRegisterMember, when set, runs before a join's REGISTER_MEMBER is proposed; an error it
	// returns stands for a proposal refused after AddJoiner (a leader change, STATE_MOVED three times)
	// and takes the same path as one. A test sets it; a server never does.
	BeforeRegisterMember func(id string) error
	// Dial opens the connection of an outbound Raft stream; nil dials plain TCP. A node
	// that pins TLS, or a harness that injects faults, supplies it so the Raft channel
	// travels the same path as the other three.
	Dial func(addr string, timeout time.Duration) (net.Conn, error)
	// OnApply, when set, is called after every committed command or restored snapshot, from
	// the FSM goroutine with no lock held. It must not block: it wakes whoever watches the
	// committed state.
	OnApply func()
	// ApplyGate, when set, is called with the command kind before every Apply touches the
	// state: a test seam that holds the FSM at a chosen point so a boot can be driven
	// against an unapplied state. Nil in production.
	ApplyGate func(kind byte)
	// Schema, when set, publishes each committed schema_version on this node; nil leaves
	// publication to the caller (a test that has no pairs).
	Schema SchemaPublisher
}

// AnchorStore keeps the cluster's anchor private key on the founder's disk. The anchor signs the
// genesis record and nothing else for admission, so after the founding the key is only kept: a
// later forced recovery is what asks for it.
type AnchorStore interface {
	// Load returns the kept key. A store that holds none returns an error matching fs.ErrNotExist.
	Load() (ed25519.PrivateKey, error)
	// Store keeps key durably: it is on disk when Store returns.
	Store(key ed25519.PrivateKey) error
}

// SchemaPublisher is what the FSM calls when a database's committed schema_version moves.
// *BumpApplier does the publication; the Publish step needs the node's PairSet, so a node
// supplies the pair of them as one value.
type SchemaPublisher interface {
	// Stage records version as the published one when none is recorded. It runs inside the
	// apply, under the state lock, and must not block.
	Stage(dbID uint64, version int64)
	// Publish makes the committed version to the published one, pair by pair. It runs on the
	// FSM goroutine after the state lock is released, and waits for pair locks.
	Publish(dbID uint64, to int64)
	// Forget drops the record of a dropped database.
	Forget(dbID uint64)
	// Note is told of the bucket a committed BUMP_SCHEMA was about, after Publish. It runs on the
	// FSM goroutine with no state lock held and must not wait on a pair lock.
	Note(dbID uint64, to int64, note BumpNote)
}

// Raft is one node's seat in the cluster state group. The library owns who
// votes; the cluster FSM owns who holds data.
type Raft struct {
	cfg    RaftConfig
	fsm    *clusterFSM
	raft   *hraft.Raft
	stream *streamLayer
	// answers is the transport's ledger of counted peer answers (BUG-1202).
	answers *answerLedger
	// refused is the ledger of peers an acceptor turned away for their state range; now is its
	// test clock (nil: time.Now).
	refused refusedLedger
	now     func() time.Time
	// deadRefused paces the WARN line about a dead member that keeps dialling (AdmitPeer): once a
	// minute per member id, bounded by the member count like refused.
	deadRefused refusedLedger
	store       *raftboltdb.BoltStore
	closeOnce   sync.Once
	closeErr    error
	// voterMu is held by Promote and RemoveServer across their two steps (the library's
	// configuration change, then SET_VOTERS), so ReconcileVoters never repairs a change that is
	// still being made and makes the caller's own proposal STATE_MOVED.
	voterMu sync.Mutex
	// orphans are the configured voters with no member row already reported by ReconcileVoters; guarded by voterMu.
	orphans map[string]bool
	// openedVersion is the cluster version the CLUSTER_VERSION marker recorded when this process
	// opened the directory: a lower bound of the version the node applied before it stopped, 0 for a
	// node that never applied one. Set before the stream starts and never written again.
	openedVersion uint8
	// hadState is true when the Raft directory held state before this process opened it.
	hadState bool
	// awaitingAdmission is the BUG-0870 guard's latch: true from an open with no Raft state in join
	// mode until a member admits this node (Admit). While it is true AdmitPeer refuses every channel,
	// the Raft channel included. It lives in memory only: a process that dies before its first Raft
	// write starts held again, and the retried join admits it again.
	awaitingAdmission atomic.Bool
	// openedLastCommand is the index of the last command entry the retained log held when the
	// node opened, 0 when it held none (a snapshot covers the rest). The library restores a
	// snapshot synchronously and applies the rest of the log afterwards, on the FSM goroutine,
	// so until the FSM has applied this index the state a reader sees is an intermediate one.
	openedLastCommand uint64
	// loadGate backs StateLoaded.
	loadGate loadGate
	// declared is the range this node declares (RaftConfig.StateRange, else the build's), read once at
	// open: MinStateLevel scans the release table, and the rules that read it run on every handshake.
	// Range derives what the node advertises from it (StateRange.WritingAt).
	declared StateRange
	// stopHoldWarn ends the goroutine that warns while the node is held below its Min; holdWarnDone
	// closes when it has returned.
	stopHoldWarn chan struct{}
	holdWarnDone chan struct{}
	// joinsMu guards joins: the ids whose join is running on this leader, between the library's
	// AddNonvoter and the end of the registration, so the orphan sweep leaves them alone.
	joinsMu sync.Mutex
	joins   map[string]struct{}
	// diskKeys are the member keys this node's own snapshot and log held when it opened
	// (stateOnDisk): what a restarted member believes of its peers, instead of its restored
	// snapshot's rows, until the cluster reaches it (believesDisk). Written once, before the
	// stream layer accepts its first connection, and only read after.
	diskKeys map[string]string
	// diskLedger and diskAnchor are the trust ledger and the cluster identity of the same state:
	// a pushed ledger must continue the first and be signed by the second. Written with diskKeys.
	diskLedger Ledger
	diskAnchor string
	// pushed is the trust table a leader's pushed ledger established (AcceptPushedLedger), believed
	// before diskKeys until the cluster reaches the node; nil when no ledger was accepted.
	pushed atomic.Pointer[TrustTable]
	// pushMu serialises AcceptPushedLedger, so a push is checked against, and replaces, the one
	// accepted before it in one step; pushedLedger is that accepted ledger.
	pushMu       sync.Mutex
	pushedLedger Ledger
	// pushedBy is the node that pushed pushedLedger. pushConflict is set when a push conflicted
	// with the accepted one (neither continues the other): from then on this node believes no
	// pushed table and takes no push until it is restarted.
	pushedBy     string
	pushConflict bool
	// reachedOnce latches reached: set the first time the applied state commits this node's own
	// row under its own key, and never cleared.
	reachedOnce atomic.Bool
	// boundIdentity is the cluster identity this node bound itself to, from IdentityFileName.
	boundIdentity atomic.Pointer[string]
	// joinKeys are the key ids of the nodes whose join is running on this leader: the key the
	// node's identity connection authenticated with, which the leader must demand of it before the
	// row that carries the key has committed. Guarded by joinsMu and cleared with the mark.
	joinKeys map[string]string
	// cutJoins are the nodes this leader added with AddJoiner whose registration has not committed
	// (it was refused or cut), with the key id each answered with ("" when none was recorded). Such a
	// node holds the Raft state this leader sent it and has no row, which a repeated join must not
	// read as state of a stranger (BUG-0971). One entry per cut join, no per-bucket state; a
	// committed registration clears it. Guarded by joinsMu.
	cutJoins map[string]string
	// beforeOrphanCheck and afterOrphanCheck are test seams on the orphan sweep: the first runs
	// before the sweep takes joinsMu, the second inside it between the check and the removal.
	beforeOrphanCheck, afterOrphanCheck func(id string)
	// afterVoterCount is a test seam: PromoteWithin calls it with the count the cap judged.
	afterVoterCount func(voters int)
	// afterStamp is a test seam: propose calls it with the command's kind between reading the
	// state_seq it stamps and the append, the window in which another command can overtake it.
	afterStamp func(kind byte)
	// stampGate lets recordVoter stamp and append with no other proposal of this leader in
	// flight. Every proposal holds it shared for its dry run, append and commit (ProposeContext);
	// recordVoter takes it exclusively, so it waits for the proposals in flight, stamps on a
	// state nothing can move, and commits before the next proposal starts. A waiting writer
	// stops new readers, so the record cannot be starved. Lock order: voterMu, then stampGate;
	// nothing that holds stampGate takes voterMu or proposes again.
	stampGate sync.RWMutex
	// termReads is the leader's once-per-term barrier behind ReadIndex (raft_readindex.go).
	termReads termReads
	// coverMemo backs covers (raft_readindex.go).
	coverMemo coverMemo
	// barrierCall is the library's Barrier; nil in production. A test substitutes a call the library
	// never answers (BUG-1172).
	barrierCall func(time.Duration) error
	// closing is closed by Close before the library's shutdown, to release waits on its futures.
	closing chan struct{}
}

// applyOutcome is what the FSM returns to the proposer's ApplyFuture:
// rejection is a decision, so the error rides in the response and nothing is
// retried.
type applyOutcome struct {
	applied Result
	err     error
}

// clusterFSM is the library's FSM. Apply is a pure function of the log
// entry: no clock, no I/O.
type clusterFSM struct {
	mu    sync.RWMutex
	state ClusterState
	// onApply wakes the node's watcher after the state moved; nil when nobody watches.
	onApply func()
	// schema publishes committed schema versions; nil publishes nothing.
	schema SchemaPublisher
	// applyGate is a test seam: when set, Apply calls it with the command kind before it touches
	// the state, so a test can hold a committed entry unapplied.
	applyGate atomic.Pointer[func(kind byte)]
	// applied is the index of the last entry Apply finished with. The library's own
	// AppliedIndex moves when a batch is handed to the FSM goroutine, before it is applied.
	applied atomic.Uint64
	// opened is set once the library exists, after the snapshot restore of the open. live is set
	// by the first entry applied, or the first snapshot restored, after that: from then on the
	// state is what the cluster has told this node since it opened. Before it a restarted node's
	// state is its newest snapshot alone, which can be older than its own log (Raft.diskKeys).
	opened, live atomic.Bool
	// diverged is the first committed entry this node refused for a reason other than
	// STATE_MOVED, or found stamped above its own state. Not persisted: a node restarted on a
	// fixed build replays the entry and does not set it. Once set the node snapshots nothing,
	// reports its log as not applied and moves no data.
	diverged atomic.Pointer[Divergence]
	// hideField makes this FSM stand in for an older build that does not read the named body
	// fields (nil in production). Set before the FSM sees an entry.
	hideField func(field string) bool
	// hideState makes this FSM stand in for an older build that does not know the named member
	// state (nil in production): a snapshot that holds one fails to decode here exactly as it
	// does in that build's decoder. Set before the FSM sees a snapshot.
	hideState func(state MemberState) bool
	// logger receives the one line that says a divergence was recorded; nil logs nothing.
	logger hclog.Logger
	// divergedOnce and divergedCh make the channel Raft.Diverged returns: closed by the
	// compare-and-swap that wins the record, so it is closed exactly once. Created lazily
	// because tests build an FSM without a Raft.
	divergedOnce sync.Once
	divergedCh   chan struct{}
	// leaderOf names the leader of a term, or "" when this node does not know it; set once
	// the library exists, so a divergence recorded while it replays names no leader.
	leaderOf atomic.Pointer[func(term uint64) string]
	// levels is the range this node declares: the cluster versions it can run. Zero (an FSM a
	// test builds without a Raft) is the build's range.
	levels StateRange
	// version is the applied cluster version, stored whenever Apply or Restore replaces the
	// state, so the gates read it without the state lock.
	version atomic.Uint32
	// markerDir is the directory that holds the CLUSTER_VERSION marker, "" for an FSM with no
	// directory; markerAt is the version the marker records. Both are touched only before the
	// library starts and on the FSM goroutine.
	markerDir string
	markerAt  uint8
	// raiseFormat is RaftConfig.RaiseFormat; nil raises nothing.
	raiseFormat func(version uint8) error
	// unrunnable is the refusal of a BOOTSTRAP, a SET_CLUSTER_VERSION or a snapshot at a cluster
	// version this node cannot run, when one stopped it; OpenRaft returns it, typed, when the open
	// itself fails on it.
	unrunnable atomic.Pointer[ClusterVersionError]
	// expectedAnchor is the cluster identity this node holds an applied genesis record to, and
	// where that requirement comes from (Raft.expectedIdentity); nil (an FSM a test builds without
	// a Raft) holds it to none. Set before the library starts.
	expectedAnchor func() (keyID, source string)
}

// foreignAnchor refuses a genesis record whose anchor is not the cluster identity this node
// expects: the identity it was started with, bound to, or holds in its own log. A pushed ledger is
// held to that identity (AcceptPushedLedger), and so is what a leader replicates, so a node whose
// Raft channel a peer of another cluster reached never runs that cluster. anchor is the record's key
// id, "" for a state that holds none. nil when the record is the expected one or the node expects
// none.
func (f *clusterFSM) foreignAnchor(anchor string) error {
	if f.expectedAnchor == nil {
		return nil
	}
	want, source := f.expectedAnchor()
	if want == "" || anchor == want {
		return nil
	}
	got := "a state with no genesis record"
	if anchor != "" {
		got = "cluster " + anchor
	}
	return &Error{Code: CodeClusterMismatch, Message: fmt.Sprintf(
		"this node was sent %s, and %s binds it to cluster %s, so it applies nothing more. "+
			"Stop it, move its data directory aside (keep it), start it again on an empty one with --cluster-identity %s, "+
			"then run 'join <node>@<host:port> --key-id <key id>' for it on a member of that cluster", got, source, want, want)}
}

// openFailure is what OpenRaft returns for an open that failed with err: the cluster version
// refusal that stopped the replay, when one did, so the server exits with DivergedExitCode and the
// operator reads the text that names the build to start; err otherwise.
func (f *clusterFSM) openFailure(err error) error {
	if refusal := f.unrunnable.Load(); refusal != nil {
		return fmt.Errorf("%w (%w)", refusal, err)
	}
	return err
}

// levelRange is the range the appliers judge a cluster version against.
func (f *clusterFSM) levelRange() StateRange {
	if f.levels == (StateRange{}) {
		return BuildStateRange()
	}
	return f.levels
}

// afterClusterVersionMarker, when set, runs in followVersion between the CLUSTER_VERSION write and
// the format raise: the seam the order tests read both markers and the published version at. Nil
// in production.
var afterClusterVersionMarker func(version uint8)

// followVersion records the applied cluster version after the state was replaced, raising the
// on-disk markers first when it rose above the published one: (1) CLUSTER_VERSION durably, when
// the marker is below the version; (2) the format raise, whatever step 1 found on disk, so a crash
// between the two writes is finished by the replay rather than skipped; (3) the version is
// published, so nothing gated on it writes a new format into a directory whose markers still say
// the old one. A step that fails is logged and the old version stays published; every later
// applied entry retries (one integer compare per entry), and so does the next open's replay. It
// runs on the FSM goroutine with no lock held. A version at or below the published one is
// published directly: the markers never move down (a replay passes through versions below the one
// the log ends at, its own older snapshot or a BOOTSTRAP, and the markers are a lower bound of
// that final one), while a restored older snapshot still moves the published version down.
func (f *clusterFSM) followVersion(version uint8) {
	if f.markerDir == "" || uint32(version) <= f.version.Load() {
		f.version.Store(uint32(version))
		return
	}
	if version > f.markerAt {
		if err := writeClusterVersionMarker(f.markerDir, version); err != nil {
			f.logMarkerFailure("the cluster version marker was not rewritten; this node keeps the previous cluster version published and retries at the next applied entry or start", version, err)
			return
		}
		f.markerAt = version
	}
	if afterClusterVersionMarker != nil {
		afterClusterVersionMarker(version)
	}
	if f.raiseFormat != nil {
		if err := f.raiseFormat(version); err != nil {
			f.logMarkerFailure("the ring format marker was not raised; this node keeps the previous cluster version published and retries at the next applied entry or start", version, err)
			return
		}
	}
	f.version.Store(uint32(version))
}

// logMarkerFailure logs a marker write that failed in followVersion.
func (f *clusterFSM) logMarkerFailure(line string, version uint8, err error) {
	if f.logger != nil {
		f.logger.Error(line, "cluster_version", version, "error", err)
	}
}

// divergedChan is the channel closed at the first divergence.
func (f *clusterFSM) divergedChan() chan struct{} {
	f.divergedOnce.Do(func() { f.divergedCh = make(chan struct{}) })
	return f.divergedCh
}

// noteDivergence records the first divergence; later ones do not replace it, so the record
// names the entry that started it. It logs text 1 once, closes the channel Raft.Diverged
// returns, and so is the only place the operator of a node that stops reads why.
//
// cause is "ahead stamp", "decode error" or "refusal CODE"; the reason is the refusal's own
// message, which already says what was found.
func (f *clusterFSM) noteDivergence(entry *hraft.Log, kind byte, stateSeq int64, cause, reason string) {
	f.recordDivergence(entry, kind, stateSeq, cause, reason, FatalText)
}

// recordDivergence is noteDivergence with the line it logs made by line from the record and the
// leader of its term.
func (f *clusterFSM) recordDivergence(entry *hraft.Log, kind byte, stateSeq int64, cause, reason string, line func(Divergence, string) string) {
	record := &Divergence{Index: entry.Index, Term: entry.Term, StateSeq: stateSeq, Kind: kind, Reason: reason}
	record.BaseSeq, _ = rawBaseSeq(entry.Data)
	if !f.diverged.CompareAndSwap(nil, record) {
		return
	}
	if f.logger != nil {
		leader := ""
		if known := f.leaderOf.Load(); known != nil {
			leader = (*known)(record.Term)
		}
		f.logger.Error(line(*record, leader), "cause", cause)
	}
	close(f.divergedChan())
}

// noteSnapshotDivergence records a divergence from a snapshot this build cannot read. The record
// has no entry to name; its reason is text 2, which is also what the log line says.
func (f *clusterFSM) noteSnapshotDivergence(text string) {
	f.mu.RLock()
	stateSeq := f.state.StateSeq
	f.mu.RUnlock()
	if !f.diverged.CompareAndSwap(nil, &Divergence{StateSeq: stateSeq, Reason: text}) {
		return
	}
	if f.logger != nil {
		f.logger.Error(text, "cause", "snapshot")
	}
	close(f.divergedChan())
}

// divergedApplyRefusal is the outcome of an entry a flagged node declines to apply.
func divergedApplyRefusal() error {
	return &Error{Code: CodeUnavailable, Message: "this node's cluster state disagrees with the cluster's (see the earlier error), so it applies no more entries. Start it on the build the proposing member runs and keep its data directory"}
}

// refusalCause names a refused entry's cause for the divergence line.
func refusalCause(err error) string {
	var refusal *Error
	if errors.As(err, &refusal) {
		return "refusal " + refusal.Code.String()
	}
	return "refusal"
}

// isStateMoved reports whether err is the one refusal every node makes for a command a
// concurrent command overtook: harmless, and the only refusal a healthy node can see.
func isStateMoved(err error) bool {
	var refusal *Error
	return errors.As(err, &refusal) && refusal.Code == CodeStateMoved
}

func (f *clusterFSM) snapshotState() ClusterState {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.state.clone()
}

// SeedBit reports whether node has the committed SEEDED bit for slot of database db. It reads
// one byte under the read lock instead of cloning the state, as a seed source asks it while
// it decides on a place (BUG-1072). A missing or short row answers false.
func (r *Raft) SeedBit(node string, db int64, slot uint16) bool {
	f := r.fsm
	f.mu.RLock()
	defer f.mu.RUnlock()
	at, found := slices.BinarySearchFunc(f.state.SeedBitmaps, SeedBitmap{Node: node, DBID: db}, compareBitmaps)
	if !found {
		return false
	}
	bits := f.state.SeedBitmaps[at].Bits
	return int(slot/8) < len(bits) && bits[slot/8]&(1<<(slot%8)) != 0
}

// LeaseView is what a lease renewal round reads of the applied state: the state_seq, the state_seq
// of the last lowering of the stop bound, and whether the asking node's own row is serving (active
// or leaving).
type LeaseView struct {
	StateSeq          int64
	PriorStopBoundSeq int64
	SelfServing       bool
}

// LeaseView reads node's lease facts under the read lock instead of cloning the state: the lease
// path asks once per renewal round on every node and once per grant on the leader, and a clone
// copies every member, database and seed bitmap. O(members), no allocation.
func (r *Raft) LeaseView(node string) LeaseView {
	f := r.fsm
	f.mu.RLock()
	defer f.mu.RUnlock()
	view := LeaseView{StateSeq: f.state.StateSeq, PriorStopBoundSeq: f.state.PriorStopBoundSeq}
	for _, member := range f.state.Members {
		if member.ID == node {
			view.SelfServing = member.State == MemberActive || member.State == MemberLeaving
			break
		}
	}
	return view
}

// userView reads the user table, the pepper key id and state_seq under the read lock, sharing the
// committed slices instead of cloning the state: a whole clone copies members, databases and seed
// bitmaps (3.3 MB at 1,000 databases, see dryRunOnce) for a reader that wants none of them.
func (f *clusterFSM) userView() UserView {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return UserView{Users: f.state.Users, Requests: f.state.UserRequests, PepperKID: f.state.PepperKID, DropSeq: f.state.UserDropSeq, StateSeq: f.state.StateSeq}
}

// Apply decodes and applies one committed command.
func (f *clusterFSM) Apply(entry *hraft.Log) any {
	defer f.applied.Store(entry.Index)
	defer f.live.Store(true)
	// A flagged node applies nothing more: a later entry stamped at the frozen state_seq would
	// otherwise be accepted, and the counter could climb back to the cluster's holding another
	// state. Returning a refusal per entry keeps the single FSM goroutine moving, where
	// blocking here would hang snapshots and shutdown. The state is not touched.
	if f.diverged.Load() != nil {
		return applyOutcome{err: divergedApplyRefusal()}
	}
	// The stamp is read from the raw header before the decode, so an entry from a build whose
	// command version this build refuses still proves the disagreement.
	if stamp, ok := rawBaseSeq(entry.Data); ok {
		f.mu.RLock()
		stateSeq := f.state.StateSeq
		f.mu.RUnlock()
		if stamp > uint64(stateSeq) {
			f.noteDivergence(entry, entry.Data[1], stateSeq, "ahead stamp", (&Diverged{BaseSeq: stamp, StateSeq: stateSeq}).Error())
		}
	}
	cmd, err := DecodeCommand(entry.Data)
	if err != nil {
		// Every entry in the log was written by EncodeCommand, so one that does not decode
		// came from another encoder.
		f.mu.RLock()
		stateSeq := f.state.StateSeq
		f.mu.RUnlock()
		var kind byte
		if len(entry.Data) > 1 {
			kind = entry.Data[1]
		}
		f.noteDivergence(entry, kind, stateSeq, "decode error", err.Error())
		return applyOutcome{err: err}
	}
	if gate := f.applyGate.Load(); gate != nil {
		(*gate)(cmd.Kind)
	}
	f.mu.Lock()
	var prior map[int64]int64
	if f.schema != nil && schemaCommand(cmd.Kind) {
		prior = schemaVersions(f.state)
	}
	// Only BOOTSTRAP writes a genesis record; the state before it is kept so a foreign one is undone.
	var beforeBootstrap ClusterState
	if cmd.Kind == CommandBootstrap {
		beforeBootstrap = f.state
	}
	applied, err := f.state.applyCommandWith(cmd, f.hideField, f.levelRange())
	if err == nil && cmd.Kind == CommandBootstrap {
		if refusal := f.foreignAnchor(f.state.AnchorKeyID()); refusal != nil {
			f.state, applied, err = beforeBootstrap, Result{}, refusal
		}
	}
	var unrunnable *ClusterVersionError
	switch {
	case errors.As(err, &unrunnable):
		// A BOOTSTRAP or SET_CLUSTER_VERSION at a version this build cannot run: the 4.4 text is
		// the whole line, since it already names the build to start and the exit status.
		f.unrunnable.CompareAndSwap(nil, unrunnable)
		f.recordDivergence(entry, cmd.Kind, f.state.StateSeq, "cluster version", err.Error(), func(Divergence, string) string { return unrunnable.Error() })
	case err != nil && !isStateMoved(err):
		f.noteDivergence(entry, cmd.Kind, f.state.StateSeq, refusalCause(err), err.Error())
	}
	var moved []schemaMove
	if err == nil && prior != nil {
		moved = f.stageSchema(prior)
	}
	version := f.state.ClusterVersion
	f.mu.Unlock()
	if err == nil {
		f.followVersion(version)
	}
	// The publication waits for pair locks, so it runs with no state lock held: the FSM
	// goroutine holds nothing a writer under a pair lock could need.
	f.publish(moved)
	if err == nil && f.schema != nil && cmd.Kind == CommandBumpSchema {
		f.noteBump(cmd.Body)
	}
	if f.onApply != nil {
		f.onApply()
	}
	return applyOutcome{applied: applied, err: err}
}

// schemaCommand reports whether a command can move a database's schema_version or remove it.
func schemaCommand(kind byte) bool {
	return kind == CommandBumpSchema || kind == CommandCreateDatabase || kind == CommandDropDatabase
}

func schemaVersions(st ClusterState) map[int64]int64 {
	versions := make(map[int64]int64, len(st.Databases))
	for _, row := range st.Databases {
		versions[row.ID] = row.SchemaVersion
	}
	return versions
}

// schemaMove is one database whose committed version differs from the one before the apply:
// to is the new version, and 0 means the database is gone.
type schemaMove struct {
	dbID int64
	to   int64
}

// stageSchema runs under the state lock. For every database whose committed version moved it
// records the version the node was publishing, so no reader ever sees a committed version
// that has no published one behind it, and it returns the moves to publish after unlocking.
func (f *clusterFSM) stageSchema(prior map[int64]int64) []schemaMove {
	var moved []schemaMove
	now := make(map[int64]bool, len(f.state.Databases))
	for _, row := range f.state.Databases {
		now[row.ID] = true
		before, existed := prior[row.ID]
		if !existed {
			before = row.SchemaVersion
		}
		f.schema.Stage(uint64(row.ID), before)
		if row.SchemaVersion != before {
			moved = append(moved, schemaMove{dbID: row.ID, to: row.SchemaVersion})
		}
	}
	for id := range prior {
		if !now[id] {
			moved = append(moved, schemaMove{dbID: id})
		}
	}
	return moved
}

// noteBump tells the publisher which bucket an applied bump was about, after the version is
// published, so a sweep never starts on a node that still fences the old table.
func (f *clusterFSM) noteBump(body []byte) {
	note, ok := ParseBumpNote(body)
	if !ok {
		return
	}
	fields, err := newCommandFields("BUMP_SCHEMA", body)
	if err != nil {
		return
	}
	dbID, err := fields.int64("db_id")
	if err != nil {
		return
	}
	to, err := fields.int64("to")
	if err != nil {
		return
	}
	f.schema.Note(uint64(dbID), to, note)
}

func (f *clusterFSM) publish(moved []schemaMove) {
	for _, move := range moved {
		if move.to == 0 {
			f.schema.Forget(uint64(move.dbID))
			continue
		}
		f.schema.Publish(uint64(move.dbID), move.to)
	}
}

// Snapshot encodes the state now, so the library can keep applying entries
// while Persist writes the file.
func (f *clusterFSM) Snapshot() (hraft.FSMSnapshot, error) {
	// It runs on the FSM goroutine in order with Apply, so the flag is exact at this point: a
	// frozen state is never written, and the refused entry stays in the log for the restart to
	// replay (a snapshot would let the library compact it away).
	if f.diverged.Load() != nil {
		return nil, errors.New("not snapshotting: this node's state disagrees with the cluster's (read the node's log for the line that names the entry)")
	}
	raw, err := EncodeSnapshot(f.snapshotState())
	if err != nil {
		return nil, fmt.Errorf("snapshot cluster state: %w", err)
	}
	return &fileSnapshot{raw: raw}, nil
}

// maxSnapshotBytes bounds a restore read; the state is O(databases + members).
const maxSnapshotBytes = 1 << 28

// Restore replaces the state with a snapshot file. A file that fails its
// magic, version or checksum is refused, and the library falls back to an
// older snapshot or the log.
func (f *clusterFSM) Restore(src io.ReadCloser) error {
	raw, err := io.ReadAll(io.LimitReader(src, maxSnapshotBytes))
	if closeErr := src.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return fmt.Errorf("read snapshot: %w", err)
	}
	st, err := DecodeSnapshot(raw)
	if err == nil {
		err = f.hiddenStateRefusal(st)
	}
	if err != nil {
		// A later build's snapshot can fail the decode on a field this build does not know; its
		// version, the second field, still says which build to run (4.4 check 2), as the open
		// check reads it.
		if version, ok := snapshotClusterVersion(raw); ok {
			if refusal := f.refuseSnapshotVersion(version); refusal != nil {
				return fmt.Errorf("restore snapshot: %w (%w)", refusal, err)
			}
		}
		if phrase, foreign := SnapshotBuildDifference(err); foreign {
			// The leader's retries would leave this node frozen at its old state for good:
			// stop it, as a refused entry does.
			f.noteSnapshotDivergence(snapshotDifferenceText("the snapshot the leader sent", phrase))
		}
		return fmt.Errorf("restore snapshot: %w", err)
	}
	// Check 2: a snapshot at a version this build cannot run stops the node before the state is
	// replaced.
	if refusal := f.refuseSnapshotVersion(st.ClusterVersion); refusal != nil {
		return fmt.Errorf("restore snapshot: %w", refusal)
	}
	if refusal := f.foreignAnchor(st.AnchorKeyID()); refusal != nil {
		// The leader would resend the snapshot for good: stop the node, as a refused entry does.
		f.noteSnapshotDivergence(refusal.Error())
		return fmt.Errorf("restore snapshot: %w", refusal)
	}
	f.mu.Lock()
	previous := f.state
	f.state = st
	var moved []schemaMove
	if f.schema != nil {
		// A database the old state had and the snapshot does not was dropped meanwhile.
		now := make(map[int64]bool, len(st.Databases))
		for _, row := range st.Databases {
			now[row.ID] = true
		}
		for _, row := range previous.Databases {
			if !now[row.ID] {
				moved = append(moved, schemaMove{dbID: row.ID})
			}
		}
		for _, row := range st.Databases {
			f.schema.Stage(uint64(row.ID), row.SchemaVersion)
			moved = append(moved, schemaMove{dbID: row.ID, to: row.SchemaVersion})
		}
	}
	f.mu.Unlock()
	if f.opened.Load() {
		f.live.Store(true)
	}
	f.followVersion(st.ClusterVersion)
	f.publish(moved)
	if f.onApply != nil {
		f.onApply()
	}
	return nil
}

// hiddenStateRefusal is the decoder's refusal of a member state hideState hides, in the words the
// build it stands in for refuses it with; nil in production and for a state that holds none.
func (f *clusterFSM) hiddenStateRefusal(st ClusterState) error {
	if f.hideState == nil {
		return nil
	}
	for _, m := range st.Members {
		if f.hideState(m.State) {
			refusal := differs(stateRefusal("member state %q is not a state: use joining, active, down, leaving or dead", m.State.String()),
				"holds the value %q for member state, which this build does not accept", m.State.String())
			return fmt.Errorf("decode snapshot body: %w", refusal)
		}
	}
	return nil
}

// refuseSnapshotVersion judges a restored snapshot's cluster version and, when this build cannot
// run it, records the refusal that stops the node and returns it. Only the upper bound: the
// version only rises, so a snapshot above Max proves the cluster is past this build. Below Min
// proves nothing, whoever sent the snapshot: the node's own is history its log may have moved
// past, and the leader's is its newest snapshot, not its state now (InstallSnapshot sends the
// stored file, which can predate a finalize indefinitely). The lower bound is judged only by a
// holder of the committed version.
func (f *clusterFSM) refuseSnapshotVersion(version uint8) *ClusterVersionError {
	levels := f.levelRange()
	if version <= levels.Max {
		return nil
	}
	refusal := &ClusterVersionError{Version: version, Range: levels}
	f.unrunnable.CompareAndSwap(nil, refusal)
	f.noteSnapshotDivergence(refusal.Error())
	return refusal
}

// fileSnapshot writes the snapshot file (membership Formats 3: header, ClusterState body, CRC) into
// the library's sink.
type fileSnapshot struct{ raw []byte }

// Persist writes the file, or cancels the sink.
func (s *fileSnapshot) Persist(sink hraft.SnapshotSink) error {
	if _, err := sink.Write(s.raw); err != nil {
		return errors.Join(fmt.Errorf("write snapshot: %w", err), sink.Cancel())
	}
	if err := sink.Close(); err != nil {
		return fmt.Errorf("close snapshot: %w", err)
	}
	return nil
}

// Release has nothing to free: the bytes are already in memory.
func (s *fileSnapshot) Release() {}

// raftTransportConfig is the network transport newRaftTransport builds over stream, for the
// library config conf. The I/O timeout stays raftApplyTimeout, which snapshots and dials take;
// the age of a counted answer is bounded by clampedTransport instead. MaxRPCsInFlight 1 turns
// pipelining off: a pipelined answer does not pass through AppendEntries, and its deadline
// starts when the answer before it was decoded, so its age could not be bounded. The Raft group
// carries cluster metadata only.
func raftTransportConfig(stream hraft.StreamLayer, conf *hraft.Config) *hraft.NetworkTransportConfig {
	return &hraft.NetworkTransportConfig{Stream: stream, MaxPool: raftMaxPool, MaxRPCsInFlight: 1, Timeout: raftApplyTimeout, Logger: conf.Logger}
}

// newRaftTransport is the transport OpenRaft hands the library: the network transport over
// stream, wrapped by clampedTransport with conf's effective HeartbeatTimeout as the answer
// bound. conf must be resolved: hraft.DefaultConfig gives 1 s when the caller sets none.
func newRaftTransport(stream hraft.StreamLayer, conf *hraft.Config) *clampedTransport {
	return newClampedTransport(hraft.NewNetworkTransportWithConfig(raftTransportConfig(stream, conf)), conf.HeartbeatTimeout)
}

// libraryRaftConfig is the hashicorp/raft configuration of a node: the library's defaults (among them the
// 50 ms CommitTimeout, which sets how soon a follower applies an entry after the leader does, and so how
// long a member ahead of a declaration's owner can wait for it), with the node's identity, log bounds and
// the timers cfg sets.
func libraryRaftConfig(cfg RaftConfig) *hraft.Config {
	conf := hraft.DefaultConfig()
	conf.LocalID = hraft.ServerID(cfg.NodeID)
	conf.TrailingLogs, conf.SnapshotThreshold = raftTrailingLogs, raftSnapshotThreshold
	conf.Logger = cfg.Logger
	if cfg.HeartbeatTimeout > 0 {
		conf.HeartbeatTimeout = cfg.HeartbeatTimeout
	}
	if cfg.ElectionTimeout > 0 {
		conf.ElectionTimeout = cfg.ElectionTimeout
	}
	if cfg.LeaderLease > 0 {
		conf.LeaderLeaseTimeout = cfg.LeaderLease
	}
	return conf
}

// OpenRaft opens the stores, the stream layer and the library, and
// bootstraps a new cluster only when both guards allow it.
func OpenRaft(cfg RaftConfig) (*Raft, error) {
	if cfg.NodeID == "" || cfg.Dir == "" || cfg.Listener == nil {
		return nil, fmt.Errorf("open raft: NodeID, Dir and Listener are required")
	}
	if len(cfg.NodeKey) != ed25519.PrivateKeySize {
		return nil, fmt.Errorf("open raft: NodeKey is required: the node's own ed25519 key, whose public half the cluster commits for it")
	}
	if cfg.Logger == nil {
		cfg.Logger = hclog.New(&hclog.LoggerOptions{Name: "raft", Level: hclog.Warn, Output: os.Stderr})
	}
	raftDir := filepath.Join(cfg.Dir, "raft")
	if err := os.MkdirAll(raftDir, 0o700); err != nil {
		return nil, fmt.Errorf("create raft directory %s: %w", raftDir, err)
	}
	store, err := raftboltdb.NewBoltStore(filepath.Join(raftDir, "raft.db"))
	if err != nil {
		return nil, fmt.Errorf("open raft log in %s: %w", raftDir, err)
	}
	snaps, err := hraft.NewFileSnapshotStoreWithLogger(snapshotStoreDir(cfg.Dir), raftSnapshotsRetained, cfg.Logger)
	if err != nil {
		return nil, errors.Join(fmt.Errorf("open snapshot store: %w", err), store.Close())
	}

	node := &Raft{cfg: cfg, fsm: &clusterFSM{schema: cfg.Schema, onApply: cfg.OnApply, logger: cfg.Logger, markerDir: cfg.Dir, raiseFormat: cfg.RaiseFormat}, store: store, closing: make(chan struct{})}
	node.declared = declaredStateRange(cfg)
	node.fsm.levels = node.declared
	node.fsm.expectedAnchor = node.expectedIdentity
	if node.fsm.markerAt, err = readClusterVersionMarker(cfg.Dir); err != nil {
		return nil, errors.Join(err, store.Close())
	}
	node.fsm.divergedChan() // before NewRaft: a Restore or a replayed entry can close it during the open
	if cfg.ApplyGate != nil {
		node.fsm.applyGate.Store(&cfg.ApplyGate)
	}
	// The BUG-0870 guard is decided from the disk before the stream accepts anything: the listener was
	// bound before OpenRaft ran and a leader redials a restarted voter continuously, so a connection
	// can be waiting in the backlog when the stream starts, and an admitted Raft connection is
	// long-lived. Guard one: the library's own record of existing state. Guard two: the operator's
	// intent, and no seed list. A node that loses <Dir>/raft passes guard one, which is why the cluster
	// id travels inside BOOTSTRAP and a second bootstrap is refused CLUSTER_MISMATCH. A node that opens
	// to join with no Raft state cannot tell from its disk whether it is new or a member whose ring
	// directory was moved aside; the second, caught up by the leader as the voter it was, is counted at
	// its old match index (the library never lowers it) and has forgotten its term and vote, so the
	// cluster can lose a committed entry. Its peers are refused until a member's identity request
	// admits it, which only a join (and a replace) sends. Deciding before the start also keeps a
	// restarted member from refusing its leader, during its own open, with the text of a node that
	// holds no state.
	hasState, err := hraft.HasExistingState(store, store, snaps)
	if err != nil {
		return nil, errors.Join(fmt.Errorf("check for existing raft state: %w", err), store.Close())
	}
	node.hadState = hasState
	mayBootstrap := cfg.Bootstrap && len(cfg.SeedNodes) == 0
	node.awaitingAdmission.Store(!mayBootstrap && !hasState)
	// A state whose version is still 0 (the open, before the snapshot is restored, or a log not yet
	// replayed) is judged at the version the marker records (checkStateRange). Read once here, before
	// the stream starts, because the FSM goroutine rewrites markerAt.
	node.openedVersion = node.fsm.markerAt
	// The disk's keys are read before the stream accepts anything: AdmitPeer reads them from the
	// accept goroutines, and a write after start would race those reads. BootstrapCluster below
	// adds a configuration entry only, which stateOnDisk does not read.
	diskMetas, err := snaps.List()
	if err != nil {
		return nil, errors.Join(fmt.Errorf("list the raft snapshots: %w", err), store.Close())
	}
	onDisk := stateOnDisk(snaps, diskMetas, store, node.declared)
	node.diskKeys, node.diskLedger, node.diskAnchor = memberKeyIDs(onDisk), onDisk.TrustLedger(), onDisk.AnchorKeyID()
	if err := node.checkIdentityAtOpen(); err != nil {
		return nil, errors.Join(err, store.Close())
	}
	// Always set: without PeerFingerprint AdmitPeer is the handshake rules and the state-range check.
	hooks := streamHooks{local: node.localIdentity, committedIncarnation: node.committedIncarnation,
		admit: func(h transport.Handshake) error { return node.AdmitPeer(h, false) }}
	node.stream = newStreamLayer(cfg.Listener, hooks, cfg.Limits, cfg.Logger)
	node.stream.dial = cfg.Dial
	node.stream.start()
	if afterRaftStreamStart != nil {
		afterRaftStreamStart()
	}
	// The library's config is resolved before the transport, which reads the effective heartbeat
	// timeout from it.
	conf := libraryRaftConfig(cfg)
	trans := newRaftTransport(node.stream, conf)
	node.answers = &trans.answers

	// The library dials its own configuration, not the committed state, so the seat must be the
	// address peers can reach: the advertised one, else what the listener is bound to.
	ownSeat := hraft.ServerAddress(cfg.DataAddr)
	if ownSeat == "" {
		ownSeat = trans.LocalAddr()
	}
	if err := refuseWildcardSeat(string(ownSeat)); err != nil {
		return nil, errors.Join(err, trans.Close(), store.Close())
	}

	if mayBootstrap && !hasState {
		seat := hraft.Configuration{Servers: []hraft.Server{{
			Suffrage: hraft.Voter, ID: conf.LocalID, Address: ownSeat,
		}}}
		if err := hraft.BootstrapCluster(conf, store, store, snaps, trans, seat); err != nil {
			return nil, errors.Join(fmt.Errorf("bootstrap raft: %w", err), trans.Close(), store.Close())
		}
	}
	if node.openedLastCommand, err = lastCommandIndex(store); err != nil {
		return nil, errors.Join(fmt.Errorf("read the raft log's last command: %w", err), trans.Close(), store.Close())
	}
	metas, err := snaps.List()
	if err != nil {
		return nil, errors.Join(fmt.Errorf("list the raft snapshots: %w", err), trans.Close(), store.Close())
	}
	// Check 4, the second line of defence behind OpenNode's: a directory at a cluster version
	// this build cannot run is refused before the library replays anything, with the text that
	// names the build to start.
	if err := CheckDataDirClusterVersion(cfg.Dir, node.declared); err != nil {
		return nil, errors.Join(err, trans.Close(), store.Close())
	}
	if len(metas) > 0 {
		if err := refuseForeignSnapshot(snaps, metas[0], cfg.Dir, cfg.Member); err != nil {
			return nil, errors.Join(err, trans.Close(), store.Close())
		}
	}
	node.raft, err = hraft.NewRaft(conf, node.fsm, store, store, snaps, trans)
	if err != nil {
		return nil, errors.Join(node.fsm.openFailure(fmt.Errorf("start raft: %w", err)), trans.Close(), store.Close())
	}
	// NewRaft restored the newest snapshot before it returned; a restore from now on is one a
	// leader installed. A snapshot installed in the moment before this store leaves the node on
	// its disk's keys until its next applied entry, which the same leader sends.
	node.fsm.opened.Store(true)
	leaderOf := node.leaderOfTerm
	node.fsm.leaderOf.Store(&leaderOf)
	if mayBootstrap {
		if err := node.commitBootstrap(); err != nil {
			return nil, errors.Join(node.fsm.openFailure(err), node.Close())
		}
	}
	// A refusal met while the open applied its own log (commitBootstrap waits for it on a
	// bootstrapping node) is returned typed, so the server exits 70 with the text.
	if refusal := node.fsm.unrunnable.Load(); refusal != nil {
		return nil, errors.Join(refusal, node.Close())
	}
	node.stopHoldWarn, node.holdWarnDone = make(chan struct{}), make(chan struct{})
	go node.warnWhileHeld()
	return node, nil
}

// refuseForeignSnapshot is the first look at the newest snapshot, before the library is started
// on it. Left to the library, a snapshot this build cannot read is skipped for an older one (and
// the log is then applied onto a state the cluster has moved past), or ends in a panic in
// NewRaft. A snapshot that fails the library's own checksum on Open, or this build's length or
// checksum, is damage and stays the library's; every other refusal is a build difference.
// member decides which step the refusal ends in, because a single node can neither replace the
// node on a member nor start on the build that wrote the snapshot.
// The cost is one read of a state that is O(members x databases), once at start.
func refuseForeignSnapshot(snaps hraft.SnapshotStore, newest *hraft.SnapshotMeta, dir string, member bool) error {
	_, src, err := snaps.Open(newest.ID)
	if err != nil {
		return nil // damage, or a file that is not there: the library reports it
	}
	raw, err := io.ReadAll(io.LimitReader(src, maxSnapshotBytes))
	if closeErr := src.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return nil
	}
	_, err = DecodeSnapshot(raw)
	if phrase, foreign := SnapshotBuildDifference(err); foreign {
		return &ForeignSnapshotError{Text: ownSnapshotText(fmt.Sprintf("this node's newest raft snapshot (%s)", newest.ID), phrase, dir, member)}
	}
	return nil
}

// commitBootstrap proposes BOOTSTRAP when this node is the sole voter and no
// BOOTSTRAP has ever applied. The cluster id is minted here, before the
// proposal, and travels inside it. A node that crashed between the library's
// bootstrap and this commit finds state_seq 0 on restart and finishes the job:
// nothing was ever committed, so no peer can hold another id.
func (r *Raft) commitBootstrap() error {
	conf, err := r.configuration()
	if err != nil {
		return err
	}
	if len(conf.Servers) != 1 || conf.Servers[0].ID != hraft.ServerID(r.cfg.NodeID) {
		return nil
	}
	if err := r.waitForLeadership(); err != nil {
		return err
	}
	if err := r.raft.Barrier(raftApplyTimeout).Error(); err != nil {
		return fmt.Errorf("wait for the log to be applied before bootstrapping: %w", err)
	}
	if r.State().StateSeq != 0 {
		return nil
	}
	var clusterID [16]byte
	if _, err := rand.Read(clusterID[:]); err != nil {
		return fmt.Errorf("mint a cluster id: %w", err)
	}
	self := Member{ID: r.cfg.NodeID, Incarnation: r.cfg.Incarnation, DataAddr: r.cfg.DataAddr, ClientAddr: r.cfg.ClientAddr}
	genesis, genesisSig, err := r.mintGenesis(clusterID, self)
	if err != nil {
		return err
	}
	// The cluster starts at this build's highest level, as CockroachDB's bootstrap does: a new
	// cluster has no older member to wait for.
	if _, err := r.Propose(Command{Version: CommandVersion, Kind: CommandBootstrap, Body: BootstrapBody(clusterID, self, r.declared.Max, genesis, genesisSig)}); err != nil {
		return fmt.Errorf("commit BOOTSTRAP: %w", err)
	}
	return nil
}

// mintGenesis is the founding act: the genesis record that names this cluster, its anchor and
// this node's row, signed by the anchor. The anchor key is kept before the record is proposed, so
// a cluster never exists whose anchor was lost in a crash; a founder that crashed before its
// BOOTSTRAP committed finds the key again and signs with it.
func (r *Raft) mintGenesis(clusterID [16]byte, self Member) (record, signature []byte, err error) {
	anchor, err := r.foundingAnchor()
	if err != nil {
		return nil, nil, err
	}
	founder := TrustRow{ID: self.ID, PublicKey: r.publicKey(), Incarnation: self.Incarnation, DataAddr: self.DataAddr}
	record, err = EncodeGenesis(GenesisRecord{ClusterID: clusterID, AnchorKey: anchor.Public().(ed25519.PublicKey), Rule: GenesisRuleVoters, Founders: []TrustRow{founder}})
	if err != nil {
		return nil, nil, fmt.Errorf("write the genesis record: %w", err)
	}
	return record, SignGenesis(anchor, record), nil
}

// foundingAnchor is the anchor key the genesis record is signed with: the kept one, or a new one
// that is kept first.
func (r *Raft) foundingAnchor() (ed25519.PrivateKey, error) {
	if r.cfg.Anchor != nil {
		kept, err := r.cfg.Anchor.Load()
		if err == nil {
			return kept, nil
		}
		if !errors.Is(err, fs.ErrNotExist) {
			return nil, fmt.Errorf("read the cluster's anchor key: %w", err)
		}
	}
	_, anchor, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return nil, fmt.Errorf("mint the cluster's anchor key: %w", err)
	}
	if r.cfg.Anchor != nil {
		if err := r.cfg.Anchor.Store(anchor); err != nil {
			return nil, fmt.Errorf("keep the cluster's anchor key: %w", err)
		}
	}
	return anchor, nil
}

// publicKey is this node's own public key.
func (r *Raft) publicKey() []byte { return r.cfg.NodeKey.Public().(ed25519.PublicKey) }

// SignEntry is this node's signature over e as the next entry of st's ledger: the one a leader
// puts on the ledger entries it proposes. st must be the state the command is stamped against,
// since the signature names the entry's position.
func (r *Raft) SignEntry(st ClusterState, e LedgerEntry) []LedgerSignature {
	return []LedgerSignature{SignLedgerEntry(r.cfg.NodeKey, r.cfg.NodeID, st.ClusterID, len(st.Ledger), e)}
}

// proposeSigned is propose for a command that appends ledger entry e: the body is built around
// this node's signature, which names the ledger position of the state the command is stamped
// against, so a command stamped again after STATE_MOVED is signed again for the state it now meets.
func (r *Raft) proposeSigned(kind byte, e LedgerEntry, body func(sigs []LedgerSignature) []byte) (Result, error) {
	var result Result
	var err error
	for range proposeStamps {
		result, err = r.stampAndPropose(kind, func(st ClusterState) []byte { return body(r.SignEntry(st, e)) })
		if !isStateMoved(err) {
			break
		}
	}
	return result, err
}

// proposeVoter commits SET_VOTERS for id, signed by this leader.
func (r *Raft) proposeVoter(id string, voting bool) (Result, error) {
	return r.proposeSigned(CommandSetVoters, LedgerEntry{Kind: LedgerVoter, ID: id, Voting: voting}, func(sigs []LedgerSignature) []byte {
		return SetVotersBody(id, voting, sigs)
	})
}

func (r *Raft) waitForLeadership() error {
	deadline := time.Now().Add(raftStartTimeout)
	for r.raft.State() != hraft.Leader {
		if time.Now().After(deadline) {
			return fmt.Errorf("node %s did not become leader of its own single-node group within %s: check that its data directory %s is not shared with another process", r.cfg.NodeID, raftStartTimeout, r.cfg.Dir)
		}
		time.Sleep(5 * time.Millisecond)
	}
	return nil
}

func (r *Raft) configuration() (hraft.Configuration, error) {
	future := r.raft.GetConfiguration()
	if err := future.Error(); err != nil {
		return hraft.Configuration{}, fmt.Errorf("read the raft configuration: %w", err)
	}
	return future.Configuration(), nil
}

// StateSeq is the state_seq of the committed state this node has applied: one lock-free
// read for a watcher that only needs to know whether the state moved.
func (r *Raft) StateSeq() int64 {
	r.fsm.mu.RLock()
	defer r.fsm.mu.RUnlock()
	return r.fsm.state.StateSeq
}

// AwaitLogApplied returns once this node is the leader and its state machine has applied every
// entry its log held when the term began, or the reason it cannot before ctx ends. A member that
// is alone has nobody to ask how far the cluster got, and after a restart it holds its committed
// log unapplied until it has elected itself and committed the term's first entry (BUG-1112).
func (r *Raft) AwaitLogApplied(ctx context.Context) error {
	for !r.IsLeader() {
		select {
		case <-ctx.Done():
			return fmt.Errorf("%s is not yet the leader of its group: %w", r.cfg.NodeID, ctx.Err())
		case <-time.After(5 * time.Millisecond):
		}
	}
	_, err := r.awaitTermApplied(ctx)
	return err
}

// MemberAddr is the internode address the cluster committed for member id.
func (r *Raft) MemberAddr(id string) (string, bool) {
	r.fsm.mu.RLock()
	defer r.fsm.mu.RUnlock()
	if i, ok := r.fsm.state.memberIndex(id); ok {
		return r.fsm.state.Members[i].DataAddr, true
	}
	return "", false
}

// DialAddr is the address a peer connection to member id is made at: MemberAddr, but not for a
// member that was removed. A removed row is kept as a tombstone, and its address would let any
// sender with a pending message for the member create a pooled connection again after the
// removal closed them.
func (r *Raft) DialAddr(id string) (string, bool) {
	r.fsm.mu.RLock()
	defer r.fsm.mu.RUnlock()
	if i, ok := r.fsm.state.memberIndex(id); ok && r.fsm.state.Members[i].State != MemberRemoved {
		return r.fsm.state.Members[i].DataAddr, true
	}
	return "", false
}

// PeerIDs lists the ids of every committed member that was not removed: the ones a notice or a
// probe may still be sent to.
func (r *Raft) PeerIDs() []string {
	r.fsm.mu.RLock()
	defer r.fsm.mu.RUnlock()
	ids := make([]string, 0, len(r.fsm.state.Members))
	for _, m := range r.fsm.state.Members {
		if m.State != MemberRemoved {
			ids = append(ids, m.ID)
		}
	}
	return ids
}

// MemberIDs lists the ids of every committed member.
func (r *Raft) MemberIDs() []string {
	r.fsm.mu.RLock()
	defer r.fsm.mu.RUnlock()
	ids := make([]string, len(r.fsm.state.Members))
	for i, m := range r.fsm.state.Members {
		ids[i] = m.ID
	}
	return ids
}

// Identity is what this node says about itself in a handshake: its id, incarnation and
// the committed cluster id, epoch and state_seq.
func (r *Raft) Identity() transport.Handshake {
	id := r.localIdentity()
	return id.Range.Stamp(transport.Handshake{
		NodeID: id.NodeID, Incarnation: id.Incarnation, ClusterID: id.ClusterID, Epoch: id.Epoch, StateSeq: id.StateSeq,
		SentAtNs: time.Now().UnixNano(),
	})
}

// ClusterVersion is the cluster version of the state this node has applied, 0 when it holds no
// state. It is the applied version, not the committed one: a lagging node writes the older
// vocabulary, which every member reads.
func (r *Raft) ClusterVersion() uint8 { return uint8(r.fsm.version.Load()) }

// declaredStateRange is the range a node opened with cfg declares: the override, else the build's.
func declaredStateRange(cfg RaftConfig) StateRange {
	if cfg.StateRange != nil {
		return *cfg.StateRange
	}
	return BuildStateRange()
}

// Range is the state-level range this node advertises in a handshake and holds peers to: what it
// declares, with Writes derived from the cluster version it has applied (StateRange.WritingAt). It
// reads the published version, never the state's, so a node whose format marker could not be raised
// still writes the version its markers say.
func (r *Raft) Range() StateRange { return r.declared.WritingAt(r.ClusterVersion()) }

// heldBelowMin reports whether this node holds a state at a cluster version below its own Min: a
// build that was upgraded past a release the cluster never finalized. It cannot act at that
// version, so it serves nothing (LoadedNow) and refuses a leader writing below its Min until the
// cluster's entries bring it to Min. A node that holds no state (version 0) is not held.
func (r *Raft) heldBelowMin() bool {
	version := r.ClusterVersion()
	return version > 0 && version < r.declared.Min
}

// CheckPeer applies the handshake rules to a peer on any channel: a different cluster id
// when both sides know theirs, or an incarnation older than the committed one, is refused.
func (r *Raft) CheckPeer(hello transport.Handshake) error { return r.stream.checkIdentity(hello) }

// AdmitPeer is the admission of a node that binds keys to members (RaftConfig.VerifyKeys). The
// peer must authenticate with the key the cluster committed for the id it claims (KeyOf);
// once this node knows the cluster id the peer must carry the same non-zero id; and the
// peer must be a committed member. needState is true for the data, control and seed channels,
// which a node that has applied no cluster state yet does not serve and which refuse a member
// whose row is dead; the Raft channel takes the leader that is adding a joiner on the strength
// of its key alone, and takes a dead member, which is still a voter (see below).
// Without VerifyKeys it is the handshake rules only.
func (r *Raft) AdmitPeer(hello transport.Handshake, needState bool) error {
	if err := r.stream.checkIdentity(hello); err != nil {
		return err
	}
	// Before the key branch, so a node without VerifyKeys (the development mode) is held as well.
	if r.awaitingAdmission.Load() {
		return r.notAdmittedRefusal(hello)
	}
	if r.cfg.VerifyKeys {
		if err := r.checkKey(hello); err != nil {
			return err
		}
	}
	if err := r.checkStateRange(hello); err != nil {
		return err
	}
	if !r.cfg.VerifyKeys {
		return nil
	}
	r.fsm.mu.RLock()
	local, members := r.fsm.state.ClusterID, len(r.fsm.state.Members)
	var row Member
	at, isMember := r.fsm.state.memberIndex(hello.NodeID)
	if isMember {
		row = r.fsm.state.Members[at]
	}
	r.fsm.mu.RUnlock()
	if members == 0 {
		if needState {
			return fmt.Errorf("refused %s: this node has joined no cluster yet and serves only the Raft channel until its leader reaches it", hello.NodeID)
		}
		return nil
	}
	if local != ([16]byte{}) && hello.ClusterID != local {
		return &Error{Code: CodeClusterMismatch, Message: CodeClusterMismatch.Text(CondClusterMismatch, map[string]string{
			"node": hello.NodeID, "node_cluster": fmt.Sprintf("%x", hello.ClusterID[:4]), "this_cluster": fmt.Sprintf("%x", local[:4]), "seed_addr": r.cfg.DataAddr,
		})}
	}
	if !isMember {
		return notAMemberRefusal(hello.NodeID)
	}
	// Only now, on the row the lookup found: a joiner has no row on a node that has not applied its
	// registration yet, and it must get the answer above, not this one.
	//
	// Not on the Raft channel. A dead member stays in the Raft configuration until a removal takes
	// it out, so the leader still replicates to it and counts its acknowledgements. Refusing the
	// connections it opens would cut it one way: it could acknowledge an entry and never ask for a
	// vote, and when the leader then stops, the dead voter holds the longest log and no member can
	// be elected, with a majority of processes running and no leader for replace-node to run on.
	if row.State == MemberDead && needState {
		refusal := deadMemberRefusal(row)
		r.logDeadRefusal(hello, refusal, members)
		return refusal
	}
	// A removed member is refused on every channel, the Raft channel included: unlike a dead one
	// it votes for nothing, so there is no election it could be needed for.
	if row.State == MemberRemoved {
		refusal := removedMemberRefusal(row)
		r.logDeadRefusal(hello, refusal, members)
		return refusal
	}
	return nil
}

// removedMemberRefusal is the answer to a member whose committed row is removed: it is out of the
// cluster under that incarnation, and comes back only as a new registration.
func removedMemberRefusal(row Member) error {
	return errors.New(strings.NewReplacer("<node>", row.ID, "<addr>", row.DataAddr).Replace(
		"refused <node>: it was removed from this cluster. Stop <node>, start it on an empty ring directory, " +
			"then run 'join <node>@<addr> --key-id <key id>' on any member; it pulls the data it owns from the other copies"))
}

// logDeadRefusal writes the refusal of a dead member to this node's log: the channel servers
// close a refused connection without a word, and this log is where the operator of a healthy
// member reads the statement that brings the dead one back. A dead member that still runs
// redials for as long as it is up, so the line is a WARN once a minute per member and DEBUG
// between.
func (r *Raft) logDeadRefusal(hello transport.Handshake, refusal error, members int) {
	now := time.Now
	if r.now != nil {
		now = r.now
	}
	channel := transport.Channel(hello.Channel).String()
	if r.deadRefused.note(RefusedPeer{NodeID: hello.NodeID, Channel: channel, At: now()}, members) {
		r.stream.log.Warn(refusal.Error(), "channel", channel)
		return
	}
	r.stream.log.Debug(refusal.Error(), "channel", channel)
}

// deadMemberRefusal is the answer to a member whose committed row is dead. Its incarnation is the
// row's own when its process never stopped (a partition that outlasted dead_ms), so the incarnation
// check passes it; the dead state is terminal until replace-node commits it joining again, and the
// node needs no inbound connection before that commit (the leader asks it on the identity channel).
func deadMemberRefusal(row Member) error { return errors.New(DeadRefusalText(row)) }

// DeadRefusalText is deadMemberRefusal as text. The dead member's own node writes this same
// sentence to its log once it applies its own dead row (BUG-1115): a refused connection is closed
// at the handshake, so the sentence never reaches the refused node, and its operator would read a
// node that serves nothing with no way forward. One wording, so the member's log and the members'
// logs of one incident say the same thing.
func DeadRefusalText(row Member) string {
	return strings.NewReplacer("<node>", row.ID, "<addr>", row.DataAddr).Replace(
		"refused <node>: it is dead and must be re-admitted. Stop <node>, move its ring directory aside (keep it) and start it on an empty ring directory, " +
			"then run 'replace-node <node> --with <node>@<addr> --key-id <key id>' on any member; it pulls the data it owns from the other copies")
}

// notAMemberRefusal is the answer to a node id no committed row names.
func notAMemberRefusal(id string) error {
	return fmt.Errorf("refused %s: it is not a member of this cluster. Run 'join %s@<host:port> --key-id <key id>' on the leader, then retry", id, id)
}

// checkKey refuses a connection whose key is not the one this node holds for the node id it
// claims. An id no row names is answered as a non-member, here and not later, so the refusal
// ledger that follows is keyed only by ids whose key was checked.
func (r *Raft) checkKey(hello transport.Handshake) error {
	want, known := r.KeyOf(hello.NodeID)
	if !known {
		r.fsm.mu.RLock()
		members := len(r.fsm.state.Members)
		var removed Member
		isRemoved := false
		if at, ok := r.fsm.state.memberIndex(hello.NodeID); ok && r.fsm.state.Members[at].State == MemberRemoved {
			removed, isRemoved = r.fsm.state.Members[at], true
		}
		r.fsm.mu.RUnlock()
		if isRemoved {
			// The removal revoked the key, so it is unknown here; the answer is still the removal's.
			refusal := removedMemberRefusal(removed)
			r.logDeadRefusal(hello, refusal, members)
			return refusal
		}
		if members > 0 {
			return notAMemberRefusal(hello.NodeID)
		}
		return &Error{Code: CodeClusterMismatch, Message: fmt.Sprintf(
			"refused connection from %q: this node has joined no cluster yet, so it cannot tell it from a stranger. "+
				"Run 'join %s@<host:port> --key-id <key id>' on a member of the cluster, with the key id this node printed on its start-up line", hello.NodeID, r.cfg.NodeID)}
	}
	// An empty fingerprint is no key: a connection that authenticated with nothing must never
	// equal a source that recorded nothing.
	if hello.PeerFingerprint == "" || want == "" || want != hello.PeerFingerprint {
		return &Error{Code: CodeClusterMismatch, Message: fmt.Sprintf(
			"refused connection from %q: it authenticated with key %s, and the key this node holds for that node id is %s. "+
				"A member that comes back with another key is re-admitted with 'replace-node %s --with %s@<host:port> --key-id <key id>'", hello.NodeID, hello.PeerFingerprint, want, hello.NodeID, hello.NodeID)}
	}
	return nil
}

// AdmitIdentity is the admission of the identity channel: the key alone. The caller must
// authenticate with the key this node holds for the node id it claims, and nothing else is asked
// of it, because the node is asked who it is precisely when it belongs to no cluster, or to
// another one, and must still be able to say so.
//
// Without VerifyKeys there is no key to hold the caller to, so any caller is admitted and the
// claimed id is not checked, exactly as AdmitPeer does. That is the development mode only: a
// networked node refuses to open without TLS unless ClusterOptions.InsecureTestOnly is set
// (cluster/wire:OpenNode), so production never reaches it.
//
// A node the cluster has not reached since it opened (Receptive: a joiner, or a restarted member)
// also admits a key it does not know, here and on no other channel: the leader that joins it, or
// that cannot reach it, pushes the cluster's ledger in its request, and the request is answered
// only once that ledger names the caller with this key (wire.Node.serveIdentity). No other node
// answers a key it does not know.
func (r *Raft) AdmitIdentity(hello transport.Handshake) error {
	if !r.cfg.VerifyKeys {
		return nil
	}
	if r.IdentityVerified(hello) || r.Receptive() && hello.PeerFingerprint != "" {
		return nil
	}
	return &Error{Code: CodeClusterMismatch, Message: fmt.Sprintf(
		"refused the identity request of %q: it authenticated with key %s, which is not a key this node holds for that node id, and node %s answers only its own cluster's members",
		hello.NodeID, hello.PeerFingerprint, r.cfg.NodeID)}
}

// IdentityVerified reports whether hello authenticated with the key this node holds for the id it
// claims (always true without VerifyKeys).
func (r *Raft) IdentityVerified(hello transport.Handshake) bool {
	if !r.cfg.VerifyKeys {
		return true
	}
	want, known := r.KeyOf(hello.NodeID)
	return known && hello.PeerFingerprint != "" && want == hello.PeerFingerprint
}

// IsLeader reports whether this node is the Raft leader now.
func (r *Raft) IsLeader() bool { return r.raft.State() == hraft.Leader }

// Term is this node's current Raft term, 0 when the library does not report one.
func (r *Raft) Term() uint64 {
	term, err := strconv.ParseUint(r.raft.Stats()["term"], 10, 64)
	if err != nil {
		return 0
	}
	return term
}

// VerifyLeader runs the leader's quorum round and returns how long it took. A node that
// is not the leader, or that cannot reach a quorum, gets the error.
func (r *Raft) VerifyLeader() (time.Duration, error) {
	began := time.Now()
	if err := r.raft.VerifyLeader().Error(); err != nil {
		return 0, fmt.Errorf("confirming that %s still leads: %w", r.cfg.NodeID, err)
	}
	if err := r.confirmVoterMajority(began); err != nil {
		return 0, fmt.Errorf("confirming that %s still leads: %w", r.cfg.NodeID, err)
	}
	return time.Since(began), nil
}

// Leader returns the node id of the leader this node knows, or empty when there is none.
func (r *Raft) Leader() string {
	_, id := r.raft.LeaderWithID()
	return string(id)
}

// TakeSnapshot makes the library snapshot the FSM now and waits for it: a test seam for a boot
// that restores a snapshot with no command after it.
func (r *Raft) TakeSnapshot() error { return r.raft.Snapshot().Error() }

// LogHandedToFSM reports whether the library has handed every command the log held at open to
// the FSM goroutine (its AppliedIndex moves on the hand-over, before the apply). It is weaker
// than LogApplied and is the driver's fallback when the FSM can never reach that index.
func (r *Raft) LogHandedToFSM() bool { return r.raft.AppliedIndex() >= r.openedLastCommand }

// LogApplied reports whether the FSM has applied every command the node's own log held when
// it opened, counting the restored snapshot's index as applied (a snapshot at the tip of the
// log restarted with no command after it reaches Apply for nothing), and is false on a diverged node whatever it applied. Until then State and StateSeq describe an intermediate state of a log being
// re-applied (a database not created yet, a member not yet active), and a decision taken
// from it would be taken against a cluster that never existed; a restarted node that
// reconciles against such a state retires every pair of a database the state does not
// hold yet.
func (r *Raft) LogApplied() bool {
	return r.fsm.diverged.Load() == nil && r.appliedFloor() >= r.openedLastCommand
}

// AppliedCommitted reports whether this node has applied every committed entry that could change
// what exists: the last command at or below the commit index the leader last told it. Only a
// command creates or drops a database or a bucket, so a configuration entry or a no-op above the
// FSM's position cannot hide one and must not make a settled node look behind. A commit index of
// 0 means the node has heard no leader and has no position to judge by, which is not current. A
// log read that fails or runs past its scan bound is not current either, nor is a diverged node:
// the answer errs toward "may be behind" (covers).
func (r *Raft) AppliedCommitted() bool {
	commit := r.raft.CommitIndex()
	return commit != 0 && r.covers(commit)
}

// AppendWithoutDryRun appends raw command bytes to the log exactly as a leader of another build
// would, with no dry run, and waits for the entry to commit and apply. A refusal by the FSM is
// not an error here: it is what the committed entry did. It exists so tests in this and the wire
// package can commit an entry this build refuses. It is exported only because a _test.go helper
// here would be invisible to the wire tests; TestNoProductionFileCallsAppendWithoutDryRun fails
// if any non-test file calls it.
func (r *Raft) AppendWithoutDryRun(raw []byte) error {
	return r.raft.Apply(raw, raftApplyTimeout).Error()
}

// Diverged returns a channel closed, once, when this node records its first divergence. The
// server layer selects on it next to its signal channel and exits; a divergence recorded while
// OpenRaft replayed the log is already closed when OpenRaft returns.
func (r *Raft) Diverged() <-chan struct{} { return r.fsm.divergedChan() }

// leaderOfTerm is the id of the leader of term when this node knows it: the leader it sees
// now, and only while the library is still in that term. A different term has a different
// leader, and naming the wrong one would send the operator to the wrong node.
func (r *Raft) leaderOfTerm(term uint64) string {
	if r.raft.Stats()["term"] != strconv.FormatUint(term, 10) {
		return ""
	}
	return r.Leader()
}

// IsDiverged reports whether this node refused a committed entry the leader that stamped it
// cannot have appended, or met one stamped above its own state: it and that leader disagree
// about the cluster state. While true the node snapshots nothing, reports LogApplied false,
// proposes nothing and runs no seed pass, so a frozen state is never used to retire a pair.
func (r *Raft) IsDiverged() bool { return r.fsm.diverged.Load() != nil }

// Divergence is the record of the first entry that set the flag, and false when none has.
func (r *Raft) Divergence() (Divergence, bool) {
	record := r.fsm.diverged.Load()
	if record == nil {
		return Divergence{}, false
	}
	return *record, true
}

// stateOnDisk is the state this node's own disk describes: its newest snapshot with the command
// entries of its retained log applied on top. Its member keys are diskKeys. A restarted member needs
// it because the library applies nothing after a restart until a leader tells it what is
// committed, and the leader's connection must be verified before that: without it a member that
// was started with no peer key could never be reached again. The entries past the last committed
// one are included; they passed their leader's dry run, a later leader may still discard them,
// and the table is believed only until the cluster reaches the node (believesDisk), when the
// committed rows take over (KeyOf). It is believed over the restored snapshot's rows, not only
// when there is no snapshot: the library restores the snapshot at open, and a member joined or a
// row removed after it is in the log alone.
//
// It is a best effort by design: a snapshot or an entry that does not read or apply is skipped,
// since the library reports damage itself and a refused entry changed nothing when it was first
// applied either. The result then names fewer members, and those peers are refused until an
// entry is applied. Cost: one pass over the retained log at open, at most the snapshot threshold
// plus the trailing entries; nothing per bucket.
func stateOnDisk(snaps hraft.SnapshotStore, metas []*hraft.SnapshotMeta, store *raftboltdb.BoltStore, levels StateRange) ClusterState {
	var replayed ClusterState
	from := uint64(1)
	if len(metas) > 0 {
		if _, src, err := snaps.Open(metas[0].ID); err == nil {
			raw, readErr := io.ReadAll(io.LimitReader(src, maxSnapshotBytes))
			closeErr := src.Close()
			if st, decodeErr := DecodeSnapshot(raw); readErr == nil && closeErr == nil && decodeErr == nil {
				replayed, from = st, metas[0].Index+1
			}
		}
	}
	first, firstErr := store.FirstIndex()
	last, lastErr := store.LastIndex()
	if firstErr != nil || lastErr != nil {
		return replayed
	}
	for index := max(first, from); index <= last && index > 0; index++ {
		var entry hraft.Log
		if store.GetLog(index, &entry) != nil || entry.Type != hraft.LogCommand {
			continue
		}
		cmd, err := DecodeCommand(entry.Data)
		if err != nil {
			continue
		}
		// A refusal here is the refusal the entry met when it was applied: it changed nothing then.
		if _, err := replayed.applyCommandWith(cmd, nil, levels); err != nil {
			continue
		}
	}
	return replayed
}

// memberKeyIDs is the key id of every member of st that has a key.
func memberKeyIDs(st ClusterState) map[string]string {
	keys := make(map[string]string, len(st.Members))
	for _, m := range st.Members {
		// A removed row stays as a record, and its key is revoked: it is believed nowhere.
		if len(m.PublicKey) != 0 && m.State != MemberRemoved {
			keys[m.ID] = KeyID(m.PublicKey)
		}
	}
	return keys
}

// checkIdentityAtOpen reads the identity this node is bound to and refuses an open whose
// --cluster-identity names another cluster than the one its log or its binding holds.
func (r *Raft) checkIdentityAtOpen() error {
	bound, err := readBoundIdentity(r.cfg.Dir)
	if err != nil {
		return err
	}
	if bound != "" {
		r.boundIdentity.Store(&bound)
	}
	want := r.cfg.ClusterIdentity
	if want == "" {
		return nil
	}
	parsed, err := transport.ParseFingerprint(want)
	if err != nil {
		return fmt.Errorf("--cluster-identity %q is not a key id: %w. Copy it from the 'cluster identity' line a member prints at start-up, in the form SHA256:<hex>", want, err)
	}
	r.cfg.ClusterIdentity = parsed
	for _, held := range []struct{ keyID, source string }{{r.diskAnchor, "its own log"}, {bound, IdentityFileName}} {
		if held.keyID != "" && held.keyID != parsed {
			return &Error{Code: CodeClusterMismatch, Message: fmt.Sprintf(
				"node %s was started with --cluster-identity %s, and %s binds it to cluster %s. Start it with --cluster-identity %s, or, to move it to the other cluster, stop it, move its data directory aside (keep it) and start it on an empty one",
				r.cfg.NodeID, parsed, held.source, held.keyID, held.keyID)}
		}
	}
	return nil
}

// lastCommandIndex is the index of the last command entry in the retained log, 0 when the
// log holds none; configuration and no-op entries never reach the FSM, so they are not
// what the FSM's applied index is compared against. The scan runs backwards from the end
// and stops at the first command, which is the last entry or close to it.
func lastCommandIndex(store *raftboltdb.BoltStore) (uint64, error) {
	last, err := store.LastIndex()
	if err != nil {
		return 0, err
	}
	first, err := store.FirstIndex()
	if err != nil {
		return 0, err
	}
	for index := last; index >= first && index > 0; index-- {
		var entry hraft.Log
		if err := store.GetLog(index, &entry); err != nil {
			if errors.Is(err, hraft.ErrLogNotFound) {
				// A hole between the first and the last index: answering 0 would let the seed
				// driver reconcile against an intermediate state, so the open refuses instead.
				return 0, fmt.Errorf("the raft log holds indexes %d to %d but index %d is missing: the log's tail was compacted while this read scanned it, or the log is damaged. Retry; if the node will not start with this error, keep its data directory (at replication factor 1 it may hold the only copy of the data) and do not delete it", first, last, index)
			}
			return 0, err
		}
		if entry.Type == hraft.LogCommand {
			return index, nil
		}
	}
	return 0, nil
}

// Restarted reports whether this process opened a Raft directory that already held
// state, that is, whether a previous process of this node had joined a cluster. A first
// boot, bootstrap or join, is false: its first epoch is not one it missed. A restarted
// node may own a pair by a move it never saw, so it must not serve that pair on trust
// (BUG-0743).
func (r *Raft) Restarted() bool { return r.hadState }

// DiskAnchorKeyID is the cluster identity this node's own directory recorded when it opened:
// the anchor of its newest snapshot with the log entries above it applied, "" when the
// directory held no cluster state. It is what a start-up line prints for a restarted founder
// whose live state has not loaded yet, when State().AnchorKeyID() is still empty (BUG-1122).
func (r *Raft) DiskAnchorKeyID() string { return r.diskAnchor }

// HoldsState reports whether this node holds Raft state that no member of the cluster it would join
// has vouched for: a restart, an applied state_seq, a raised term or a log entry. The join's identity
// gate refuses an unregistered node for which it is true.
//
// The term and the log are read live, not at open: a removed member can reach a node's Raft channel
// after it opened and leave only a raised term, or entries it has not committed, with nothing
// applied. A node nobody has reached stays at term 0 with an empty log, because the library does not
// campaign from outside its configuration.
func (r *Raft) HoldsState() bool {
	return r.hadState || r.fsm.snapshotState().StateSeq > 0 || r.Term() > 0 || r.raft.LastIndex() > 0
}

// Admit ends the BUG-0870 guard's hold: from now on AdmitPeer judges peers by the usual rules, so the
// leader that is adding this node can replicate to it. wire.Node.serveIdentity calls it for an
// identity request with the admit bit, which only a member's join (or replace) of this node sends.
// It is a no-op for a node that was never held.
func (r *Raft) Admit() { r.awaitingAdmission.Store(false) }

// ConfiguredVoter reports whether the library's Raft configuration counts id as a voter. Promotion
// changes the configuration before it commits SET_VOTERS, so a node can vote here while the committed
// voters list does not name it yet; a check that must not miss a voter reads both.
func (r *Raft) ConfiguredVoter(id string) (bool, error) {
	conf, err := r.configuration()
	if err != nil {
		return false, err
	}
	for _, server := range conf.Servers {
		if string(server.ID) == id {
			return server.Suffrage == hraft.Voter, nil
		}
	}
	return false, nil
}

// AwaitingAdmission reports whether this node opened to join with no Raft state and no member has
// admitted it yet, so it refuses every peer connection.
func (r *Raft) AwaitingAdmission() bool { return r.awaitingAdmission.Load() }

// notAdmittedRefusal is the text of a peer connection refused while the node waits for admission. The
// node cannot tell a new node from a member that lost its data, so it names the statement for each
// (BUG-0870).
func (r *Raft) notAdmittedRefusal(hello transport.Handshake) error {
	return errors.New(strings.NewReplacer("<peer>", hello.NodeID, "<channel>", transport.Channel(hello.Channel).String(), "<node>", r.cfg.NodeID, "<addr>", r.cfg.DataAddr).Replace(
		"refused <peer> on the <channel> channel: this node holds no cluster state and no member has admitted it, so it takes no cluster traffic yet. " +
			"If <node> is a new node, run 'join <node>@<addr> --key-id <key id>' on any member. If <node> was a member that lost its data, keep the ring directory you moved aside, " +
			"wait until 'nodes' shows <node> down, then run 'replace-node <node> --with <node>@<addr> --key-id <key id>' on any member"))
}

// State returns a copy of the committed cluster state as this node has
// applied it.
func (r *Raft) State() ClusterState { return r.fsm.snapshotState() }

// Users returns the user table as this node has applied it, without cloning the rest of the
// state. The view's slices are shared with the committed state and must never be written.
func (r *Raft) Users() UserView { return r.fsm.userView() }

// PepperView is what the cluster pepper's hand-out reads of the applied state: the cluster id
// the key is bound to, the kid every stored hash names, and the member rows (a copy,
// O(members)), so a holder re-checks its asker and a fetcher picks whom to ask. It carries no
// user row and no pepper.
type PepperView struct {
	ClusterID [16]byte
	PepperKID string
	Members   []Member
}

// Member returns the row of member id.
func (v PepperView) Member(id string) (Member, bool) {
	for _, m := range v.Members {
		if m.ID == id {
			return m, true
		}
	}
	return Member{}, false
}

// MembershipView is what the membership facts read of the applied state: the members, the voters
// and the databases. The slices are the committed state's own and must never be written.
type MembershipView struct {
	Members     []Member
	Voters      []string
	Databases   []Database
	SeedBitmaps []SeedBitmap // the committed SEEDED rows, for a joiner's pairs-ready count
}

// MembershipView reads the membership facts' inputs under the FSM read lock and shares the
// committed slices instead of cloning the state, as Users does. The health answer reads it on
// every call, the unauthenticated /health and /ready probes included, and a clone copies every
// seed bitmap: 1 KiB per member per database (3.3 MB at 1,000 databases, see dryRunOnce, which
// also says why the shared slices are never written under a reader).
func (r *Raft) MembershipView() MembershipView {
	r.fsm.mu.RLock()
	defer r.fsm.mu.RUnlock()
	return MembershipView{Members: r.fsm.state.Members, Voters: r.fsm.state.Voters, Databases: r.fsm.state.Databases, SeedBitmaps: r.fsm.state.SeedBitmaps}
}

// PepperIdentity is the cluster id and the state's pepper kid, read under the FSM read lock with
// no copy: what a login needs to pick and check its key.
func (r *Raft) PepperIdentity() (clusterID [16]byte, pepperKID string) {
	r.fsm.mu.RLock()
	defer r.fsm.mu.RUnlock()
	return r.fsm.state.ClusterID, r.fsm.state.PepperKID
}

// PepperView reads the pepper facts under the FSM read lock, without cloning the rest of the
// state.
func (r *Raft) PepperView() PepperView {
	r.fsm.mu.RLock()
	defer r.fsm.mu.RUnlock()
	return PepperView{ClusterID: r.fsm.state.ClusterID, PepperKID: r.fsm.state.PepperKID, Members: slices.Clone(r.fsm.state.Members)}
}

func (r *Raft) localIdentity() localIdentity {
	st := r.fsm.snapshotState()
	return localIdentity{
		NodeID: r.cfg.NodeID, Incarnation: uint64(r.cfg.Incarnation), ClusterID: st.ClusterID,
		Epoch: uint64(st.Epoch), StateSeq: uint64(st.StateSeq), DataAddr: r.cfg.DataAddr, Range: r.Range(),
	}
}

// committedIncarnation is the incarnation the cluster committed for id.
func (r *Raft) committedIncarnation(id string) (uint64, bool) {
	r.fsm.mu.RLock()
	defer r.fsm.mu.RUnlock()
	if i, ok := r.fsm.state.memberIndex(id); ok {
		return uint64(r.fsm.state.Members[i].Incarnation), true
	}
	return 0, false
}

// Propose commits one command through the Raft group and returns what the
// FSM did with it. Only the leader proposes; a rejection (STATE_MOVED,
// CONFLICT, ...) comes back as the FSM's own error and is never retried.
func (r *Raft) Propose(cmd Command) (Result, error) {
	return r.ProposeContext(context.Background(), cmd)
}

// ProposeContext is Propose that gives up waiting when ctx ends. The command may nevertheless
// commit later, so the give-up is an undecided *NotLeaderError (no leader hint), which a relay
// reports as NO_QUORUM and a proposer treats as unknown, never as a refusal.
func (r *Raft) ProposeContext(ctx context.Context, cmd Command) (Result, error) {
	r.stampGate.RLock()
	defer r.stampGate.RUnlock()
	return r.proposeNow(ctx, cmd)
}

// proposeNow is ProposeContext's work. The caller holds stampGate, shared or exclusive.
func (r *Raft) proposeNow(ctx context.Context, cmd Command) (Result, error) {
	raw, err := EncodeCommand(cmd)
	if err != nil {
		return Result{}, err
	}
	if err := r.DryRun(ctx, cmd); err != nil {
		return Result{}, err
	}
	if gate := betweenDryRunAndApply; gate != nil {
		if err := gate(); err != nil {
			return Result{}, err
		}
	}
	future := r.raft.Apply(raw, raftApplyTimeout)
	settled := make(chan error, 1)
	// The future resolves on commit, on lost leadership or when the library shuts down, so
	// this goroutine always ends.
	go func() { settled <- future.Error() }()
	select {
	case err := <-settled:
		if err != nil {
			return Result{}, r.proposeError(err)
		}
	case <-ctx.Done():
		return Result{}, &NotLeaderError{
			Refusal:   &Error{Code: CodeUnavailable, Message: fmt.Sprintf("node %s did not see the command commit before its time ran out, so it may still commit: %v", r.cfg.NodeID, context.Cause(ctx))},
			Undecided: true,
		}
	}
	outcome, ok := future.Response().(applyOutcome)
	if !ok {
		return Result{}, fmt.Errorf("the cluster FSM answered %T, not an outcome", future.Response())
	}
	return outcome.applied, outcome.err
}

// divergedProposalRefusal is what a node that has recorded a divergence answers a proposal:
// it must not append, or a node that has detected its own disagreement would make healthy
// nodes refuse its entry.
func divergedProposalRefusal() error {
	return &Error{Code: CodeUnavailable, Message: "this node's cluster state disagrees with the cluster's (see the earlier error) and it is stopping, so it cannot change the cluster. Send the command to another member."}
}

// DryRun runs cmd through ApplyCommand on a copy of this leader's applied state before anything
// is appended, so a command that this build's own rules refuse never becomes a log entry, and a
// refusal that a committed entry carries therefore came from a build that read something this one
// does not. It is called once per stamp, by ProposeContext (the single call into the library's
// Apply) and by a relay's authority check. A node that does not lead answers *NotLeaderError
// first, and never a refusal computed against its own state. A diverged node refuses with text 4.
// A stamp above the applied state comes back STATE_MOVED (a proposer's stamp can only be ahead of
// a state that is stale), and a final refusal is repeated after a barrier when the FSM may trail
// the log (a new leader), so a stale NOT_FOUND or CONFLICT is not returned as the cluster's
// answer.
func (r *Raft) DryRun(ctx context.Context, cmd Command) error {
	if r.raft.State() != hraft.Leader {
		return r.proposeError(hraft.ErrNotLeader)
	}
	if r.IsDiverged() {
		return divergedProposalRefusal()
	}
	err := r.dryRunOnce(cmd)
	if err == nil || isStateMoved(err) {
		return err
	}
	if err := r.awaitFSMCaughtUp(ctx); err != nil {
		return err
	}
	return r.dryRunOnce(cmd)
}

// dryRunOnce applies cmd to a copy of the applied state and maps an ahead stamp to STATE_MOVED.
// The copy is shallow, taken under the read lock: ApplyCommand clones the state before it
// mutates anything and assigns only to its own receiver, and the FSM replaces its state the same
// way (Restore swaps it whole), so the slices the copy shares are never written. A State() clone
// first would clone twice (3.3 MB and 1.1 ms of leader CPU per command at 1,000 databases).
func (r *Raft) dryRunOnce(cmd Command) error {
	r.fsm.mu.RLock()
	state := r.fsm.state
	r.fsm.mu.RUnlock()
	_, err := state.applyCommandWith(cmd, nil, r.fsm.levelRange())
	var ahead *Diverged
	if errors.As(err, &ahead) {
		return stateMovedRefusal(ahead.StateSeq, ahead.BaseSeq)
	}
	return err
}

// awaitFSMCaughtUp returns once the FSM has applied every command the log holds now. A barrier
// would do the same, but it appends an entry for every refusal a client can provoke; the wait
// reads the last command's index instead and polls the FSM's own applied index.
func (r *Raft) awaitFSMCaughtUp(ctx context.Context) error {
	last, err := lastCommandIndex(r.store)
	if err != nil {
		return fmt.Errorf("read the raft log's last command: %w", err)
	}
	deadline := time.Now().Add(raftApplyTimeout)
	for r.appliedFloor() < last {
		if r.raft.State() != hraft.Leader {
			return r.proposeError(hraft.ErrNotLeader)
		}
		if ctx.Err() != nil || time.Now().After(deadline) {
			// A plain refusal, not a NotLeaderError: this node still leads, so a relay must not
			// report NO_QUORUM and a proposer must not retry the same wait for thirty seconds.
			return &Error{Code: CodeUnavailable, Message: fmt.Sprintf("node %s was waiting for its state to catch up with the log (applied %d of %d) when its time ran out, so nothing was changed. Run the command again in a moment: %v", r.cfg.NodeID, r.fsm.applied.Load(), last, context.Cause(ctx))}
		}
		time.Sleep(2 * time.Millisecond)
	}
	return nil
}

// NotLeaderError is the refusal of a node that does not lead the Raft group. It unwraps to
// the UNAVAILABLE *Error that names the fix, so callers that branch on the code are
// unchanged, and it carries what a relay needs: the leader to try next and whether the
// command may nevertheless have been appended.
type NotLeaderError struct {
	// Refusal is the UNAVAILABLE error with the words a person reads.
	Refusal *Error
	// Leader is the id of the leader this node knows, empty when none is elected yet.
	Leader string
	// Undecided is true when leadership was lost after the command was appended: it may
	// still commit under the next leader. False means nothing was appended.
	Undecided bool
}

// Error returns the refusal's message.
func (e *NotLeaderError) Error() string { return e.Refusal.Message }

// Unwrap lets errors.As find the *Error.
func (e *NotLeaderError) Unwrap() error { return e.Refusal }

func (r *Raft) proposeError(err error) error {
	lost := errors.Is(err, hraft.ErrLeadershipLost)
	if errors.Is(err, hraft.ErrNotLeader) || lost || errors.Is(err, hraft.ErrLeadershipTransferInProgress) {
		// The second result is the leader's id, not an error; an empty
		// address means no leader is known, which the message below says.
		leader, _ := r.raft.LeaderWithID()
		where := "no leader is elected yet; retry in a moment"
		if leader != "" {
			where = fmt.Sprintf("the leader is at %s; send the command there", leader)
		}
		return &NotLeaderError{
			Refusal:   &Error{Code: CodeUnavailable, Message: fmt.Sprintf("node %s is not the Raft leader, so it cannot change the cluster: %s", r.cfg.NodeID, where)},
			Leader:    string(leader),
			Undecided: lost,
		}
	}
	return fmt.Errorf("commit through raft: %w", err)
}

// propose builds a command against the current state_seq and commits it.
// A command refused STATE_MOVED changed nothing (something else committed between reading
// state_seq and the append), so it is stamped again, a bounded number of times. The SET_VOTERS
// that follows a committed configuration change does not go through here: see recordVoter.
func (r *Raft) propose(kind byte, body []byte) (Result, error) {
	var result Result
	var err error
	for range proposeStamps {
		result, err = r.stampAndPropose(kind, func(ClusterState) []byte { return body })
		if !isStateMoved(err) {
			break
		}
	}
	return result, err
}

// stampAndPropose stamps one command on the applied state and proposes it once. The body is built
// from the state it is stamped on, because a membership command's signature names that state's
// ledger position (proposeSigned).
func (r *Raft) stampAndPropose(kind byte, body func(st ClusterState) []byte) (Result, error) {
	return r.stampAndProposeOrAbort(kind, func(st ClusterState) ([]byte, error) { return body(st), nil })
}

// stampAndProposeOrAbort is stampAndPropose for a body that may judge the state it is stamped on
// and give the command up: an error from body is returned and nothing is proposed.
func (r *Raft) stampAndProposeOrAbort(kind byte, body func(st ClusterState) ([]byte, error)) (Result, error) {
	st := r.State()
	if r.afterStamp != nil {
		r.afterStamp(kind)
	}
	raw, err := body(st)
	if err != nil {
		return Result{}, err
	}
	return r.Propose(Command{Version: CommandVersion, Kind: kind, BaseSeq: uint64(st.StateSeq), Body: raw})
}

// proposeStamps bounds how often a command is stamped again after STATE_MOVED.
const proposeStamps = 3

// voterRecordBudget bounds how long recordVoter keeps trying. It is time and not a count
// because what a lost stamp costs is a commit: a sync of the Raft log, free on tmpfs and tens
// of milliseconds on an ordinary disk, so a count sized on one is wrong on the other (BUG-0900).
const voterRecordBudget = 5 * time.Second

// recordVoter commits the SET_VOTERS that follows a change of the Raft configuration the library
// has already committed (AddVoter, RemoveServer). The change is a fact by then, so a moved state
// cannot invalidate the command and STATE_MOVED is no answer to the statement.
//
// It takes stampGate exclusively for each stamp: the proposals in flight finish first, no new
// one starts, and the command is stamped and committed on a state no proposal of this leader
// can move. Retrying alone is not enough. A refused proposer is answered after the one that
// won, so under steady proposals it stamps again behind the winner's next command every time,
// and on a disk where a commit takes a sync that queue never empties (measured: 9 of 20 runs
// of the harness test still refused after five seconds of stamps). A stamp can still lose
// when this leader's applied state trails its log (a leader just elected), so it stamps again
// until the command commits, anything but STATE_MOVED ends it, or voterRecordBudget is spent;
// then the refusal says what the statement left (voterNotRecorded) and ReconcileVoters on the
// leader's next supervisor steps keeps trying. Each exclusive hold lasts one commit; a proposal
// that waits behind it waits that long whatever its own deadline. voterMu is held by the
// caller throughout, so no second promotion or removal interleaves.
func (r *Raft) recordVoter(id string, voting bool) (Result, error) {
	deadline := time.Now().Add(voterRecordBudget)
	for {
		result, err := r.stampAloneAndPropose(CommandSetVoters, func(st ClusterState) []byte {
			return SetVotersBody(id, voting, r.SignEntry(st, LedgerEntry{Kind: LedgerVoter, ID: id, Voting: voting}))
		})
		var notLeader *NotLeaderError
		if errors.As(err, &notLeader) {
			return Result{}, voterLeftToNextLeader(id, voting, notLeader)
		}
		if !isStateMoved(err) {
			return result, err
		}
		if !time.Now().Before(deadline) {
			return Result{}, voterNotRecorded(id, voting, r.State().StateSeq)
		}
	}
}

// stampAloneAndPropose is stampAndPropose with stampGate held exclusively: the state is read once
// inside the hold, and the body (with its signature) is built from that same state.
func (r *Raft) stampAloneAndPropose(kind byte, body func(st ClusterState) []byte) (Result, error) {
	r.stampGate.Lock()
	defer r.stampGate.Unlock()
	st := r.State()
	if r.afterStamp != nil {
		r.afterStamp(kind)
	}
	return r.proposeNow(context.Background(), Command{Version: CommandVersion, Kind: kind, BaseSeq: uint64(st.StateSeq), Body: body(st)})
}

// voterLeftToNextLeader is the answer of a promotion or removal whose configuration change is
// committed and whose leader lost the leadership before SET_VOTERS committed. It is the same
// not-leader error, so a relay and a caller act on it as before, with words that do not say the
// cluster could not be changed: the Raft group has changed, and the next leader's ReconcileVoters
// records the rest. Undecided stays as the library said: a SET_VOTERS appended before the loss
// may still commit.
func voterLeftToNextLeader(id string, voting bool, lost *NotLeaderError) *NotLeaderError {
	done, pending := "already votes in the Raft group", "is not listed as a voter in the cluster state yet"
	if !voting {
		done, pending = "no longer votes in the Raft group", "is still listed as a voter in the cluster state"
	}
	return &NotLeaderError{
		Refusal: &Error{Code: lost.Refusal.Code, Message: fmt.Sprintf(
			"%s %s, but it %s: %s. The next leader records it by itself within moments ('nodes' shows the voters)",
			id, done, pending, strings.Replace(lost.Refusal.Message, ", so it cannot change the cluster", " any more", 1))},
		Leader:    lost.Leader,
		Undecided: lost.Undecided,
	}
}

// voterNotRecorded is the refusal of a promotion or removal whose configuration change is
// committed and whose SET_VOTERS lost to other commands for the whole budget. It keeps the
// STATE_MOVED code, because running the statement again is still the fix, and it does not say
// that nothing was changed, because the Raft group has changed.
func voterNotRecorded(id string, voting bool, stateSeq int64) *Error {
	done, pending := "already votes in the Raft group", "is not listed as a voter in the cluster state yet"
	// The removal is a step of replace-node, whose own refusal names the statement to run again.
	finish := ""
	if voting {
		finish = fmt.Sprintf("; to finish it now, run 'promote %s' again", id)
	} else {
		done, pending = "no longer votes in the Raft group", "is still listed as a voter in the cluster state"
	}
	return &Error{Code: CodeStateMoved, Message: fmt.Sprintf(
		"%s %s, but it %s: other commands kept committing first for %s (state_seq is now %d). "+
			"The leader records it by itself within moments ('nodes' shows the voters)%s",
		id, done, pending, voterRecordBudget, stateSeq, finish)}
}

// JoinRequest describes a node that asked to join.
type JoinRequest struct {
	// Member carries the id, incarnation, data address, client address, witness flag and the
	// joiner's public key, the one its identity connection authenticated with.
	Member Member
	// RaftAddr is where the joiner's Raft channel listens.
	RaftAddr string
	// PlacingSet is the 1024-byte bitmap of the slots the joiner will pull.
	PlacingSet []byte
	// Range is the state-level range the joiner's identity reply declared; REGISTER_MEMBER carries
	// its Min and Max and is refused when the cluster version is outside them. Zero takes this
	// node's own range: test-only, for the tests of this package that join a node of their own
	// build without asking it. Production never sends zero: wire.Node.runJoin always sets it from
	// the identity reply, and a joiner whose reply declares no range is refused by its range
	// check before RegisterJoiner runs (harness TestALevelZeroJoinerIsRefusedByName), so the
	// fallback cannot stand a leader's range in for a joiner's.
	Range StateRange
}

// Join adds the joiner to the library as a nonvoter and commits
// REGISTER_MEMBER{joining}. Registered but not ranked: it moves no slot, so
// the epoch does not change.
//
// Join, AddJoiner and RegisterJoiner do not judge the joiner's state range: the join rule (a
// refusal before anything is committed, with the text that names the release) is in
// wire.Node.runJoin, which asks the node who it is first. A caller that skips it still gets no
// serving member from a node on another build: every acceptor refuses that node's connections
// (AdmitPeer), the Raft channel included, so it can neither replicate nor be read from.
func (r *Raft) Join(req JoinRequest) (Result, error) {
	if err := r.AddJoiner(req.Member.ID, req.RaftAddr); err != nil {
		return Result{}, err
	}
	defer r.EndJoin(req.Member.ID)
	return r.RegisterJoiner(req)
}

// AddJoiner is the first step of a join: the library adds id as a nonvoter at addr, and the join is
// marked in flight on this leader until EndJoin, so the orphan sweep of ReconcileVoters does not
// remove the server before its member row commits. A failed add leaves nothing and no mark. Once the
// add succeeds, and the join has a recorded key, the node is remembered as a cut join until its
// registration commits (see CutJoin).
func (r *Raft) AddJoiner(id, addr string) error {
	return r.addJoiner(id, addr, true)
}

// addJoiner is AddJoiner; trackCut false skips the cut-join memory, for a re-entry whose row exists.
func (r *Raft) addJoiner(id, addr string, trackCut bool) error {
	if r.IsDiverged() {
		return divergedProposalRefusal()
	}
	if err := refuseWildcardSeat(addr); err != nil {
		return fmt.Errorf("join of %q: %w", id, err)
	}
	r.joinsMu.Lock()
	if r.joins == nil {
		r.joins = map[string]struct{}{}
	}
	r.joins[id] = struct{}{}
	r.joinsMu.Unlock()
	if err := r.raft.AddNonvoter(hraft.ServerID(id), hraft.ServerAddress(addr), 0, raftApplyTimeout).Error(); err != nil {
		r.EndJoin(id)
		return r.proposeError(err)
	}
	if trackCut {
		r.joinsMu.Lock()
		if key := r.joinKeys[id]; key != "" {
			if r.cutJoins == nil {
				r.cutJoins = map[string]string{}
			}
			r.cutJoins[id] = key
		}
		r.joinsMu.Unlock()
	}
	return nil
}

// EndJoin clears the in-flight mark AddJoiner set. Call it once the registration has committed or
// been refused and rolled back.
func (r *Raft) EndJoin(id string) {
	r.joinsMu.Lock()
	delete(r.joins, id)
	delete(r.joinKeys, id)
	r.joinsMu.Unlock()
}

// ExpectJoinerKey records the key the node id answered its identity request with, for the length
// of its join on this leader: the leader's first connections to the node are held to it, before
// the registration that commits the key. EndJoin forgets it.
func (r *Raft) ExpectJoinerKey(id string, publicKey []byte) {
	r.joinsMu.Lock()
	if r.joinKeys == nil {
		r.joinKeys = map[string]string{}
	}
	r.joinKeys[id] = KeyID(publicKey)
	r.joinsMu.Unlock()
}

// believesDisk reports whether this node is a restarted member the cluster has not reached yet:
// it has applied no entry and been sent no snapshot since it opened, and its own disk names
// members. Its applied state is then its newest snapshot alone, which the log after it can have
// moved on from: a member joined since (perhaps the leader that must reach it) or a row removed
// since (a key the cluster revoked). diskKeys is that snapshot with the log applied on top.
func (r *Raft) believesDisk() bool { return !r.fsm.live.Load() && len(r.diskKeys) > 0 }

// pushedTable is the table of an accepted pushed ledger while the cluster has not reached this
// node since it opened (reached), nil otherwise.
func (r *Raft) pushedTable() *TrustTable {
	if r.reached() {
		return nil
	}
	return r.pushed.Load()
}

// joiningKey is the key of the node id whose join is running on this leader.
func (r *Raft) joiningKey(id string) (string, bool) {
	r.joinsMu.Lock()
	defer r.joinsMu.Unlock()
	joining, inFlight := r.joinKeys[id]
	return joining, inFlight
}

// KeyOf is the key id a connection must have authenticated with to speak as node id, and where
// this node has it from. The committed row is the source. Before the cluster has reached the node
// since it opened, it believes, in this order: the table of a ledger a leader pushed it
// (AcceptPushedLedger), then the keys of its whole disk (believesDisk). A leader also knows the
// key of a node it is joining right now. Nothing else is believed: no key comes from
// configuration.
func (r *Raft) KeyOf(id string) (keyID string, known bool) {
	if pushed := r.pushedTable(); pushed != nil {
		if row, named := pushed.Member(id); named {
			return row.KeyID(), true
		}
		if id == r.cfg.NodeID {
			return KeyID(r.publicKey()), true
		}
		return "", false
	}
	if r.believesDisk() {
		if onDisk, held := r.diskKeys[id]; held {
			return onDisk, true
		}
		if id == r.cfg.NodeID {
			return KeyID(r.publicKey()), true
		}
		return r.joiningKey(id)
	}
	r.fsm.mu.RLock()
	key, committed := r.fsm.state.MemberKey(id)
	r.fsm.mu.RUnlock()
	if committed {
		return KeyID(key), true
	}
	if id == r.cfg.NodeID {
		return KeyID(r.publicKey()), true
	}
	return r.joiningKey(id)
}

// KnownKey reports whether keyID is the key of some node KeyOf knows: what the TLS layer asks
// before it lets a connection reach the handshake that names the node.
func (r *Raft) KnownKey(keyID string) bool {
	if keyID == "" {
		return false
	}
	if keyID == KeyID(r.publicKey()) {
		return true
	}
	if pushed := r.pushedTable(); pushed != nil {
		for _, row := range pushed.Members {
			if row.KeyID() == keyID {
				return true
			}
		}
	} else if r.believesDisk() {
		for _, onDisk := range r.diskKeys {
			if onDisk == keyID {
				return true
			}
		}
	} else {
		r.fsm.mu.RLock()
		members := r.fsm.state.Members
		r.fsm.mu.RUnlock()
		for _, m := range members {
			// A removed row's key still passes the TLS layer, on purpose: the connection then reaches
			// the handshake, where checkKey refuses it with the removal's own text and logs it, the
			// line an operator of a healthy member reads. No channel admits it: KeyOf knows no key
			// for the removed id.
			if len(m.PublicKey) != 0 && KeyID(m.PublicKey) == keyID {
				return true
			}
		}
	}
	r.joinsMu.Lock()
	defer r.joinsMu.Unlock()
	for _, joining := range r.joinKeys {
		if joining == keyID {
			return true
		}
	}
	return false
}

// CutJoin reports whether this leader added id with AddJoiner, with a recorded key, and has not seen
// its registration commit, and the key id the node answered that join with. The node then holds the
// Raft state this leader sent it, so a repeated join resumes instead of refusing it as a stranger's.
// The memory lives in this process only: a leader change or restart loses it.
func (r *Raft) CutJoin(id string) (keyID string, cut bool) {
	r.joinsMu.Lock()
	defer r.joinsMu.Unlock()
	keyID, cut = r.cutJoins[id]
	return keyID, cut
}

// Configured reports whether the library's latest Raft configuration names id, as a voter or not.
// The library returns the latest configuration, which may not be committed yet: a leader that was
// cut off can have appended an entry naming id that the cluster then drops. A name here is
// therefore a hint that some leader of this cluster added id, not proof that the cluster committed
// it; it relaxes only the "holds state, no row" refusal, and the node must still pass every other
// check of the identity reply (cluster id, address, range, nonce).
func (r *Raft) Configured(id string) (bool, error) {
	conf, err := r.configuration()
	if err != nil {
		return false, err
	}
	for _, server := range conf.Servers {
		if string(server.ID) == id {
			return true, nil
		}
	}
	return false, nil
}

// joinInFlight reports whether a join of id is running on this leader.
func (r *Raft) joinInFlight(id string) bool {
	r.joinsMu.Lock()
	defer r.joinsMu.Unlock()
	_, running := r.joins[id]
	return running
}

// RegisterJoiner is the second step of a join: REGISTER_MEMBER{joining}. Registered but not
// ranked, it moves no slot, so the epoch does not change. A refused registration takes the
// nonvoter AddJoiner added back out of the Raft configuration, so the leader does not keep
// dialling a server no row names; if that removal fails too, the orphan sweep repairs it.
func (r *Raft) RegisterJoiner(req JoinRequest) (Result, error) {
	levels := req.Range
	if levels == (StateRange{}) {
		levels = r.Range()
	}
	var result Result
	var err error
	if hook := r.cfg.BeforeRegisterMember; hook != nil {
		err = hook(req.Member.ID)
	}
	if err == nil {
		result, err = r.proposeSigned(CommandRegisterMember, LedgerEntry{Kind: LedgerAdmit, Row: req.Member.TrustRow()}, func(sigs []LedgerSignature) []byte {
			return RegisterMemberBody(req.Member, req.PlacingSet, levels, sigs)
		})
	}
	if err == nil {
		r.joinsMu.Lock()
		delete(r.cutJoins, req.Member.ID)
		r.joinsMu.Unlock()
		return result, nil
	}
	if removeErr := r.raft.RemoveServer(hraft.ServerID(req.Member.ID), 0, raftApplyTimeout).Error(); removeErr != nil {
		err = errors.Join(err, fmt.Errorf("take %s back out of the Raft configuration: %w", req.Member.ID, removeErr))
	}
	return Result{}, err
}

// IDAt is the id of the server whose address is addr, for a dial that carries no id (the Raft
// stream layer dials by address) to learn whose key to demand. It reads the committed member rows
// first, then the Raft configuration, which the library persists: a nonvoter that a leader added
// and then died before its row committed is still named there, so a dial to it is held to its
// own key. It names no one for an address neither holds (found false, no error); an error means
// the configuration could not be read just now (leadership could not be verified), which is not the
// same fact and is retried by the caller's next dial. Nothing is remembered in memory.
func (r *Raft) IDAt(addr string) (id string, found bool, err error) {
	r.fsm.mu.RLock()
	for i := range r.fsm.state.Members {
		if r.fsm.state.Members[i].DataAddr == addr {
			member := r.fsm.state.Members[i].ID
			r.fsm.mu.RUnlock()
			return member, true, nil
		}
	}
	r.fsm.mu.RUnlock()
	conf, err := r.configuration()
	if err != nil {
		return "", false, fmt.Errorf("reading the Raft configuration: %w", err)
	}
	for _, server := range conf.Servers {
		if string(server.Address) == addr {
			return string(server.ID), true, nil
		}
	}
	return "", false, nil
}

// Promote makes a registered nonvoter a voter: the library's AddVoter, then exactly one SET_VOTERS.
// The library counts the new voter for quorum from the moment the configuration entry is appended
// (it does not wait for the node to catch up), so promoting a node that is down can cost availability:
// callers that promote on their own (the join's retry) first check the node answers. SET_VOTERS moves
// no slot, so the epoch does not change.
func (r *Raft) Promote(id string) (Result, error) { return r.PromoteWithin(id, 0) }

// PromoteWithin is Promote that refuses when the promotion would make more than limit voters; a
// limit of 0 is no limit. The count is the voters of the Raft configuration plus the witnesses the
// state records as voters (a witness votes by SET_VOTERS alone and is never in the configuration),
// read under voterMu before AddVoter. The library commits one configuration change at a time
// through one leader, so the configuration is the linearisable count; the state's voter list can
// lag it by one SET_VOTERS after a leadership change, which ReconcileVoters repairs and this count
// tolerates because it does not read the list. A voter that is promoted again is not counted
// twice.
func (r *Raft) PromoteWithin(id string, limit int) (Result, error) {
	if r.IsDiverged() {
		return Result{}, divergedProposalRefusal()
	}
	r.voterMu.Lock()
	defer r.voterMu.Unlock()
	if limit > 0 {
		// A leader that has just been elected may not have applied entries the leaders before it
		// committed, and a witness is counted from the applied state alone (it is never in the
		// configuration). Wait for the log to be applied so a SET_VOTERS{witness} that is
		// committed and not yet applied is counted.
		if err := r.raft.Barrier(raftApplyTimeout).Error(); err != nil {
			return Result{}, r.proposeError(err)
		}
	}
	conf, err := r.configuration()
	if err != nil {
		return Result{}, err
	}
	state := r.State()
	row, member := state.memberIndex(id)
	if !member {
		return Result{}, &Error{Code: CodeNotFound, Message: fmt.Sprintf("Node %q has not joined this cluster. Run 'join %s@<host:port> --key-id <key id>' on the leader first, then promote it", id, id)}
	}
	witness := state.Members[row].Witness
	var server *hraft.Server
	for i := range conf.Servers {
		if string(conf.Servers[i].ID) == id {
			server = &conf.Servers[i]
		}
	}
	if server == nil {
		return Result{}, &Error{Code: CodeNotFound, Message: fmt.Sprintf("Node %q has not joined this cluster. Run 'join %s@<host:port> --key-id <key id>' on the leader first, then promote it", id, id)}
	}
	listed := slices.Contains(state.Voters, id)
	if listed && (witness || server.Suffrage == hraft.Voter) {
		// Already a voter in both books: the committed facts, and nothing to commit.
		return Result{Epoch: state.Epoch, StateSeq: state.StateSeq}, nil
	}
	if limit > 0 && !listed && (witness || server.Suffrage != hraft.Voter) {
		voters := r.countVoters(conf)
		if r.afterVoterCount != nil {
			r.afterVoterCount(voters)
		}
		if voters+1 > limit {
			return Result{}, &VoterCapError{Refusal: voterCapRefusal(id, voters+1, limit)}
		}
	}
	if !witness {
		// A member that moved (a replaced node) is dialled where the cluster committed it: the
		// library re-points an existing id's address when AddVoter names a new one.
		address := server.Address
		if committed := state.Members[row].DataAddr; committed != "" && hraft.ServerAddress(committed) != address {
			address = hraft.ServerAddress(committed)
		}
		if err := r.raft.AddVoter(server.ID, address, 0, raftApplyTimeout).Error(); err != nil {
			return Result{}, r.proposeError(err)
		}
		if gate := betweenAddVoterAndSetVoters; gate != nil {
			gate(id)
		}
	}
	// A witness votes by SET_VOTERS alone: it is a nonvoter in the library's configuration.
	if witness {
		return r.proposeVoter(id, true)
	}
	return r.recordVoter(id, true)
}

// LastLogIndex is the index of the last entry of this node's Raft log, for a test that bounds how fast
// an idle leader appends.
func (r *Raft) LastLogIndex() uint64 { return r.raft.LastIndex() }

// VoterCount is the number of voters the cap counts now (the configuration's voters plus the
// witnesses the state records as voters) and whether id is one of them already, in either book. It
// waits for the log to be applied, as PromoteWithin does, so a leader just elected counts the
// witnesses its predecessors committed. The join asks it before it decides whether a joiner votes now
// or after its activation, which turns on the parity of the count. The wait is a Raft barrier, an
// fsynced entry replicated to every voter: a caller that asks often uses VoterCountNow.
func (r *Raft) VoterCount(id string) (count int, voter bool, err error) {
	return r.voterCount(id, true)
}

// VoterCountNow is VoterCount without the barrier: the configuration as this node holds it and the
// applied state, appending nothing. A leader just elected may miss a witness a predecessor committed,
// so it is a pre-check; whoever acts on it asks VoterCount again first.
func (r *Raft) VoterCountNow(id string) (count int, voter bool, err error) {
	return r.voterCount(id, false)
}

func (r *Raft) voterCount(id string, wait bool) (count int, voter bool, err error) {
	r.voterMu.Lock()
	defer r.voterMu.Unlock()
	if wait {
		if err := r.raft.Barrier(raftApplyTimeout).Error(); err != nil {
			return 0, false, r.proposeError(err)
		}
	}
	conf, err := r.configuration()
	if err != nil {
		return 0, false, err
	}
	for i := range conf.Servers {
		if string(conf.Servers[i].ID) == id && conf.Servers[i].Suffrage == hraft.Voter {
			voter = true
		}
	}
	return r.countVoters(conf), voter || slices.Contains(r.State().Voters, id), nil
}

// countVoters is the number of voters the cap counts: the configuration's voters plus the
// witnesses the state records as voters.
func (r *Raft) countVoters(conf hraft.Configuration) int {
	voters := 0
	for _, server := range conf.Servers {
		if server.Suffrage == hraft.Voter {
			voters++
		}
	}
	state := r.State()
	for _, id := range state.Voters {
		if i, member := state.memberIndex(id); member && state.Members[i].Witness {
			voters++
		}
	}
	return voters
}

// VoterCapError: a promotion that would pass cluster.voters. It unwraps to the INVALID_ARGUMENT
// *Error, so a caller that branches on the code is unchanged, and a caller that wants to treat a
// full voter set as an answer (a join that finds no free slot) can tell it apart.
type VoterCapError struct{ Refusal *Error }

// Error returns the refusal's message.
func (e *VoterCapError) Error() string { return e.Refusal.Message }

// Unwrap lets errors.As find the *Error.
func (e *VoterCapError) Unwrap() error { return e.Refusal }

// voterCapRefusal: the promotion would pass cluster.voters.
func voterCapRefusal(id string, would, limit int) *Error {
	return &Error{Code: CodeInvalidArgument, Message: fmt.Sprintf(
		"promote %s would make %d voters and cluster.voters is %d. %d voters is the number this cluster runs: leave %s a non-voting member, "+
			"or free a slot first: 'remove-node <node>' takes out a voter that is down or dead (it is refused while it would leave fewer than 3 voters with a database at 2 or more copies; "+
			"then bring the voter back with 'replace-node <node> --with <node>@<addr> --key-id <key id>'). A running voter cannot be taken out in this release", id, would, limit, limit, id)}
}

// RemoveServer takes a server out of the library's configuration and, when it
// was a voter, commits SET_VOTERS{voting: false}. The planned-leave sequence
// calls it after the leaver's HANDOFF_READY.
func (r *Raft) RemoveServer(id string) (Result, error) {
	if r.IsDiverged() {
		return Result{}, divergedProposalRefusal()
	}
	r.voterMu.Lock()
	defer r.voterMu.Unlock()
	wasVoter := false
	for _, voter := range r.State().Voters {
		wasVoter = wasVoter || voter == id
	}
	if err := r.raft.RemoveServer(hraft.ServerID(id), 0, raftApplyTimeout).Error(); err != nil {
		return Result{}, r.proposeError(err)
	}
	if !wasVoter {
		st := r.State()
		return Result{Epoch: st.Epoch, StateSeq: st.StateSeq}, nil
	}
	return r.recordVoter(id, false)
}

// ReenterAsJoiner is the Raft half of replace-node (BUG-0870): the server id, whose node lost its
// log, leaves the configuration and comes back as a nonvoter at addr. The library counts a voter's
// acknowledgements by the highest index it ever matched and never lowers it while the voter stays in
// the configuration; a configuration without id as a voter rebuilds that count without it, so once
// the node is promoted again it is counted from what it has really stored. AddNonvoter alone would
// not do: it leaves a server that is already a voter a voter. A server the configuration does not
// name is only added. The member row is not touched here.
func (r *Raft) ReenterAsJoiner(id, addr string) error {
	conf, err := r.configuration()
	if err != nil {
		return err
	}
	if slices.ContainsFunc(conf.Servers, func(server hraft.Server) bool { return string(server.ID) == id }) {
		if _, err := r.RemoveServer(id); err != nil {
			return fmt.Errorf("taking %s out of the Raft configuration: %w", id, err)
		}
	}
	if err := r.addJoiner(id, addr, false); err != nil {
		return fmt.Errorf("adding %s back as a nonvoter: %w", id, err)
	}
	// The member row exists, so the orphan sweep keeps the server without the in-flight mark.
	r.EndJoin(id)
	return nil
}

// Close stops the library and every goroutine it started, the stream layer
// and the log file. It is safe to call twice.
func (r *Raft) Close() error {
	r.closeOnce.Do(func() {
		// The library's shutdown waits for every call it has out, and it cannot abort one: a
		// heartbeat to a peer that has stopped answering holds it for the transport's whole
		// timeout. So the shutdown is signalled first, which starts nothing new, then every
		// outbound connection is closed and every dial given up, and only then is the shutdown
		// waited for. The stream layer itself closes after it: the library releases its
		// handlers of accepted connections when its shutdown completes, and the layer's Close
		// waits for them.
		if r.stopHoldWarn != nil {
			close(r.stopHoldWarn)
			<-r.holdWarnDone
		}
		var shutdownErr error
		close(r.closing)
		if r.raft != nil {
			shutdown := r.raft.Shutdown()
			r.stream.endOutbound()
			shutdownErr = shutdown.Error()
			// A term barrier's goroutine stops waiting for its future when closing is closed: the
			// library does not always answer a future it abandons at shutdown (BUG-1172).
			r.termReads.wg.Wait()
		}
		r.closeErr = errors.Join(shutdownErr, r.stream.Close(), r.store.Close())
	})
	return r.closeErr
}

// refuseWildcardSeat refuses a Raft seat nobody can dial: a wildcard host ([::], 0.0.0.0 or none)
// names the dialling machine itself, so every peer would connect to itself (BUG-0761). A data
// directory already written with such a seat is not repaired: pre-1.0 there is no installed
// base, so delete the node's raft directory and bootstrap or join again.
func refuseWildcardSeat(addr string) error {
	host, _, err := net.SplitHostPort(addr)
	if err == nil && host != "" {
		if ip := net.ParseIP(host); ip == nil || !ip.IsUnspecified() {
			return nil
		}
	}
	return fmt.Errorf("this node's cluster address is %q, a wildcard that peers cannot dial (they would connect to themselves). "+
		"Set HOARDDB_CLUSTER_ADVERTISE=<host:port> (cluster.advertise) to the address the other nodes reach this node at", addr)
}

// ForgetInbound closes the Raft connections an admitted member named id holds to this node and
// reports how many it closed. A connection is admitted once, at its handshake, so a member
// removed afterwards would otherwise keep its open ones.
func (r *Raft) ForgetInbound(id string) int { return r.stream.closeFrom(id) }

// InboundFrom counts the Raft connections an admitted member named id holds to this node, for the harness.
func (r *Raft) InboundFrom(id string) int { return r.stream.inboundFrom(id) }
