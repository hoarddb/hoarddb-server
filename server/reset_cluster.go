package server

import (
	"crypto/ed25519"
	"crypto/rand"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"net"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/hashicorp/go-hclog"
	boltErrors "go.etcd.io/bbolt/errors"

	"github.com/hoarddb/hoarddb-server/authrules"
	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/clusterpepper"
	"github.com/hoarddb/hoarddb-server/config"
)

// The one-voter offline reset: a stopped cluster whose library configuration counts this node as
// its only voter changes a password by proposing the ordinary user-alter through a Raft-only open.
// The open starts no failure detector, handoff or peer listener (none of cluster/wire runs), so
// the only entry it adds to the log is the alter. Nothing here is per bucket, store or user.

// OneVoterResetRequest is one offline password reset of a cluster whose only voter is this node.
type OneVoterResetRequest struct {
	// Username is the account whose password changes.
	Username string
	// Force allows the reset when the committed state holds other data members, which receive it
	// when they next connect.
	Force bool
	// ReadPassword prompts for the new password. It runs only after every refusal that does not
	// need it, so a node that cannot be reset never shows a prompt.
	ReadPassword func() (string, error)
	// Logger receives the audit line at the time of the reset.
	Logger *slog.Logger
}

// OneVoterResetResult is what a committed reset changed.
type OneVoterResetResult struct {
	User, Actor string
	// IndexBeforeAlter and RaftIndex are the node's last Raft log index just before the alter and
	// when it committed; a reset adds exactly one entry.
	IndexBeforeAlter, RaftIndex uint64
	// StateSeqBefore and StateSeqAfter are the committed state's sequence around the alter.
	StateSeqBefore, StateSeqAfter int64
	Term                          uint64
	// ReplicatesTo is the number of other data members that receive the change when they next connect.
	ReplicatesTo int
}

// AuditLine is the line the reset writes at the time, to the node's log and to stderr: an ordinary
// user-alter in the Raft log cannot be told from an online one, so this is the only record.
func (r OneVoterResetResult) AuditLine() string {
	return fmt.Sprintf("auth: offline password reset for %s as %s (raft index %d)", r.User, r.Actor, r.RaftIndex)
}

// Summary is the operator's account of a committed reset.
func (r OneVoterResetResult) Summary() string {
	var out strings.Builder
	fmt.Fprintf(&out, "\n=== PASSWORD RESET COMMITTED ===\nuser:  %s\nactor: %s (the administrator the cluster's log records as having made the change)\nraft index %d, term %d\n",
		r.User, r.Actor, r.RaftIndex, r.Term)
	fmt.Fprintf(&out, "every session of %s ended with this change\n", r.User)
	if r.ReplicatesTo > 0 {
		fmt.Fprintf(&out, "the change replicates to %d other members when they next connect\n", r.ReplicatesTo)
	}
	fmt.Fprintf(&out, "%s\nStart the node and log in as %s with the new password.\n===============================\n", r.AuditLine(), r.User)
	return out.String()
}

const (
	// resetElectionTimeout is short because a sole voter dials nobody: the wait is its own timer.
	resetElectionTimeout = 200 * time.Millisecond
	// resetSaltAttempts bounds the fresh-salt retries of a salt another row already holds.
	resetSaltAttempts = 3
	resetLockText     = "this node's data directory is in use by another process: stop that process, then run the reset again"
)

// resetSession is the Raft-only open of the stopped node and what the reset needs beside it.
type resetSession struct {
	raft   *cluster.Raft
	pepper clusterpepper.Pepper
	// pepperPath is the file the pepper was read from, for the refusals that name it.
	pepperPath string
	self       string
}

// closeResetRaft closes the reset's Raft; a variable so a test can make the close fail.
var closeResetRaft = func(raft *cluster.Raft) error { return raft.Close() }

// ResetClosedError reports that the reset committed and only closing the cluster state failed. The
// password changed, so the caller keeps the result it returned beside this error.
type ResetClosedError struct{ Err error }

func (e *ResetClosedError) Error() string {
	return "the reset was committed; closing the cluster state failed: " + e.Err.Error()
}

func (e *ResetClosedError) Unwrap() error { return e.Err }

// ResetOneVoterPassword runs the reset: the stopped-server check, the narrow open and every
// refusal that can be decided without the new password, then the prompt, then one USER_ALTER.
func ResetOneVoterPassword(cfg *config.Config, req OneVoterResetRequest) (result OneVoterResetResult, err error) {
	if req.Logger == nil {
		req.Logger = slog.Default()
	}
	if err := CheckServerStopped(cfg); err != nil {
		return OneVoterResetResult{}, err
	}
	session, err := openResetSession(cfg)
	if err != nil {
		return OneVoterResetResult{}, err
	}
	defer func() {
		closeErr := closeResetRaft(session.raft)
		switch {
		case closeErr == nil:
		case err == nil:
			err = &ResetClosedError{Err: closeErr}
		default:
			err = errors.Join(err, fmt.Errorf("closing the cluster state after the reset: %w", closeErr))
		}
	}()
	plan, err := session.plan(req)
	if err != nil {
		return OneVoterResetResult{}, err
	}
	password, err := req.ReadPassword()
	if err != nil {
		return OneVoterResetResult{}, err
	}
	if err := checkResetPassword(cfg, req.Username, password); err != nil {
		return OneVoterResetResult{}, err
	}
	result, err = session.commit(plan, password)
	if err != nil {
		return OneVoterResetResult{}, err
	}
	req.Logger.Info(result.AuditLine(), "user", result.User, "actor", result.Actor, "raft_index", result.RaftIndex)
	return result, nil
}

// checkResetPassword is the length rule every password path shares, after the prompt.
func checkResetPassword(cfg *config.Config, username, password string) error {
	if password == "" {
		return errors.New("reset password: the new password is empty")
	}
	if minimum := cfg.Auth.PasswordMinLength; minimum > 0 {
		if length := PasswordCharacters(password); length < minimum {
			return fmt.Errorf("reset password for %q: the password is %d characters, below the %d-character minimum; choose a longer one",
				username, length, minimum)
		}
	}
	return nil
}

// openResetSession checks the directory is free and holds a cluster, loads the pepper, and opens
// the Raft alone on an ephemeral loopback listener.
func openResetSession(cfg *config.Config) (*resetSession, error) {
	dataDir := cfg.Storage.DataDir
	ringDir := filepath.Join(dataDir, ringDirName)
	// The probe comes first: RaftStateOnDisk skips its timed open once a snapshot exists.
	hasState := false
	err := cluster.ProbeRaftLock(ringDir)
	if err == nil {
		hasState, err = cluster.RaftStateOnDisk(ringDir)
	}
	if errors.Is(err, boltErrors.ErrTimeout) {
		return nil, fmt.Errorf("%s (%s)", resetLockText, filepath.Join(ringDir, "raft", "raft.db"))
	}
	if err != nil {
		return nil, fmt.Errorf("reset password: %w", err)
	}
	if !hasState {
		return nil, fmt.Errorf("reset password: %s holds no cluster state, so there are no users to reset. Check that data_dir (HOARDDB_DATA_DIR) is this node's directory", dataDir)
	}
	credentials, err := OpenCredentialKeys(cfg)
	if err != nil {
		return nil, fmt.Errorf("reset password: %w", err)
	}
	pepper, err := newClusterPepperFile(credentials, dataDir).Load()
	pepperPath := clusterPepperCredential.path(dataDir)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, fmt.Errorf("reset password: %s is missing. It is the cluster's password key, and on a cluster with no other data member this node holds the only copy; "+
			"without it no password can be made or checked. Restore auth.cluster.pepper from a backup of this node's own data directory "+
			"(a sealed copy opens only on the node that sealed it) and run the reset again. "+
			"Only if another data member is running and holds a copy: start this node with the file moved aside, so it asks that member for the key, stop it, and run the reset again. "+
			"No account was changed", pepperPath)
	}
	if err != nil {
		return nil, fmt.Errorf("reset password: reading %s failed: %w. If it is sealed, run the reset with the keystore options the server starts with; "+
			"if it is damaged, restore auth.cluster.pepper from a backup of this node's own data directory (a sealed copy opens only on the node that sealed it). "+
			"No account was changed", pepperPath, err)
	}
	raft, err := openResetRaft(cfg, ringDir)
	if err != nil {
		return nil, err
	}
	return &resetSession{raft: raft, pepper: pepper, pepperPath: pepperPath, self: cfg.Server.NodeID}, nil
}

// inertListener stands in for the Raft channel's listener: it binds nothing, so no local process
// can speak Raft to a node whose log is open for writing. Accept blocks until Close.
type inertListener struct {
	closed chan struct{}
	once   sync.Once
}

func newInertListener() *inertListener { return &inertListener{closed: make(chan struct{})} }

func (l *inertListener) Accept() (net.Conn, error) {
	<-l.closed
	return nil, net.ErrClosed
}

func (l *inertListener) Close() error {
	l.once.Do(func() { close(l.closed) })
	return nil
}

// Addr is a fixed non-wildcard loopback address, which is all the Raft seat check needs.
func (l *inertListener) Addr() net.Addr { return &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 1} }

// errResetNoDial is what the reset's Raft answers when the library tries to dial a peer.
var errResetNoDial = errors.New("the offline reset dials no peer")

// openResetRaft is cluster.OpenRaft with the stored configuration and no bootstrap, on an inert
// listener and a dialler that always fails: a sole voter has no peers, and a stored seat is never
// dialled.
func openResetRaft(cfg *config.Config, ringDir string) (*cluster.Raft, error) {
	// The key is never committed and no peer verifies it: nothing here connects out or accepts.
	_, nodeKey, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return nil, fmt.Errorf("reset password: minting a throwaway node key: %w", err)
	}
	raft, err := cluster.OpenRaft(cluster.RaftConfig{
		NodeID: cfg.Server.NodeID, Dir: ringDir, Listener: newInertListener(), NodeKey: nodeKey, Member: true,
		Dial:             func(string, time.Duration) (net.Conn, error) { return nil, errResetNoDial },
		Logger:           hclog.NewNullLogger(),
		HeartbeatTimeout: resetElectionTimeout, ElectionTimeout: resetElectionTimeout, LeaderLease: resetElectionTimeout / 2,
	})
	if err != nil {
		return nil, fmt.Errorf("reset password: opening the cluster state in %s: %w", ringDir, err)
	}
	return raft, nil
}

// resetPlan is what the checks decided: the target row, its actor, and the other data members.
type resetPlan struct {
	target, actor cluster.UserRow
	others        []string
	key           clusterpepper.Key
	kid           string
}

// plan decides every refusal that needs no new password, in the order that keeps a refused node
// from ever seeing a prompt: voters, leadership, other data members, pepper, user, actor.
func (s *resetSession) plan(req OneVoterResetRequest) (resetPlan, error) {
	if err := s.refuseUnlessSoleVoter(); err != nil {
		return resetPlan{}, err
	}
	if err := s.raft.AwaitLeadership(); err != nil {
		return resetPlan{}, fmt.Errorf("reset password: this node is not the only voter, or its data directory is in use: %w", err)
	}
	if err := s.raft.AwaitApplied(); err != nil {
		return resetPlan{}, fmt.Errorf("reset password: %w", err)
	}
	others := s.otherDataMembers()
	if len(others) > 0 && !req.Force {
		return resetPlan{}, fmt.Errorf("reset password: this cluster has %d other data member(s) (%s). The reset's entry reaches them when they next connect, "+
			"and it can change any account, root's included. If that is what you want, run the reset again with --force: 'hoarddb-server -reset-password %s --force'. No account was changed",
			len(others), strings.Join(others, ", "), req.Username)
	}
	clusterID, stateKID := s.raft.PepperIdentity()
	if stateKID == "" {
		return resetPlan{}, errors.New("reset password: this cluster has no users yet, so there is no password to reset. Start the node with HOARDDB_ROOT_PASSWORD set to create the first administrator. No account was changed")
	}
	if kid := s.pepper.KID(); kid != stateKID {
		return resetPlan{}, fmt.Errorf("reset password: the password key in %s (%s) is not the one this cluster's passwords were made with (%s), so a new password would be unusable. "+
			"Restore the auth.cluster.pepper that belonged to this data directory (kid %s) from a backup of this node's own data directory, and run the reset again. "+
			"No account was changed", s.pepperPath, kid, stateKID, stateKID)
	}
	view := s.raft.Users()
	target, ok := view.User(req.Username)
	if !ok {
		return resetPlan{}, fmt.Errorf("reset password: user %q is not in this cluster. Start the node and run 'show users' to list the accounts. No account was changed", req.Username)
	}
	actor, err := resetActor(view.Users, target)
	if err != nil {
		return resetPlan{}, err
	}
	return resetPlan{target: target, actor: actor, others: others, key: s.pepper.Key(clusterID), kid: stateKID}, nil
}

// refuseUnlessSoleVoter decides on the library's configuration, the list that elects a leader: the
// committed member rows can lag it by one SET_VOTERS.
func (s *resetSession) refuseUnlessSoleVoter() error {
	voters, err := s.raft.ConfiguredVoterIDs()
	if err != nil {
		return fmt.Errorf("reset password: %w", err)
	}
	switch {
	case len(voters) > 1:
		return ErrResetPasswordInCluster
	case len(voters) == 1 && voters[0] != s.self:
		return fmt.Errorf("reset password: this node (%s) is not a voter: the cluster's only voter is %s, and a stopped nonvoter cannot commit. "+
			"Stop %s's server and run the command \"hoarddb-server -reset-password <user>\" on %s", s.self, voters[0], voters[0], voters[0])
	case len(voters) == 0:
		return fmt.Errorf("reset password: the cluster's configuration in this directory has no voter, so %s cannot be reset offline. Restore the directory from a backup", s.self)
	}
	return nil
}

// otherDataMembers lists the committed members, other than this node, that hold data: not a
// witness and not removed.
func (s *resetSession) otherDataMembers() []string {
	var others []string
	for _, member := range s.raft.State().Members {
		if member.ID != s.self && !member.Witness && member.State != cluster.MemberRemoved {
			others = append(others, member.ID)
		}
	}
	return others
}

// resetActor is who the alter is made by: the target when it is an enabled administrator,
// otherwise the lowest-named enabled administrator whose roles cover the target's.
func resetActor(rows []cluster.UserRow, target cluster.UserRow) (cluster.UserRow, error) {
	if authrules.CanAdministerUsers(target.Enabled, target.Roles) {
		return target, nil
	}
	admins := slices.DeleteFunc(slices.Clone(rows), func(row cluster.UserRow) bool {
		if !authrules.CanAdministerUsers(row.Enabled, row.Roles) {
			return true
		}
		_, covers := authrules.CheckCeiling(row.Roles, target.Roles, nil)
		return !covers
	})
	if len(admins) == 0 {
		return cluster.UserRow{}, fmt.Errorf("reset password: no enabled user-administrator can change %s (the cluster has none that is enabled and covers its roles). "+
			"Run the command \"hoarddb-server -reset-password <administrator>\" for an administrator first, or restore from a backup of this node's data directory. No account was changed", target.Name)
	}
	return slices.MinFunc(admins, func(a, b cluster.UserRow) int { return strings.Compare(a.Name, b.Name) }), nil
}

// commit proposes the alter with a credential derived and masked here, retrying a salt another
// row already holds with a fresh one.
func (s *resetSession) commit(plan resetPlan, password string) (OneVoterResetResult, error) {
	stateBefore := s.raft.State().StateSeq
	indexBefore := s.raft.LastLogIndex()
	var request [cluster.UserRequestIDLen]byte
	if _, err := rand.Read(request[:]); err != nil {
		return OneVoterResetResult{}, fmt.Errorf("reset password: drawing a request id: %w", err)
	}
	var lastErr error
	for range resetSaltAttempts {
		credential, err := resetCredential(password, plan)
		if err != nil {
			return OneVoterResetResult{}, err
		}
		proposed, err := s.raft.Propose(cluster.Command{Version: cluster.CommandVersion, Kind: cluster.CommandUserAlter, BaseSeq: uint64(stateBefore), Body: cluster.UserAlterBody{
			Request: request, By: plan.actor.Name, BySeq: plan.actor.CreatedSeq, Name: plan.target.Name, ExpectSeq: plan.target.ChangedSeq,
			Credential: &credential, PasswordChangedMs: time.Now().UnixMilli(),
		}.Encode()})
		var refusal *cluster.Error
		if errors.As(err, &refusal) && refusal.Code == cluster.CodeConflict && strings.Contains(refusal.Message, "salt") {
			lastErr = err
			continue
		}
		if err != nil {
			return OneVoterResetResult{}, fmt.Errorf("reset password for %q: the cluster refused the change: %w. No account was changed", plan.target.Name, err)
		}
		return OneVoterResetResult{User: plan.target.Name, Actor: plan.actor.Name, IndexBeforeAlter: indexBefore, RaftIndex: s.raft.LastLogIndex(),
			StateSeqBefore: stateBefore, StateSeqAfter: proposed.StateSeq, Term: s.raft.Term(), ReplicatesTo: len(plan.others)}, nil
	}
	return OneVoterResetResult{}, fmt.Errorf("reset password for %q: %d salts in a row were refused as already in use: %w", plan.target.Name, resetSaltAttempts, lastErr)
}

// resetCredential derives the password with the server's own Argon2id and masks the two keys with
// the cluster's key, as the proposing node of an online change does (never with client code: the
// driver is under another licence).
func resetCredential(password string, plan resetPlan) (cluster.UserCredential, error) {
	params := DefaultArgon2Params()
	salt, keys, err := deriveServerSide(password, params)
	if err != nil {
		return cluster.UserCredential{}, fmt.Errorf("reset password for %q: %w", plan.target.Name, err)
	}
	defer clearKeys(&keys)
	masked, err := maskKeys(plan.key.Mask, salt, keys)
	if err != nil {
		return cluster.UserCredential{}, fmt.Errorf("reset password for %q: %w", plan.target.Name, err)
	}
	return cluster.UserCredential{Salt: salt, MaskNonce: slices.Clone(masked.maskNonce[:]),
		StoredKey: slices.Clone(masked.storedKey[:]), ServerKey: slices.Clone(masked.serverKey[:]),
		Memory: int64(params.Memory), Iterations: int64(params.Iterations), Parallelism: int32(params.Parallelism), PepperKID: plan.kid}, nil
}
