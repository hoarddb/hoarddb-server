package cluster

import (
	"context"
	"errors"
	"fmt"

	hraft "github.com/hashicorp/raft"
)

// OwnAddressOutcome is what Raft.UpdateOwnAddress did, for the caller to log: the cluster package
// keeps its Raft library logger at warning level, and the operator lines belong to the node.
type OwnAddressOutcome struct {
	// Updated is true when this node changed its seat or its committed row.
	Updated bool
	// OldAddr and NewAddr are the committed data address before and after an update.
	OldAddr, NewAddr string
	// Warning is a line for the operator when the node is configured at an address it could not
	// move to (W1), or the move was refused and nothing changed. Empty when there is none.
	Warning string
	// Provisional says Warning was judged before this node's log tail replayed, from the committed
	// row as the node had applied it (or the Raft seat when it had applied none), so it may name an
	// address the cluster has since changed. The caller logs it at a lower level than a firm one.
	Provisional bool
}

// ownAddressSeams are the test seams of UpdateOwnAddress; nil in production.
var ownAddressSeams struct {
	afterSoleCheck func(r *Raft)
	afterSeat      func() error
}

// HoldOwnAddressUpdateForTest installs the two seams of UpdateOwnAddress (nil removes one):
// afterSoleCheck runs once the update has been judged allowed, before the library's seat moves, and
// may commit a second member; afterSeat runs after the library's seat moved and before the row is
// proposed, and an error from it ends the update as a crash would. Public because the harness
// lives in another package; set and clear them while no node opens.
func HoldOwnAddressUpdateForTest(afterSoleCheck func(r *Raft), afterSeat func() error) {
	ownAddressSeams.afterSoleCheck, ownAddressSeams.afterSeat = afterSoleCheck, afterSeat
}

// errNoLongerSole ends the proposal of UpdateOwnAddress when a second member's row appeared after
// the sole test.
var errNoLongerSole = errors.New("another member joined while this node was changing its own address")

// SeatOf is the address the library's Raft configuration holds for id, and whether it names id.
func (r *Raft) SeatOf(id string) (addr string, found bool, err error) {
	conf, err := r.configuration()
	if err != nil {
		return "", false, err
	}
	for _, server := range conf.Servers {
		if string(server.ID) == id {
			return string(server.Address), true, nil
		}
	}
	return "", false, nil
}

// soleMember is the sole test of UpdateOwnAddress, made on both books (the member rows and the
// library's configuration): no row but this node's is anything other than removed, and the
// configuration names only this node. A removed row is a retained fact about a node that is gone;
// a configuration server with no row is a join that was cut, and either would still dial the old
// address.
func soleMember(st ClusterState, servers []string, self string) bool {
	if len(servers) != 1 || servers[0] != self {
		return false
	}
	for _, member := range st.Members {
		if member.ID != self && member.State != MemberRemoved {
			return false
		}
	}
	return true
}

func configuredIDs(conf hraft.Configuration) []string {
	ids := make([]string, len(conf.Servers))
	for i, server := range conf.Servers {
		ids[i] = string(server.ID)
	}
	return ids
}

func seatIn(conf hraft.Configuration, id string) string {
	for _, server := range conf.Servers {
		if string(server.ID) == id {
			return string(server.Address)
		}
	}
	return ""
}

// UpdateOwnAddress makes this node's committed row and its seat in the library's configuration
// name the address it is configured with now (RaftConfig.DataAddr and ClientAddr), when it is the
// sole member. A restarted founder whose advertise address changed would otherwise keep both old
// values for good: the library reads its configuration from disk and nothing compares it again.
//
// The order is the point. The change is first run against the applied state (DryRun), so a refusal
// leaves the seat and the row as they were; then the library's AddVoter for this node's own id
// (which only changes the address of an id that already votes), then REGISTER_MEMBER at the row's
// own incarnation and key, whose same-incarnation arm rewrites the address and appends one ledger
// entry. The proposal judges "sole" again on the state it is stamped on, and a second member that
// appeared puts the seat back. Each step is derived from comparisons made at every start, so a
// crash between the seat and the row is finished by the next start. It never calls RegisterJoiner,
// whose refused path removes the node's own id from the configuration.
//
// A node with other members changes nothing and says so: a second member has been told the old
// address and dials it. It runs in the open sequence, before the node serves anyone.
//
// Cost: one configuration read and one state read per start, O(1) in buckets; a commit only when
// an address changed. No new kind and no state-level change.
func (r *Raft) UpdateOwnAddress() (OwnAddressOutcome, error) {
	self, want, wantClient := r.cfg.NodeID, r.cfg.DataAddr, r.cfg.ClientAddr
	if want == "" {
		return OwnAddressOutcome{}, nil
	}
	r.voterMu.Lock()
	defer r.voterMu.Unlock()
	conf, err := r.configuration()
	if err != nil {
		return OwnAddressOutcome{}, err
	}
	servers, seat := configuredIDs(conf), seatIn(conf, self)
	if len(servers) == 0 {
		return OwnAddressOutcome{}, nil // a node opened to join holds no configuration yet
	}
	if len(servers) == 1 && servers[0] == self {
		if !r.cfg.Bootstrap {
			// A node started to join (it has a seed list) waits for its peers and never makes its
			// open wait on its own log; only a founder, which waits for it already (commitBootstrap),
			// moves its own address.
			if seat == want {
				return OwnAddressOutcome{}, nil
			}
			return OwnAddressOutcome{Warning: fmt.Sprintf(
				"this node is the only member, is committed at %s and is configured at %s, but it was started with a seed list (HOARDDB_SEED_NODES), so it keeps its committed address. "+
					"Start it without HOARDDB_SEED_NODES so it opens as the founder and updates its own address, or set the advertise address back to %s",
				seat, want, seat)}, nil
		}
		// Sole in the library's book: wait for the log to be applied, so the rows read below are
		// the committed ones and not a snapshot's.
		if err := r.waitForLeadership(); err != nil {
			return OwnAddressOutcome{}, err
		}
		if err := r.raft.Barrier(raftApplyTimeout).Error(); err != nil {
			return OwnAddressOutcome{}, fmt.Errorf("wait for the log to be applied before changing this node's address: %w", err)
		}
	}
	st := r.State()
	i, hasRow := st.memberIndex(self)
	committed := seat
	if hasRow {
		committed = st.Members[i].DataAddr
	}
	if !soleMember(st, servers, self) {
		if committed == want {
			return OwnAddressOutcome{}, nil
		}
		return OwnAddressOutcome{Warning: r.addressKeptLine(committed, want), Provisional: len(servers) != 1 || servers[0] != self}, nil
	}
	if !hasRow {
		return OwnAddressOutcome{}, nil // the founder's BOOTSTRAP has not committed; it will carry want
	}
	row := st.Members[i]
	if row.DataAddr == want && row.ClientAddr == wantClient && seat == want {
		return OwnAddressOutcome{}, nil
	}
	moved := row
	moved.DataAddr, moved.ClientAddr = want, wantClient
	if err := r.dryRunOwnAddress(moved); err != nil {
		return OwnAddressOutcome{Warning: fmt.Sprintf(
			"this node is committed at %s (client address %q) and is configured at %s (client address %q), and the cluster refused the change: %v. "+
				"Nothing was changed. Set cluster.advertise (HOARDDB_CLUSTER_ADVERTISE) and the tcp address keys back to %s, or fix the value named above, then restart it",
			row.DataAddr, row.ClientAddr, want, wantClient, err, row.DataAddr)}, nil
	}
	if gate := ownAddressSeams.afterSoleCheck; gate != nil {
		gate(r)
	}
	movedSeat := seat != want
	if movedSeat {
		if err := r.raft.AddVoter(hraft.ServerID(self), hraft.ServerAddress(want), 0, raftApplyTimeout).Error(); err != nil {
			return OwnAddressOutcome{}, fmt.Errorf("move this node's seat in the Raft configuration from %s to %s: %w", seat, want, r.proposeError(err))
		}
		if gate := ownAddressSeams.afterSeat; gate != nil {
			if err := gate(); err != nil {
				return OwnAddressOutcome{}, err
			}
		}
	}
	if err := r.proposeOwnAddress(moved); err != nil {
		if errors.Is(err, errNoLongerSole) {
			if movedSeat {
				if putBack := r.raft.AddVoter(hraft.ServerID(self), hraft.ServerAddress(seat), 0, raftApplyTimeout).Error(); putBack != nil {
					return OwnAddressOutcome{}, errors.Join(err, fmt.Errorf("put this node's seat back at %s: %w", seat, putBack))
				}
			}
			return OwnAddressOutcome{Warning: r.addressKeptLine(row.DataAddr, want)}, nil
		}
		return OwnAddressOutcome{}, fmt.Errorf("commit this node's new address %s (it was %s): %w. Restart the node: the update is finished from what the disk holds", want, row.DataAddr, err)
	}
	return OwnAddressOutcome{Updated: true, OldAddr: row.DataAddr, NewAddr: want}, nil
}

// addressKeptLine is W1: a member keeps its committed address in this release.
func (r *Raft) addressKeptLine(committed, configured string) string {
	return fmt.Sprintf("this node is committed at %s and is configured at %s; a member keeps its address in this release. "+
		"Set cluster.advertise back to %s, or run 'replace-node %s --with %s@<host:port>' from another member, with %s as <host:port>",
		committed, configured, committed, r.cfg.NodeID, r.cfg.NodeID, configured)
}

// ownAddressCommand is the REGISTER_MEMBER that rewrites this node's own row to moved: the same
// incarnation and key, so the same-incarnation arm of the applier takes it, with the node's current
// witness flag, the real range and a placing set of the right size (the arm validates it and
// stores none).
func (r *Raft) ownAddressCommand(st ClusterState, moved Member) Command {
	entry := LedgerEntry{Kind: LedgerAdmit, Row: moved.TrustRow()}
	body := RegisterMemberBody(moved, make([]byte, seedBitmapBytes), r.Range(), r.SignEntry(st, entry))
	return Command{Version: CommandVersion, Kind: CommandRegisterMember, BaseSeq: uint64(st.StateSeq), Body: body}
}

// dryRunOwnAddress runs the command against the applied state without committing it, stamping
// again when the state moved under it.
func (r *Raft) dryRunOwnAddress(moved Member) error {
	var err error
	for range proposeStamps {
		if err = r.DryRun(context.Background(), r.ownAddressCommand(r.State(), moved)); !isStateMoved(err) {
			break
		}
	}
	return err
}

// proposeOwnAddress commits the command, judging "sole" again on the state each stamp is made on:
// the seat is moved outside the state machine and cannot be conditional on it.
func (r *Raft) proposeOwnAddress(moved Member) error {
	var err error
	for range proposeStamps {
		_, err = r.stampAndProposeOrAbort(CommandRegisterMember, func(st ClusterState) ([]byte, error) {
			conf, confErr := r.configuration()
			if confErr != nil {
				return nil, confErr
			}
			if !soleMember(st, configuredIDs(conf), r.cfg.NodeID) {
				return nil, errNoLongerSole
			}
			return r.ownAddressCommand(st, moved).Body, nil
		})
		if !isStateMoved(err) {
			break
		}
	}
	return err
}
