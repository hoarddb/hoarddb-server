package wire

import (
	"context"
	"crypto/ed25519"
	entropy "crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/peer"
	"github.com/hoarddb/hoarddb-server/transport"
	"github.com/hoarddb/hoarddb-server/version"
)

// identityAskTimeout bounds one IDENTITY_REQUEST when the caller's context sets no deadline.
const identityAskTimeout = 5 * time.Second

// NodeIdentity is what a node told the leader about itself over the identity channel, after the
// leader checked it against the id and address the operator typed.
type NodeIdentity struct {
	// ID and Addr are what the operator typed and the node confirmed.
	ID, Addr string
	// Incarnation is the node's incarnation, the one its later handshakes carry.
	Incarnation int64
	// Witness is the node's own cluster.witness setting.
	Witness bool
	// HoldsRaftState is true when the node bootstrapped or was joined before.
	HoldsRaftState bool
	// ClusterID is the node's cluster, zero for a node that belongs to none.
	ClusterID [16]byte
	// ClientAddr is the address drivers connect to on the node, empty when it publishes none. It has
	// passed cluster.ValidateClientAddr against the data address the pinned key vouches for.
	ClientAddr string
	// Range is the state-level range the node can act at; the zero value is level 0, a node
	// whose build predates the check.
	Range cluster.StateRange
	// Build is the node's build string, empty when it sent none.
	Build string
	// PublicKey is the ed25519 key the node's identity connection authenticated with: the key a
	// join or a replace commits for it. Nil when the connection ran without TLS (a test).
	PublicKey []byte
}

// serveIdentity answers IDENTITY_REQUEST (plan section 1.4): the facts only this node holds, to a
// caller whose key it holds. A caller it does not know reaches here only while the cluster has not
// reached this node (cluster.Raft.AdmitIdentity), and is answered only when it pushed the cluster's
// ledger and that ledger names it with the key it authenticated with (replication admission spec
// 4.5); from then on this node believes the ledger's keys. The channel server closes the connection after the answer. A request
// with the admit bit also ends the BUG-0870 guard's hold on a node that opened to join with no Raft
// state (cluster.Raft.Admit): the asker is a pinned peer whose join, or retried join, is about to add
// this node, and only that ask sets the bit. A plain ask changes nothing.
func (n *Node) serveIdentity(_ context.Context, from transport.Handshake, req transport.Message) (*transport.Message, error) {
	if n.cl == nil {
		return nil, errStarting
	}
	if !n.cl.serving.Load() {
		return nil, n.openingAnswer(from, req)
	}
	if req.Env.Kind != transport.KindIdentityRequest {
		return nil, fmt.Errorf("%w: kind 0x%02x is not an IDENTITY_REQUEST", transport.ErrInvalidKind, req.Env.Kind)
	}
	request, err := DecodeIdentityRequest(req.Body)
	if err != nil {
		return nil, err
	}
	if err := n.takePushedLedger(from, request.Ledger); err != nil {
		return nil, err
	}
	nonce := request.Nonce
	state := n.raft.State()
	body, err := EncodeIdentityReply(IdentityReply{
		Nonce: nonce, Incarnation: n.incarnation, Witness: n.cfg.Witness,
		HoldsRaftState: n.raft.HoldsState(),
		ClusterID:      state.ClusterID, DataAddr: n.dataAddr(), NodeID: n.cfg.NodeID, ClientAddr: n.cfg.ClientAddr,
		Range: n.stateRange(), Build: version.Version,
	})
	if err != nil {
		return nil, fmt.Errorf("answering an identity request: %w", err)
	}
	if request.Admit {
		admitWithFloor(!n.raft.Restarted() && state.StateSeq == 0, req.Env.StateSeq, n.cl.noteAdmission, n.raft.Admit)
	}
	return &transport.Message{
		Env:  transport.Envelope{Version: transport.EnvelopeVersion, Kind: transport.KindIdentityReply, Epoch: uint64(state.Epoch), StateSeq: uint64(state.StateSeq)},
		Body: body,
	}, nil
}

// openingAnswer is what a node that has not finished opening answers an identity request with:
// "still opening; retry shortly" to a caller it can authenticate, and nothing at all (the connection
// is dropped) to any other (BUG-0912). It authenticates a caller whose key its Raft already holds
// for the id it claims (its own log's, once Raft is open), or one whose request pushes a ledger
// that replays from the cluster this node expects (its --cluster-identity, else the identity it is
// bound to, else the ledger's own genesis record) and names the caller with the key it
// authenticated with. A node run without key checks (a test) answers every caller.
func (n *Node) openingAnswer(from transport.Handshake, req transport.Message) error {
	if n.cl.opts.InsecureTestOnly {
		return errStarting
	}
	if rf := n.cl.rf.Load(); rf != nil && rf.IdentityVerified(from) {
		return errStarting
	}
	request, err := DecodeIdentityRequest(req.Body)
	if req.Env.Kind != transport.KindIdentityRequest || err != nil || request.Ledger == nil || from.PeerFingerprint == "" {
		return transport.ErrDropConnection
	}
	expected := n.cl.opts.ClusterIdentity
	if expected == "" {
		if expected, err = cluster.ReadBoundIdentity(n.cfg.Dir); err != nil {
			return transport.ErrDropConnection
		}
	}
	if _, _, err := cluster.CheckPushedLedger(*request.Ledger, from.NodeID, from.PeerFingerprint, expected); err != nil {
		return transport.ErrDropConnection
	}
	return errStarting
}

// takePushedLedger holds a caller this node does not know to the ledger it pushed. A ledger from a
// caller it does know is taken too while the cluster has not reached this node, so a joiner's
// trust follows the latest ledger its leader sent.
func (n *Node) takePushedLedger(from transport.Handshake, ledger *cluster.Ledger) error {
	verified := n.raft.IdentityVerified(from)
	if ledger == nil {
		if verified {
			return nil
		}
		return &cluster.Error{Code: cluster.CodeClusterMismatch, Message: fmt.Sprintf(
			"refused the identity request of %q: node %s does not know its key %s, and the request carried no ledger that names it", from.NodeID, n.cfg.NodeID, from.PeerFingerprint)}
	}
	// A connection with no key is a node run without TLS (a test): there is no key to hold a ledger to.
	if verified && (!n.raft.Receptive() || from.PeerFingerprint == "") {
		return nil
	}
	return n.raft.AcceptPushedLedger(from.NodeID, from.PeerFingerprint, *ledger)
}

// AskIdentity asks the node id at addr who it is, over the identity channel, and applies the
// cross-checks of plan section 1.3. A node the cluster holds a key for is dialled under that key,
// so the identity comes from the authenticated key and the reply's node id is a cross-check of
// it; a node it holds none for (one that is not a member yet) is dialled under no key, and the
// answer carries the key it proved it holds. It changes nothing on either node. A node whose
// state range does not overlap this node's is refused first, with the join text of mixed-build
// spec 9.3.
func (n *Node) AskIdentity(ctx context.Context, id, addr string) (NodeIdentity, error) {
	_, known := n.raft.KeyOf(id)
	// A node the cluster holds a key for is one of its members, which holds the cluster's state
	// by right; only a node with no key is judged as a joiner.
	return n.askIdentity(ctx, id, addr, identityAsk{unverified: !known, registered: known})
}

// identityAsk says how one identity request is made.
type identityAsk struct {
	// registered is true for a node that already holds a committed joining row. That row proves
	// the node is ours, so a node that holds Raft state and names no cluster is not a cluster of
	// its own but a registered joiner that restarted before applying the bootstrap entry, and
	// only the nonce, the id, the cluster it names, the address and the range are judged.
	registered bool
	// vouched is true for a node with no row that this cluster itself sent its Raft state to: a
	// leader added it and the registration was refused or cut (BUG-0971). It is judged as a
	// registered node is, since the state it holds is the one this leader sent.
	vouched bool
	// admit sets the admit bit, which ends the BUG-0870 guard's hold on the node.
	admit bool
	// joining judges the answer's range with the join rule (cluster.JoinAdmits): the node asked is a
	// joiner, or the new node of a replace-node, and must contain the cluster version. Every other
	// ask is of a registered member and judges no range, only reports it: a finalize readiness check
	// counts a member by the range it reports, and a held member must still answer (RU-2 note D5).
	joining bool
	// unverified dials under no key: the node is not a member yet, or it answers for a member
	// that is down or dead and may be another machine with another key. Its key is then read
	// from the connection and committed by the caller.
	unverified bool
	// keyID, with unverified, holds the dial to the key the operator named with --key-id: a node
	// presenting another key fails the TLS handshake and is sent nothing, not even the ledger.
	// statement names the statement for that refusal ("join" or "replace-node").
	keyID, statement string
}

// askIdentity is AskIdentity, made the way ask says.
func (n *Node) askIdentity(ctx context.Context, id, addr string, ask identityAsk) (NodeIdentity, error) {
	if n.cl == nil {
		return NodeIdentity{}, &cluster.Error{Code: cluster.CodeInvalidArgument, Message: "this node is not in a cluster, so it has no peers to ask. Set cluster.enabled: true and restart it"}
	}
	var nonce [8]byte
	if _, err := entropy.Read(nonce[:]); err != nil {
		return NodeIdentity{}, fmt.Errorf("drawing the nonce of an identity request: %w", err)
	}
	if _, bounded := ctx.Deadline(); !bounded {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, identityAskTimeout)
		defer cancel()
	}
	state := n.raft.State()
	send := n.cl.net.Ask
	if ask.unverified {
		send = n.cl.net.AskUnverified
		if ask.keyID != "" {
			send = func(ctx context.Context, peerID, addr string, ch transport.Channel, msg transport.Message) (*transport.Message, ed25519.PublicKey, error) {
				return n.cl.net.AskExpecting(ctx, peerID, addr, ask.keyID, ch, msg)
			}
		}
	}
	reply, answeredWith, err := send(ctx, id, addr, transport.ChannelIdentity, transport.Message{
		Env:  transport.Envelope{Version: transport.EnvelopeVersion, Kind: transport.KindIdentityRequest, Epoch: uint64(state.Epoch), StateSeq: uint64(state.StateSeq)},
		Body: EncodeIdentityRequest(IdentityRequest{Nonce: binary.BigEndian.Uint64(nonce[:]), Admit: ask.admit, Ledger: pushedLedger(state)}),
	})
	var mismatch *peer.KeyMismatchError
	if errors.As(err, &mismatch) {
		return NodeIdentity{}, keyIDRefusal(ask.statement, id, addr, ask.keyID, mismatch.Got)
	}
	if err != nil {
		return NodeIdentity{}, identityUnreachable(id, addr, err)
	}
	if reply.Env.Kind != transport.KindIdentityReply {
		return NodeIdentity{}, identityUnreachable(id, addr, fmt.Errorf("it answered kind 0x%02x, not IDENTITY_REPLY", reply.Env.Kind))
	}
	answer, err := DecodeIdentityReply(reply.Body)
	if err != nil {
		return NodeIdentity{}, identityUnreachable(id, addr, err)
	}
	// The range is judged before the cross-checks: a node on another build that could not sync
	// its state also looks like a node with a cluster of its own, and the range is the cause.
	if ask.joining && !cluster.JoinAdmits(n.raft.ClusterVersion(), answer.Range) {
		return NodeIdentity{}, joinStateRangeRefused(id, addr, answer.Build, answer.Range, n.raft.ClusterVersion())
	}
	identity, err := verifyIdentityAs(answer, binary.BigEndian.Uint64(nonce[:]), id, addr, state.ClusterID, ask.registered || ask.vouched)
	// The key is the one the connection authenticated with, never one the reply states: the TLS
	// handshake proved the node holds it.
	identity.PublicKey = answeredWith
	return identity, err
}

// ledgerPushEvery bounds how often a leader pushes the ledger to one member it cannot reach.
const ledgerPushEvery = 2 * time.Second

// pushLedgerTo pushes the cluster's ledger to member id, which this leader's probe could not reach
// (replication admission spec 3.2 and 4.5). A member that was down while a node joined, or while
// a member's key changed, holds no key for this leader on its disk and refuses every connection
// it makes, so the library could never catch it up. The push is an identity request under the
// member's committed key; the member replays the ledger against its own genesis record's anchor
// and from then on believes the keys it names, this leader's included. A member that already
// believes this leader answers as it always does. At most once per ledgerPushEvery per member. A
// failed push is not reported: a member that is simply down fails it every time, and the probe
// that triggered it already drives what the operator sees (the member's down state).
func (n *Node) pushLedgerTo(ctx context.Context, id string) {
	now := time.Now()
	if last, pushed := n.cl.ledgerPushed.Load(id); pushed && now.Sub(last.(time.Time)) < ledgerPushEvery {
		return
	}
	n.cl.ledgerPushed.Store(id, now)
	state := n.raft.State()
	row, member := reconcileMember(state, id)
	if !member || row.DataAddr == "" || len(state.Genesis) == 0 {
		return
	}
	_, _ = n.askIdentity(ctx, id, row.DataAddr, identityAsk{registered: true}) //nolint:errcheck // see above: the probe reports an unreachable member
}

// pushedLedger is the ledger an identity request carries: the cluster's, so the node asked can
// verify this node from it if it does not know its key yet; nil before the cluster has one.
func pushedLedger(state cluster.ClusterState) *cluster.Ledger {
	if len(state.Genesis) == 0 {
		return nil
	}
	ledger := state.TrustLedger()
	return &ledger
}

// verifyIdentity applies plan section 1.3 to a decoded reply, in the order the plan gives:
// the nonce, the id (I1), the cluster (mismatch), a node that holds state and names no
// cluster (I3) or names this one with no row, the address (I4), the client address (I6).
func verifyIdentity(reply IdentityReply, nonce uint64, id, addr string, ours [16]byte) (NodeIdentity, error) {
	return verifyIdentityAs(reply, nonce, id, addr, ours, false)
}

// verifyIdentityAs is verifyIdentity; registered skips the own-cluster case (see askIdentity).
func verifyIdentityAs(reply IdentityReply, nonce uint64, id, addr string, ours [16]byte, registered bool) (NodeIdentity, error) {
	switch {
	case reply.Nonce != nonce:
		return NodeIdentity{}, identityUnreachable(id, addr, errors.New("its reply answers another request"))
	case reply.NodeID != id:
		return NodeIdentity{}, identityKeyBelongsToAnother(id, addr, reply.NodeID)
	case reply.ClusterID != [16]byte{} && reply.ClusterID != ours:
		return NodeIdentity{}, identityOtherCluster(id, addr, reply.ClusterID, ours)
	case !registered && reply.HoldsRaftState && reply.ClusterID == [16]byte{}:
		return NodeIdentity{}, identityHoldsOwnCluster(id, addr)
	case !registered && reply.HoldsRaftState:
		// No member gave a node with no row this cluster's state: a join that did not finish left
		// it, or a removed member sent it at a term and state_seq of its own choosing, and adding it to the configuration would let
		// that log unseat the leader or run the node on state nobody signed (fourth security pass).
		return NodeIdentity{}, identityHoldsStateWithoutRow(id, addr)
	case reply.DataAddr != addr:
		return NodeIdentity{}, identityAddressDiffers(id, addr, reply.DataAddr)
	}
	if reply.ClientAddr != "" {
		// The data address is the one the node's own pinned key vouches for (the dial was held to
		// it), so the client address is accepted only on that host: the same rule the cluster
		// applies when it commits the row, asked early so the operator hears it from the join.
		if err := cluster.ValidateClientAddr(reply.ClientAddr, addr); err != nil {
			return NodeIdentity{}, identityClientAddrRefused(id, addr, reply.ClientAddr, err)
		}
	}
	return NodeIdentity{
		ID: id, Addr: addr, Incarnation: reply.Incarnation, Witness: reply.Witness,
		HoldsRaftState: reply.HoldsRaftState, ClusterID: reply.ClusterID, ClientAddr: reply.ClientAddr,
		Range: reply.Range, Build: reply.Build,
	}, nil
}

// serveVoteSign answers a voter's VOTE_SIGN_REQUEST: this node's signature on the entry that records
// the asker's own vote, which cluster.Raft.SignVoteFor gives only when this node can see the vote
// is a fact of its Raft configuration. The asker is the handshake's admitted, committed identity.
func (n *Node) serveVoteSign(_ context.Context, from transport.Handshake, req transport.VoteSignRequest) transport.VoteSignReply {
	sig, err := n.raft.SignVoteFor(from.NodeID, int(req.Position))
	if err != nil {
		return transport.VoteSignReply{Message: err.Error()}
	}
	reply := transport.VoteSignReply{Ok: true}
	copy(reply.Signature[:], sig.Sig)
	return reply
}

// askVoteSignature is cluster.RaftConfig.AskVoteSignature: voter's signature on this node's own vote,
// asked over the control channel.
func (n *Node) askVoteSignature(ctx context.Context, voter string, position int) (cluster.LedgerSignature, error) {
	if n.cl == nil || n.cl.ctrl == nil {
		return cluster.LedgerSignature{}, errStarting
	}
	reply, err := n.cl.ctrl.RequestVoteSign(ctx, voter, transport.VoteSignRequest{Position: uint64(position)})
	if err != nil {
		return cluster.LedgerSignature{}, err
	}
	if !reply.Ok {
		return cluster.LedgerSignature{}, fmt.Errorf("%s did not sign this node's vote: %s", voter, reply.Message)
	}
	return cluster.LedgerSignature{Signer: voter, Sig: append([]byte(nil), reply.Signature[:]...)}, nil
}
