package control

import (
	"context"
	"fmt"
	"net"

	"github.com/hoarddb/hoarddb-server/transport"
)

// callOnOwnConnection is the rule for every call that can wait on a peer's apply, a dial or a
// signature: it travels on a connection of its own, closed on return, and never on the shared
// member client. That client carries one call at a time to each peer, and this node's lease
// renewals and probes use it; a call that held its turn for seconds would lapse the lease of a
// healthy node (BUG-1031). A new kind of control call that may wait on anything but a local
// read goes through here; label names the message in errors and doing says what the call was for.
// TestEveryControlKindDeclaresAConnectionPolicy enforces the rule from controlKindPolicies, and
// TestEveryOwnConnectionKindLeavesTheLeaseAskFree proves it by holding each own kind.
func (c *Control) callOnOwnConnection(ctx context.Context, member, label, doing string, msg transport.ControlMessage) (transport.ControlMessage, error) {
	addr, ok := c.cfg.Addr(member)
	if !ok {
		return nil, fmt.Errorf("member %q has no control address; run 'nodes' to list the members", member)
	}
	message, err := transport.NewControlMessage(c.envelope(), msg)
	if err != nil {
		return nil, fmt.Errorf("encode %s for %s: %w", label, member, err)
	}
	client := transport.NewChannelClient(addr, transport.ChannelControl, c.cfg.Hello)
	if c.cfg.Dial != nil {
		client.SetDialer(func(ctx context.Context, addr string) (net.Conn, error) { return c.cfg.Dial(ctx, member, addr) })
	}
	raw, err := client.Call(ctx, message)
	if closeErr := client.Close(); err == nil && closeErr != nil {
		err = closeErr
	}
	if err != nil {
		return nil, fmt.Errorf("%s: %w", doing, err)
	}
	decoded, err := raw.Control()
	if err != nil {
		return nil, fmt.Errorf("%s reply from %s: %w", label, member, err)
	}
	return decoded, nil
}

// RelayProposal sends one cluster command to member leader and returns the leader's answer.
// It is one request and one reply on the control channel; the leader never passes it on, so a
// command crosses at most one hop. A transport failure is an error, and the caller must treat
// that attempt as undecided: the command may have been applied although no reply came back.
//
// The leader answers only after it has applied the command, so the call travels on a connection
// of its own (see callOnOwnConnection): a stalled apply must not hold this node's lease ask.
func (c *Control) RelayProposal(ctx context.Context, leader string, req transport.RelayProposal) (transport.RelayReply, error) {
	reply, err := c.callOnOwnConnection(ctx, leader, "RELAY_PROPOSAL", "control call to "+leader, req)
	if err != nil {
		return transport.RelayReply{}, err
	}
	answer, ok := reply.(transport.RelayReply)
	if !ok {
		return transport.RelayReply{}, fmt.Errorf("%s answered RELAY_PROPOSAL with %T, want RELAY_PROPOSAL_REPLY", leader, reply)
	}
	return answer, nil
}

// RelayMembership sends one membership command to member leader and returns the leader's answer.
// Like RelayProposal it is one request and one reply, the leader never passes it on, and a
// transport failure leaves the outcome unknown: the caller asks again with the same request id.
// A join runs several Raft operations on the leader and can wait on a dial; it takes its own
// connection like every call in this file.
func (c *Control) RelayMembership(ctx context.Context, leader string, req transport.MembershipRelay) (transport.MembershipRelayReply, error) {
	reply, err := c.callOnOwnConnection(ctx, leader, "MEMBERSHIP_RELAY", "membership relay to "+leader, req)
	if err != nil {
		return transport.MembershipRelayReply{}, err
	}
	answer, ok := reply.(transport.MembershipRelayReply)
	if !ok {
		return transport.MembershipRelayReply{}, fmt.Errorf("%s answered MEMBERSHIP_RELAY with %T, want MEMBERSHIP_RELAY_REPLY", leader, reply)
	}
	return answer, nil
}

// RequestPepper asks member for the cluster's password key (ring user store spec 5.3). The key's
// bytes cross only the pinned session of the connection this call opens and closes.
func (c *Control) RequestPepper(ctx context.Context, member string, req transport.PepperRequest) (transport.PepperReply, error) {
	reply, err := c.callOnOwnConnection(ctx, member, "PEPPER_REQUEST", "asking "+member+" for the cluster's password key", req)
	if err != nil {
		return transport.PepperReply{}, err
	}
	answer, ok := reply.(transport.PepperReply)
	if !ok {
		return transport.PepperReply{}, fmt.Errorf("%s answered PEPPER_REQUEST with %T, want PEPPER_REPLY", member, reply)
	}
	return answer, nil
}

// RequestVoteSign asks voter to sign the ledger entry that records this node's own vote at ledger
// position req.Position.
func (c *Control) RequestVoteSign(ctx context.Context, voter string, req transport.VoteSignRequest) (transport.VoteSignReply, error) {
	reply, err := c.callOnOwnConnection(ctx, voter, "VOTE_SIGN_REQUEST", "asking "+voter+" to sign this node's vote", req)
	if err != nil {
		return transport.VoteSignReply{}, err
	}
	answer, ok := reply.(transport.VoteSignReply)
	if !ok {
		return transport.VoteSignReply{}, fmt.Errorf("%s answered VOTE_SIGN_REQUEST with %T, want VOTE_SIGN_REPLY", voter, reply)
	}
	return answer, nil
}

// AppliedStateSeq asks member for the state_seq of the committed state it has applied. It
// sends the PROBE message, whose reply already carries that figure, and records nothing in
// the failure detector: a node that wants to know how far behind the leader it is must not
// start a failure run because the leader answered slowly.
func (c *Control) AppliedStateSeq(ctx context.Context, member string) (uint64, error) {
	nonce := c.nonce.Add(1)
	reply, err := c.call(ctx, member, transport.Probe{Nonce: nonce})
	if err != nil {
		return 0, err
	}
	answer, ok := reply.(transport.ProbeReply)
	if !ok || answer.Nonce != nonce {
		return 0, fmt.Errorf("%s answered PROBE with %T for another request, want its PROBE_REPLY", member, reply)
	}
	return answer.AppliedStateSeq, nil
}
