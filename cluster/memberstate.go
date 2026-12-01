package cluster

import "fmt"

// MemberState is a member's state as one byte on the wire. The values are
// defined here and nowhere else (conventions section 14): `members`,
// PROBE_REPLY and every driver's table carry them.
type MemberState uint8

// The six member states and their frozen wire bytes. The first five are the first release's;
// MemberRemoved came at LevelMemberRemoved, and a build from before that level does not read it.
const (
	MemberJoining MemberState = 1
	MemberActive  MemberState = 2
	MemberDown    MemberState = 3
	MemberLeaving MemberState = 4
	MemberDead    MemberState = 5
	// MemberRemoved is a member taken out by a removal: it holds nothing, is not ranked and votes
	// for nothing, and its connections are refused. It is not MemberLeaving, which still owns and
	// serves (replication admission spec 3.1).
	MemberRemoved MemberState = 6
)

// LevelMemberRemoved is the cluster version from which a member may be removed. The first
// release's builds refuse byte 6 inside DecodeMemberState, so the byte must never be in a state
// one of them could be handed: the state machine writes it only into a cluster that runs this
// version or a later one, and a build that cannot run that version is turned away by the
// version checks (the handshake range, a snapshot's cluster_version, the CLUSTER_VERSION marker)
// before it decodes anything.
const LevelMemberRemoved uint8 = 2

// String returns the state's word as `nodes` prints it.
func (s MemberState) String() string {
	switch s {
	case MemberJoining:
		return "joining"
	case MemberActive:
		return "active"
	case MemberDown:
		return "down"
	case MemberLeaving:
		return "leaving"
	case MemberDead:
		return "dead"
	case MemberRemoved:
		return "removed"
	}
	return fmt.Sprintf("state(%d)", uint8(s))
}

// DecodeMemberState reads a wire byte. Any byte outside 1..6 is refused with
// INVALID_ARGUMENT, because a state this build does not know cannot be
// ranked safely.
func DecodeMemberState(b byte) (MemberState, error) {
	if b < byte(MemberJoining) || b > byte(MemberRemoved) {
		return 0, &Error{
			Code:    CodeInvalidArgument,
			Message: fmt.Sprintf("member state byte %d is not a state: use 1 joining, 2 active, 3 down, 4 leaving, 5 dead or 6 removed", b),
		}
	}
	return MemberState(b), nil
}

// memberStateNeedsVersion is the refusal of a member state the cluster's version does not carry
// yet, in the words of the feature refusal (cluster-version spec 7.5), or nil. It is the writer's
// check: readers accept every state their build knows.
func memberStateNeedsVersion(state MemberState, clusterVersion uint8) error {
	if state != MemberRemoved || clusterVersion >= LevelMemberRemoved {
		return nil
	}
	return &Error{Code: CodeInvalidArgument, Message: fmt.Sprintf(
		"The member state %s needs cluster version %d, and this cluster runs version %d, so it is off. Every member must run a build that supports version %d, and the cluster must then be finalized to it.",
		state, LevelMemberRemoved, clusterVersion, LevelMemberRemoved)}
}
