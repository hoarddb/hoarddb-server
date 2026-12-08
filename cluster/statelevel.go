package cluster

// StateLevel is the one version integer of the replicated-state vocabulary and the on-disk
// formats (mixed-build spec 13.6). It is bumped by any change to a command, a command field, a
// value domain a command accepts, a snapshot field, what a command does to the state, or an
// on-disk format, in the same commit that adds its row to stateVersions and regenerates the
// goldens under testdata/. Level 0 is a build from before this check. The numbering restarted at 1
// in the first release (1.1): the development levels before it are not supported, and a release's
// level is recorded in stateVersions and testdata/state-releases.txt.
const StateLevel uint8 = 7

// StateRange is the levels one build can act at: Min is the lowest it applies and writes, Max
// the highest it can apply, Writes what it emits now. v1.2 declares Min == Max == Writes ==
// StateLevel (6), so two builds overlap only when they are the same level; from the first release
// that raises the level on, Min is the previous release's level (MinStateLevel), with no change to
// the handshake bytes or the check.
type StateRange struct {
	Min, Max, Writes uint8
}

// BuildStateRange is the range this build declares: from MinStateLevel to StateLevel.
func BuildStateRange() StateRange {
	return StateRange{Min: MinStateLevel(), Max: StateLevel, Writes: StateLevel}
}

// Overlaps reports whether a node declaring peer and a node declaring r can act together: the
// ranges share a level, and what each writes is inside what the other applies.
func (r StateRange) Overlaps(peer StateRange) bool {
	if !r.Valid() || !peer.Valid() || r == (StateRange{}) || peer == (StateRange{}) {
		return false
	}
	if peer.Max < r.Min || r.Max < peer.Min {
		return false
	}
	return peer.Writes >= r.Min && peer.Writes <= r.Max && r.Writes >= peer.Min && r.Writes <= peer.Max
}

// Valid reports whether r is a range a build can declare: all zeros (none declared) or
// 1 <= Min <= Writes <= Max.
func (r StateRange) Valid() bool {
	if r == (StateRange{}) {
		return true
	}
	return r.Min >= 1 && r.Min <= r.Writes && r.Writes <= r.Max
}

// WritingAt is the range a node that declares r advertises once it has applied cluster version
// version (rolling-upgrades contract R1): Min and Max as declared, and Writes = max(version, Min),
// which is Min when version is 0 (the node holds no state). The Writes r itself carries is not
// read: a node writes what its applied state lets it write, never a declared constant (the
// v1.4 BuildStateRange declares Writes = Max, which a node without state must not advertise).
func (r StateRange) WritingAt(version uint8) StateRange {
	return StateRange{Min: r.Min, Max: r.Max, Writes: max(version, r.Min)}
}

// JoinAdmits is the join rule of a leader whose applied cluster version is version (contract R6,
// cluster-version spec 6.4): the joiner's range must contain the version (joiner.Min <= version <=
// joiner.Max). A zero joiner range (a build from before the check) is never admitted. The joiner's
// Writes is not judged: a joiner that holds state of another cluster is refused by the identity
// cross-checks, and one of this cluster is a member, judged at its connections.
func JoinAdmits(version uint8, joiner StateRange) bool {
	return joiner.Min >= 1 && joiner.Min <= version && version <= joiner.Max
}

// AcceptorAdmits is the rule a node applies to a peer's handshake: own is the range the node
// declares (its Writes is ignored and derived from ownVersion with WritingAt, so a caller may pass
// it as zero), ownVersion and ownStateSeq what it has applied, peer and peerStateSeq what the
// handshake carries. It is Overlaps with one exception: the node does not judge its own Writes
// against the peer's range when the peer is ahead of it, which is when the peer writes a version
// above ownVersion that own still runs and has applied more state (peerStateSeq > ownStateSeq).
// That is a leader bringing a lagging or a stateless node up. The handshake carries no version, so
// a node held below its Min whose state_seq is above a lagging member's is admitted by that member
// too; the ring format refused at open keeps a held node out of a cluster (note D12). The converse
// also holds: a peer one release ahead whose state_seq is not above the node's (two fresh nodes at
// seq 0, say) is refused, and the refusal text still says "more than one release newer", because
// the text sees no state_seq. The case clears once the leader has applied a command, and a real
// cluster's leader always has (BOOTSTRAP is seq 1) (note, backlog r2-m5).
func AcceptorAdmits(own StateRange, ownVersion uint8, ownStateSeq uint64, peer StateRange, peerStateSeq uint64) bool {
	own = own.WritingAt(ownVersion)
	if own.Min == 0 || !own.Valid() || !peer.Valid() || peer == (StateRange{}) {
		return false
	}
	if own.Overlaps(peer) {
		return true
	}
	if peer.Max < own.Min || own.Max < peer.Min || peer.Writes < own.Min || peer.Writes > own.Max {
		return false
	}
	return peer.Writes > ownVersion && peerStateSeq > ownStateSeq
}
