package cluster

// StateVersionRow maps one state level to the first release that carries it. FirstRelease is
// empty until a release ships the level; once set it is never edited
// (TestEveryStateLevelHasARowAndRowsOnlyGrow), because an operator is told to upgrade to it.
type StateVersionRow struct {
	Level        uint8
	FirstRelease string
}

// stateVersions has one row per level, contiguous from 1. Adding a row is part of the commit that
// bumps StateLevel.
//
// The convention MinStateLevel reads: FirstRelease is recorded only on the level a release shipped
// at, its final level, which is the level StateLevel had in the release commit. The development
// levels of a cycle, below it, keep FirstRelease empty, and so do the levels after it until the
// next release commit records its own. A row of an intermediate level that named the release
// would make MinStateLevel of the next cycle that level, a cluster version no released build ran,
// and refuse nothing it should while admitting a range no release declared.
var stateVersions = []StateVersionRow{
	{Level: 1, FirstRelease: "1.1"},
	// The committed trust chain: member keys, the genesis record and the admission ledger in the
	// state, signed membership commands, and the member state removed.
	{Level: 2},
	// Store verbs 6 (push many) and 7 (put many) in an op record.
	{Level: 3},
	// ALTER_DATABASE is checked by the state machine (CheckAlterRF: raise only, bounded by the voters and
	// data members, refused while a member is down, leaving or a joiner holds pairs, or copies are still
	// being made), CREATE_DATABASE at one copy is refused while a joiner holds pairs (CheckCreateRF1), and
	// ALTER_DATABASE is relayable.
	{Level: 4},
	// SEEDED and RETIRE carry the sender's incarnation, and the state machine refuses one whose
	// incarnation is not the member row's (CONFLICT, stale seed report), so a report built before a
	// replace or a return cannot set the bits that clear dropped.
	{Level: 5},
	// The peers exchange POSITION_BATCH_QUERY and POSITION_BATCH_REPLY (kinds 0x2F and 0x30,
	// BUG-0973): a build without them must be refused at the handshake.
	{Level: LevelPositionBatch},
	// The state and its snapshot carry prior_stop_bound_ms and prior_stop_bound_seq, and SET_SETTING
	// keeps them: the stop bound in force before the latest lowering of step_down_ms or heartbeat_ms
	// (BUG-0814). A build without them cannot read the state, and one that reads it ignores the
	// history a lowering needs. The user row and the credential of USER_BOOTSTRAP, USER_CREATE and
	// USER_ALTER hold algo "scram-argon2id", mask_nonce, stored_key and server_key in place of hash:
	// logins became a challenge-response exchange, and a build without the fields cannot read them.
	// The user row also loses epoch, the token revocation counter, with the tokens it revoked
	// (login_generation stays and ends sessions); this level ships in no release before 1.3, so the
	// goldens were regenerated here rather than a level 8 added. The peers exchange READ_INDEX_REQ
	// and READ_INDEX_REPLY (kinds 0x31 and 0x32), a login's read index apart from LEASE_REQ.
	// Release 1.3 shipped at this level, so the row records it: without it MinStateLevel of the
	// next cycle is the level itself (8), and release 1.4 refuses a 1.3 directory and its peers.
	{Level: 7, FirstRelease: "1.3"},
	// A removed member is marked removed only after its vote is taken (the applier refuses a removed
	// row that still votes), REMOVE_MEMBER (kind 0x04) is deleted, and a finalize leaves removed rows
	// out of the members it compares. The ring format moves with it (16). This is the one row of
	// the 1.4 cycle: buffered durability's bump shares it, and a level 9 is never added for it.
	// CREATE_DATABASE carries durability ("durable" or "buffered", absent is durable), ALTER_DATABASE
	// carries durability in place of rf (one of the two), and a database row of the snapshot carries
	// durability when it is buffered. A build without them cannot read
	// the row, and a buffered database must not be created in a cluster that still runs a build that
	// would acknowledge it as durable. The peers exchange FORWARD_REWRITE and FORWARD_REWRITE_REPLY
	// (kinds 0x35 and 0x36), a step of a drop bucket or an alter bucket sent to the member that owns
	// the "_buckets" key it rewrites; a member sends one only once this level is committed
	// (FeatureForwardedRewrite), so a build without the kinds never receives it. The peers also
	// exchange DUMP_PIN and DUMP_PIN_REPLY (kinds 0x37 and 0x38), sent only once this level is
	// committed (FeatureDumpSnapshot). CATCHUP_REQ carries a kind byte, sent only once this level is committed
	// (FeatureCatchUpKind). HANDOFF_READY (kind 0x06) carries a position per pair in a form
	// that only a member that has applied this level sends (FeatureReadyPositions); every 1.4 build
	// decodes both forms, and nothing of it is stored. FORWARD_READ sub-kind 4, the vouched declaration
	// read, is sent only once this level is committed (FeatureVouchedDeclarationRead). The local seed
	// record carries a retired-intact bit in its flags byte, written only once this level is committed
	// (FeatureRetiredIntactRecord); the on-disk golden's line for it was added inside this level. The
	// member row carries down_since_epoch and live_since_epoch, the two paths in the snapshot, gated
	// by FeatureHoldFacts, which also gates the hold facts record and the hold rule.
	// FORWARD_READ's snapshot flag (bit 7 of the sub-kind, a read through a dump session) is sent
	// only once this level is committed (FeatureDumpSnapshot); it is stored nowhere, and its golden
	// line was added inside this level too.
	// The log writes segment format 3, a 32-byte header with a checksum, once the ring FORMAT marker is at
	// this level's format (FeatureCheckedLogHeader); it reads formats 1 to 3, and nothing of it is replicated.
	// Release 1.4 ships at this level, so the row records it: without it the next release's
	// MinStateLevel stays 7, not 8, and status and the refusals cannot name the release to run.
	{Level: 8, FirstRelease: "1.4"},
}

// LevelPositionBatch is the cluster version that brought POSITION_BATCH_QUERY: a build below it
// cannot answer the batch, and the handshake refuses it. The row above is written with it, so a
// re-bump that puts another level before it breaks the contiguous rows until this moves too.
const LevelPositionBatch uint8 = 6

// StateVersions returns a copy of the release table.
func StateVersions() []StateVersionRow {
	return append([]StateVersionRow(nil), stateVersions...)
}

// ReleaseOf returns the first release that carries level, or "" when none is recorded.
func ReleaseOf(level uint8) string {
	for _, row := range stateVersions {
		if row.Level == level {
			return row.FirstRelease
		}
	}
	return ""
}

// firstRollingLevel is the first level v1.3 reads. v1.2 shipped at level 6, and there is no v1.2 to
// v1.3 path, so no build runs a cluster version or opens
// a directory below it, whatever the release table says; a v1.2 directory is refused at the FORMAT
// marker (RingFormatV12Refusal). Rolling upgrades begin from this level.
const firstRollingLevel uint8 = 7

// FirstRollingLevel is the first level v1.3 reads, below which no build runs a cluster version or
// opens a directory. The ring format check reads it to tell a directory one release behind, which
// the cluster can bring up, from one of the v1.1 line, which only dump and restore moves.
func FirstRollingLevel() uint8 { return firstRollingLevel }

// MinStateLevel is the lowest cluster version this build runs: the level of the previous release,
// which is the newest row below StateLevel that records a release, or StateLevel itself when no
// earlier release is recorded, and never below firstRollingLevel. A level is not a release: the
// level moves once per merge that changes the vocabulary, so one release cycle spans several
// levels, and only a released level is a cluster version an operator can have left a directory at.
func MinStateLevel() uint8 {
	return minStateLevelFor(stateVersions, StateLevel)
}

// minStateLevelFor is MinStateLevel over a given table and level: the table's answer raised to
// firstRollingLevel, so the floor is testable for a level and a table other than the build's.
func minStateLevelFor(rows []StateVersionRow, level uint8) uint8 {
	return max(firstRollingLevel, minStateLevelOf(rows, level))
}

// minStateLevelOf is MinStateLevel over a given table and current level, for the test of the rule.
func minStateLevelOf(rows []StateVersionRow, level uint8) uint8 {
	previous := level
	for _, row := range rows {
		if row.Level < level && row.FirstRelease != "" {
			previous = row.Level
		}
	}
	return previous
}
