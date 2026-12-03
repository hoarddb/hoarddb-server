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

// firstRollingLevel is the level v1.2 shipped at. v1.2 broke from v1.1 by dump and restore, so no
// build runs a cluster version or opens a directory below it, whatever the release table says.
const firstRollingLevel uint8 = 6

// FirstRollingLevel is the level v1.2 shipped at, below which no build runs a cluster version or
// opens a directory. The ring format check reads it to tell a directory one release behind, which
// the cluster can bring up, from one of the v1.1 line, which only dump and restore moves.
func FirstRollingLevel() uint8 { return firstRollingLevel }

// MinStateLevel is the lowest cluster version this build runs: the level of the previous release,
// which is the newest row below StateLevel that records a release, or StateLevel itself when no
// earlier release is recorded, and never below firstRollingLevel. A level is not a release: the
// level moves once per merge that changes the vocabulary, so one release cycle spans several
// levels, and only a released level is a cluster version an operator can have left a directory at
// (cluster-version spec 4.1).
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
