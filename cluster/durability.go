package cluster

import "fmt"

// The refusals of buffered durability (buffered-durability spec 5.1). Each names the database,
// says whether anything changed and gives the command that fixes it. They are functions of their
// arguments so the state machine, the node's pre-checks and the admin server answer in one voice.

// BufferedRFRefusal is R1: a create asks for a buffered database with more than one copy.
func BufferedRFRefusal(database string, rf int32) string {
	return fmt.Sprintf("Database %q: durability: buffered keeps one copy in this release, and this create asks for replication_factor %d. Nothing was created. "+
		"Run 'create database %s { replication_factor: 1, durability: buffered }', or leave out durability to keep every acknowledged write durable with %d copies.",
		database, rf, database, rf)
}

// BufferedMemoryRefusal is R2: a create asks for a buffered memory database.
func BufferedMemoryRefusal(database string) string {
	return fmt.Sprintf("Database %q: a memory database writes no log, so there is nothing to buffer and it is already lost on restart. Nothing was created. Leave out durability.", database)
}

// BufferedRaiseRefusal is R3: a raise of the replication factor of a buffered database to rf.
func BufferedRaiseRefusal(database string, rf int) string {
	return fmt.Sprintf("Database %q is buffered (durability: buffered) and keeps one copy in this release, so its replication factor cannot be raised. Nothing was changed. "+
		"Run 'alter database %s { durability: durable }' first, then 'alter database %s { replication_factor: %d }'.", database, database, database, rf)
}

// MakeBufferedRefusal is R4: an alter asks a durable database to become buffered.
func MakeBufferedRefusal(database string) string {
	return fmt.Sprintf("Database %q keeps every acknowledged write durable, and making it buffered is not supported in this release. Nothing was changed. "+
		"Create a new database with 'create database <name> { replication_factor: 1, durability: buffered }' and load it with the restore or ingest command's --buffered flag.", database)
}

// AlreadyBufferedRefusal is R4b: an alter asks a buffered database to become buffered.
func AlreadyBufferedRefusal(database string) string {
	return fmt.Sprintf("Database %q is already buffered. Nothing was changed. Run 'describe database %s' to see its durability.", database, database)
}

// AlterBothRefusal is R5: one alter sets both the replication factor and the durability.
func AlterBothRefusal(database string) string {
	return fmt.Sprintf("Database %q: this alter sets both replication_factor and durability, and one alter changes one of them. Nothing was changed. "+
		"Run 'alter database %s { durability: durable }' first, then 'alter database %s { replication_factor: <n> }'.", database, database, database)
}

// AlterNeitherRefusal is R6: an alter sets neither member. Only a driver can send it, so it speaks in
// wire words.
const AlterNeitherRefusal = "alter_database: send rf, the replication factor to raise the database to (2 or more copies needs 3 voters), or durability: durable to make a buffered database durable."

// SyncUnconfirmedRefusal is R10: a member did not confirm that its log is on disk, whether it was
// silent past the bound, unreachable, or refused for a reason that is not a failed fsync. seconds is
// the bound the entry node waited.
func SyncUnconfirmedRefusal(database, node string, seconds int, cause string) string {
	return fmt.Sprintf("sync_database %s: %s did not confirm that its log is on disk (%s; the node you asked waits up to %d s for each member), so writes acknowledged to %s on %s are not confirmed durable. "+
		"Nothing was lost by asking. Run 'nodes' to see whether %s is up; once it is, run 'alter database %s { durability: durable }', "+
		"which confirms every acknowledged write and keeps later ones durable, or run the load again, which ends with the same confirmation.",
		database, node, cause, seconds, database, node, node, database)
}

// LogFailedPrefix opens the words a member sends when its log failed an fsync (the node part of R11); a
// refusal that starts with it is R11, any other refusal is R10.
const LogFailedPrefix = "the log of "

// LogFailedText is the node part of R11, which the failing member words itself: it knows its name, the
// cause and the last sequence its log confirmed.
func LogFailedText(node, cause string, afterSequence uint64) string {
	return fmt.Sprintf("%s%s failed an fsync (%s) and refuses every write until %s restarts. "+
		"Writes acknowledged to buffered databases on %s after log sequence %d may be lost.", LogFailedPrefix, node, cause, node, node, afterSequence)
}

// SyncLogFailedRefusal is R11: the entry node's wording of a member's LogFailedText.
func SyncLogFailedRefusal(database, node, nodePart string) string {
	return fmt.Sprintf("sync_database %s: %s Restart %s, then reload what was written to %s since its last confirmed sync from its source.", database, nodePart, node, database)
}
