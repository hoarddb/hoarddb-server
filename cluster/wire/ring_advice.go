package wire

import (
	"errors"
	"fmt"
	"path/filepath"
	"strings"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/storage"
)

// What an operator is told to do with a ring directory the node refused. The store's refusals
// name the damage only (storage.IsVouchedOpenRefusal); the node adds this, because what is safe
// depends on what the node is, and only the node knows. Neither text sends the node to be seeded
// by peers: a cluster member started on an empty directory keeps its key and its id, so its peers
// admit it and the leader counts it as a voter at its old match index while it has forgotten its
// term, its vote and its log, which can lose committed cluster state (BUG-0870); a single node
// has no peers.
//
// The decision is NodeConfig.Cluster, which the server sets exactly when cluster.enabled is set
// (server/ring_node.go: ringNodeSettings), so a cluster of one with cluster.enabled is told the
// member text, which errs on the safe side. It is the encryption branch's rule.

// ClusterMemberRingAdvice is the member clause: no restore
// from a backup, since a voter put back from an older copy has forgotten the tail of its Raft log
// and the leader never lowers the index it matched). It is the one copy: the server's encryption
// refusals (server/ring_keys.go, server/encryption_status.go, server/nodestore.go) give it too.
func ClusterMemberRingAdvice(ringDir string) string {
	return fmt.Sprintf("This node is configured as a member of a cluster (cluster.enabled), so do not move %[1]s aside "+
		"while the cluster runs: that can lose committed cluster state. Stop this node, keep %[1]s, start it again on an empty ring directory "+
		"with the same node id, keys and address, and run 'replace-node <node> --with <node>@<addr>' on any member", ringDir)
}

// LoneNodeRingAdvice is the sentence added to the member clause for a node whose seed list names
// nobody else. It may be a cluster of one: then its ring directory is the only copy of the data
// and there is no other member to run replace-node on, so the way back is a copy of its own data
// directory or a dump.
func LoneNodeRingAdvice(ringDir string) string {
	return fmt.Sprintf("If this node is a cluster of one, no other member holds this data and replace-node has nothing to run on: "+
		"keep %s, then put back a copy of this node's data directory taken while it was stopped, or start on an empty data "+
		"directory and run 'hoarddb restore <dump file>' (a dump does not carry users)", ringDir)
}

// singleNodeKeepAdvice is a single node's advice when a part of its ring directory is missing and
// is to be put back, and what the storage refusals about its directories end in: nothing else
// holds the data, so the directory is kept.
func singleNodeKeepAdvice(ringDir string) string {
	return fmt.Sprintf("This node is not a member of a cluster, so no other node holds this data: keep %s", ringDir)
}

// singleNodeEmptyRingAdvice is a single node's advice when its ring directory is not in the format
// this release reads (RingFormatRefusal): no other build was released, so nothing reads the
// directory, and a single node has no peer that counts on its log, so it starts on an empty one.
func singleNodeEmptyRingAdvice(ringDir string) string {
	return fmt.Sprintf("This node is not a member of a cluster, so it can start with an empty ring directory: move %s "+
		"aside (keep it if you want it) and start the node again; it starts with no data", ringDir)
}

// singleNodeRebuildAdvice is a single node's advice when its store is the problem. Nothing seeds or
// truncates a single node in this build, so its log holds every write and the store is rebuilt from
// it by the boot replay (refuseEmptyStoreAfterEarlierLife).
func singleNodeRebuildAdvice(ringDir string) string {
	return fmt.Sprintf("This node is not a member of a cluster, so it can rebuild its store from its own log: move %s "+
		"aside (keep it) and start the node; it rebuilds the store from %s when the log holds every write from "+
		"sequence 1, and refuses to start, saying so, when it does not",
		filepath.Join(ringDir, "badger"), filepath.Join(ringDir, "wal"))
}

// ringDirAdvice is the advice for the node's kind that the storage refusals about its store's and
// its log's directories end in.
func ringDirAdvice(ringDir string, member bool) string {
	if member {
		return ClusterMemberRingAdvice(ringDir)
	}
	return singleNodeKeepAdvice(ringDir)
}

// singleNodeUnreadAdvice is a single node's advice when this release cannot read a record of its
// log or its sync marker's format. The store may otherwise be whole and the directory is the only
// copy, so the text says to keep it, names a dump or backup as the way back to the data, and asks
// for the evidence the refusal carries: report is "the sequence number above" for a log record and
// "the text above" for the marker, whose refusal has no sequence.
func singleNodeUnreadAdvice(ringDir, report string) string {
	return fmt.Sprintf("This node is not a member of a cluster, so no other node holds this data and %[1]s is the only "+
		"copy: do not delete it. If you have a dump or backup, move %[1]s aside (keep it), start the node again (it "+
		"starts with no data), and restore the dump into it. If you have none, the same steps start the node with no "+
		"data and leave this directory unread; keep it and report %[2]s", ringDir, report)
}

// walDamagedAdviceRequest is what walDamagedAdvice needs to advise on a damaged
// middle log entry: the ring directory, the refusal, whether this node is a
// cluster member or a lone member, and whether the log was found beside an
// empty store on the first-start path.
type walDamagedAdviceRequest struct {
	ringDir    string
	damaged    *storage.WALDamagedError
	member     bool
	lone       bool
	firstStart bool
	witness    uint64
}

// walDamagedOpening returns the opening sentence of the damaged-log advice:
// below-newest damage first, then a store witness above both the last good
// sequence and the chain floor, else the default power-cut sentence.
func walDamagedOpening(damaged *storage.WALDamagedError, witness uint64) string {
	if damaged.BelowNewest {
		return "This segment was synced to disk before the node moved on to the next one, so on storage that honours a sync a power cut does not explain the damage: the entries from the damage on were durable, and acknowledged writes may be among them."
	}
	if witness > max(damaged.LastGoodSeq, damaged.ChainFloor) {
		return fmt.Sprintf("This node's store recorded that the log was durable through sequence %d, so the damaged entry and those after it up to %d were durable, and a power cut does not explain their loss.", witness, witness)
	}
	return "If this host lost power or its kernel crashed, the entries after the damage were most likely never acknowledged (on a database with buffered durability they may have been, and are lost by that mode's contract); otherwise they were."
}

// walDamagedAdvice is the advice for a ring node whose open refused a damaged middle WAL entry:
// what a power cut or crash means for the entries, how to discard them with -repair-log, and the
// directory to keep. A cluster member never is told to put back a copy of its ring directory; one
// whose seed list names nobody else adds LoneNodeRingAdvice instead of the replace-node sentence
// and leaves out the catch-up sentence. Beside an empty store only a single node gets the repair
// command: after a repair a member would still be refused for the missing store.
func walDamagedAdvice(req walDamagedAdviceRequest) string {
	ringDir, damaged := req.ringDir, req.damaged
	command := fmt.Sprintf("hoarddb-server -repair-log %s:%d", damaged.Segment, damaged.Offset)
	aside := filepath.Join(ringDir, "wal-repair-<time>") + "/"
	storeDir := filepath.Join(ringDir, "badger")
	if req.firstStart {
		if req.member {
			advice := ClusterMemberRingAdvice(ringDir)
			if req.lone {
				advice = LoneNodeRingAdvice(ringDir)
			}
			return fmt.Sprintf("The node's store (%s) is missing or empty and its log is damaged. %s", storeDir, advice)
		}
		return fmt.Sprintf("The node's store (%s) is missing or empty, so the node would rebuild it from this log, and the log is "+
			"damaged. To keep everything, stop here and put the store back, or put back a copy of %s taken while the node was "+
			"stopped. To discard the entries from the damage on and rebuild the store from what is left, run, with the same "+
			"-config and environment the node starts with:\n    %s\nIt copies the files it changes to %s and lists every entry "+
			"it discards. No other node holds this data: what it discards is lost for good unless you put back that copy or "+
			"restore a dump with 'hoarddb restore <dump file>'.", storeDir, ringDir, command, aside)
	}
	opening := walDamagedOpening(damaged, req.witness)
	if !req.member {
		return fmt.Sprintf("%s To keep them, stop here and put back a copy of %[2]s taken while the node was stopped. To "+
			"discard them and start, run, with the same -config and environment the node starts with:\n    %[3]s\nIt copies "+
			"the files it changes to %[4]s, lists every entry it discards, and makes sure no discarded sequence is used "+
			"again. No other node holds this data: what it discards is lost for good unless you put back that copy or "+
			"restore a dump with 'hoarddb restore <dump file>'.", opening, ringDir, command, aside)
	}
	var b strings.Builder
	fmt.Fprintf(&b, "%s Keep %s: do not put back an older copy of it, which can lose committed cluster state. To discard "+
		"the damaged entries and start, run, with the same -config and environment the node starts with:\n    %s\nIt changes "+
		"only the log (never the store or the cluster state), copies what it changes to %s, lists every entry it discards, "+
		"and makes sure no discarded sequence is used again.", opening, ringDir, command, aside)
	if !req.lone {
		b.WriteString(" The node then catches up from the other members' copies before it serves the pairs it owns.")
	}
	b.WriteString(" Writes to a database with replication factor 1 that were in those entries have no other copy.")
	if req.lone {
		b.WriteString(" " + LoneNodeRingAdvice(ringDir) + ".")
	} else {
		b.WriteString(" If you would rather rebuild this node from the others, follow the replace-node steps: " +
			ClusterMemberRingAdvice(ringDir) + ".")
	}
	return b.String()
}

// unreadRingAdvice is the advice for the node's kind when this release cannot read its log or its
// sync marker's format: rebuilding the store would not help, and no other build reads the
// directory. A member is never told to start empty or to move it aside.
func unreadRingAdvice(ringDir string, member bool, report string) string {
	if member {
		return ClusterMemberRingAdvice(ringDir)
	}
	return singleNodeUnreadAdvice(ringDir, report)
}

// storeAdvice is the advice for the node's kind when its store is the problem.
func storeAdvice(ringDir string, member bool) string {
	if member {
		return ClusterMemberRingAdvice(ringDir)
	}
	return singleNodeRebuildAdvice(ringDir)
}

// RingStoreRefusal is a refusal of the ring node's store with the advice for this node added: the
// store's own text names the damage, then the advice follows. Unwrap gives the store's refusal, so
// errors.As still finds its type.
type RingStoreRefusal struct {
	Err    error  // the store's refusal
	Advice string // the advice for this node
}

// Error is the store's text, then the advice.
func (r *RingStoreRefusal) Error() string { return r.Err.Error() + ". " + r.Advice }

// Unwrap returns the store's refusal.
func (r *RingStoreRefusal) Unwrap() error { return r.Err }

// EmptyStoreAfterEarlierLifeError refuses a store first start (no data file) on a node whose ring
// directory shows it has run before. On a cluster member the signals are a Raft that holds state or
// a log that holds records: the store was moved aside or deleted, and starting it empty would serve
// as empty every pair this node holds by a seed, since seeded data never passes through the log. A
// single node is never seeded and rebuilds its store from its log; it is refused only when its log
// does not begin at sequence 1 (LogFirst), since the writes before it are then in neither, or when
// its Raft state, which holds the declarations the log names, is gone (NoRaft). Nothing is written
// to the store.
type EmptyStoreAfterEarlierLifeError struct {
	Store     string // the store directory, <ring dir>/badger
	RaftState bool   // the Raft holds a term, a log entry or a snapshot
	LastLog   uint64 // the log's last sequence; 0 when it holds none
	LogFirst  uint64 // a single node's log's first sequence, above 1; 0 for a member's refusal
	// NoRaft is a single node whose log holds records and whose Raft state is gone: the log names
	// databases whose declarations only the Raft state holds.
	NoRaft bool
	// LogMissing is a single node whose log is absent or empty while its Raft state holds a
	// database: the writes the log held are gone, so the store cannot be rebuilt.
	LogMissing bool
}

// Error names the store, the evidence and the way back.
func (e *EmptyStoreAfterEarlierLifeError) Error() string {
	if e.LogMissing {
		return fmt.Sprintf("the node store %s holds no data file, and this node's log is missing while its Raft state holds a "+
			"database: the store cannot be rebuilt from a log that is not there. Nothing was written to the store. If %s "+
			"or %s was moved aside or deleted, put it back", e.Store, e.Store, filepath.Join(filepath.Dir(e.Store), "wal"))
	}
	if e.NoRaft {
		return fmt.Sprintf("the node store %s holds no data file, and this node's Raft state is gone while its log holds "+
			"records through sequence %d: the log cannot be replayed without the declarations the Raft state holds, so "+
			"the store cannot be rebuilt. Nothing was written to the store. If %s was moved aside or deleted, put it back",
			e.Store, e.LastLog, e.Store)
	}
	if e.LogFirst > 1 {
		return fmt.Sprintf("the node store %s holds no data file, and this node's log begins at sequence %d, not 1: the "+
			"writes before %d are in neither the store nor the log, so starting would lose them. Nothing was written "+
			"to the store. If %s was moved aside or deleted, put it back", e.Store, e.LogFirst, e.LogFirst, e.Store)
	}
	var evidence []string
	if e.RaftState {
		evidence = append(evidence, "its Raft state holds a term, a log entry or a snapshot")
	}
	if e.LastLog > 0 {
		evidence = append(evidence, fmt.Sprintf("its log holds records through sequence %d", e.LastLog))
	}
	return fmt.Sprintf("the node store %s holds no data file, but this node has run before: %s. "+
		"Starting it empty would serve this node's data as empty: data copied in by a seed never passes through the "+
		"log, so nothing would bring it back. Nothing was written to the store. If %s was moved aside or deleted, "+
		"put it back", e.Store, strings.Join(evidence, ", and "), e.Store)
}

// ringAdvice is storeAdvice for this node: the advice for a damaged store, by its ring directory
// and whether it is configured as a cluster member.
func (n *Node) ringAdvice() string { return storeAdvice(n.cfg.Dir, n.cfg.Cluster != nil) }

// ringMemberKind reports whether this node is a cluster member and, when it is, whether its seed
// list names nobody else. ClusterOptions.Join is set by the server only when the seed list names
// another node (server/ring_cluster.go planRingPeers).
func (n *Node) ringMemberKind() (member, lone bool) {
	if n.cfg.Cluster == nil {
		return false, false
	}
	return true, !n.cfg.Cluster.Join
}

// walRepairUnfinishedAdvice is the advice for an interrupted repair the open
// refused: running the repair again is safe and keeps the earlier aside
// directory; an unreadable marker must be restored first so that aside is known.
func walRepairUnfinishedAdvice(unfinished *storage.WALRepairUnfinishedError) string {
	if unfinished.Cause != nil {
		walDir := filepath.Dir(filepath.Clean(unfinished.MarkerPath))
		ringDir := filepath.Dir(walDir)
		return fmt.Sprintf("Restore the marker %s first as '<segment> <offset> <aside directory>' naming the earlier -repair-log run's aside directory beside %s, then run the repair again.", unfinished.MarkerPath, ringDir)
	}
	return "It is safe to run again: it makes a new copy of what it changes and never deletes the first one."
}

// logBesideEmptyStoreError marks a log refusal found by the empty-store
// first-start check, so the single ringRefusalWithAdvice call can choose the
// first-start advice without adding it twice.
type logBesideEmptyStoreError struct{ err error }

// Error is the log refusal's own text.
func (e *logBesideEmptyStoreError) Error() string { return e.err.Error() }

// Unwrap returns the log refusal so errors.As finds its type.
func (e *logBesideEmptyStoreError) Unwrap() error { return e.err }

// ringRefusalWithAdvice adds the advice for this node to a refusal of its ring directory: a
// refusal of the store that names the state (storage.IsVouchedOpenRefusal), the boot replay's
// refusal of a record (cluster.ReplayRecordError), or a damaged middle WAL entry
// (*storage.WALDamagedError). Any other error is returned as it is.
func ringRefusalWithAdvice(err error, ringDir string, member, lone bool, witness uint64) error {
	var record *cluster.ReplayRecordError
	var otherFormat *storage.VouchedMarkerFormatError
	var hole *LogHoleError
	var damaged *storage.WALDamagedError
	var unfinished *storage.WALRepairUnfinishedError
	var besideEmptyStore *logBesideEmptyStoreError
	switch {
	case errors.As(err, &damaged):
		return &RingStoreRefusal{Err: err, Advice: walDamagedAdvice(walDamagedAdviceRequest{
			ringDir: ringDir, damaged: damaged, member: member, lone: lone,
			firstStart: errors.As(err, &besideEmptyStore), witness: witness,
		})}
	case errors.As(err, &unfinished):
		return &RingStoreRefusal{Err: err, Advice: walRepairUnfinishedAdvice(unfinished)}
	case errors.As(err, &hole):
		// Records the pair never applied are gone from the log: the segments, or a copy of the
		// directory that still holds them, are the way back, never an empty directory.
		advice := ringDirAdvice(ringDir, member)
		if !member {
			advice = "The log segments live in " + filepath.Join(ringDir, "wal") + ". " + advice
		}
		return &RingStoreRefusal{Err: err, Advice: advice}
	case errors.As(err, &record):
		// The log is the problem: rebuilding the store would not help.
		return &RingStoreRefusal{Err: err, Advice: unreadRingAdvice(ringDir, member, "the sequence number above")}
	case errors.As(err, &otherFormat):
		return &RingStoreRefusal{Err: err, Advice: unreadRingAdvice(ringDir, member, "the text above")}
	case storage.IsVouchedOpenRefusal(err):
		return &RingStoreRefusal{Err: err, Advice: storeAdvice(ringDir, member)}
	}
	return err
}
