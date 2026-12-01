package wire

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
	"github.com/hoarddb/hoarddb-server/storage"
	"github.com/hoarddb/hoarddb-server/store"
)

// Reverse-index repair (BUG-0938).
//
// The name document (the declaration) is the source of truth for a bucket; the reverse document
// (bucket id to name) is derived from it. After replace-node --accept-loss at replication factor 1
// the replaced member's documents are gone; a reverse document that lived there leaves its
// declaration unreachable by id, and a catch-up record of that bucket is refused because the new
// owner resolves a bucket id only through the reverse document.
//
// Three paths close it, none of which changes a wire or on-disk format:
//
//  1. A pass on every member over the declarations IT holds (a list reads only the slots its
//     node owns, and no peer message lists another member's slots). It starts when the committed
//     state shows a member that was down or dead become joining (a replace), and at a member's
//     first committed state after it starts when any member is joining, because the trigger is in
//     memory and a restart would lose it. The state cannot tell a replace from a join, so a member
//     that starts while any member is joining makes a full pass too: O(declarations held) keyed
//     reads per such start. Both only when a database of replication factor 1 exists. It runs on
//     one background goroutine per node, never inside the replace and never on a read or write path.
//  2. A member that serves a catch-up of a replication-factor-1 database decodes the chunk's
//     records, and for each bucket id not looked at in the last 10 s (at most 1024 remembered)
//     makes sure the reverse document exists, writing it from its own declaration cache when it
//     has none (ensureReverse). The cost is O(records in each served chunk) decode and a claim per
//     record on every RF 1 catch-up, plus up to 1024 keyed reads per 10 s even when nothing is
//     missing; the reads and writes run on one worker, fed by a bounded channel that drops when full.
//  3. A copy that cannot resolve the id of a record it is applying reads the reverse document from
//     the other members' stores (raw keyed reads, no ownership check, as the declaration read is)
//     before it refuses (fillFromPeerStores). This is what releases a pair whose record of a bucket
//     precedes, in the same catch-up, the insert of that bucket's own reverse document, and two
//     pairs that each wait for the other's: the entry is read where it is, not waited for in the
//     log. The mapping is used only after the declaration it names confirms the id.
//
// Cost (rule 11): no per-bucket bytes, keys, fields, goroutines or metrics; the passes are
// resumable by page cursor; a membership change is O(1) on its hot path (the trigger sets a flag).

const (
	// reverseRepairPage is the declarations read per page of the scan.
	reverseRepairPage = 256
	// reverseRepairBackoff is the wait before a failed page is read again.
	reverseRepairBackoff = time.Second
	// reverseRepairAttempts bounds the failures one database's pass rides out (about two minutes):
	// the stand-in that owns a slot may still be settling when the pass starts.
	reverseRepairAttempts = 120
)

// ErrReverseMissing is a declaration fetch by bucket id that found no reverse-index document. It
// wraps ErrBucketNotFound too, so a caller that only needs "not declared" still matches; the
// distinct sentinel lets a refusal say that the entry that maps the id to its name is missing,
// which is not the same as a declaration that is missing.
var ErrReverseMissing = errors.New("no reverse-index document for the bucket id")

// replacedMembers lists the members that were down or dead in before and are joining in after:
// the committed signature of replace-node.
func replacedMembers(before, after cluster.ClusterState) []string {
	was := make(map[string]bool, len(before.Members))
	for _, member := range before.Members {
		was[member.ID] = member.State == cluster.MemberDown || member.State == cluster.MemberDead
	}
	var replaced []string
	for _, member := range after.Members {
		if member.State == cluster.MemberJoining && was[member.ID] {
			replaced = append(replaced, member.ID)
		}
	}
	return replaced
}

// reverseRepairWanted says whether the committed state after a change starts the repair: a member
// became joining from down or dead (a replace), or this is the first state the node sees and a
// member is joining (the node started inside a replace), and a database keeps one copy.
func reverseRepairWanted(before, after cluster.ClusterState) bool {
	if !hasRF1Database(after) {
		return false
	}
	return len(replacedMembers(before, after)) > 0 || (len(before.Members) == 0 && anyJoining(after))
}

// anyJoining reports whether a member of state is joining: a replace or a join is in progress.
func anyJoining(state cluster.ClusterState) bool {
	for _, member := range state.Members {
		if member.State == cluster.MemberJoining {
			return true
		}
	}
	return false
}

// hasRF1Database reports whether any database of state keeps one copy, the only layout where a
// replace with --accept-loss can lose a document.
func hasRF1Database(state cluster.ClusterState) bool {
	for _, database := range state.Databases {
		if database.RF == 1 {
			return true
		}
	}
	return false
}

// requestReverseRepair starts the repair pass in the background, or asks the pass already
// running to go round once more.
func (s *supervisor) requestReverseRepair() {
	s.repairAgain.Store(true)
	if !s.repairing.CompareAndSwap(false, true) {
		return
	}
	s.spawn(s.n.cl.ctx, func(ctx context.Context) {
		defer func() {
			s.repairing.Store(false)
			// A request that arrived after the loop's last look saw repairing still set and
			// started nothing: look again now that the flag is clear.
			if s.repairAgain.Load() && ctx.Err() == nil {
				s.requestReverseRepair()
			}
		}()
		for s.repairAgain.Swap(false) {
			s.runRepair(ctx)
		}
		if s.beforeRepairExit != nil {
			s.beforeRepairExit()
		}
	})
}

// runRepair is one pass; a test replaces it.
func (s *supervisor) runRepair(ctx context.Context) {
	if hook := s.n.cl.opts.BeforeReverseRepair; hook != nil {
		hook(ctx)
	}
	if s.repairFn != nil {
		s.repairFn(ctx)
		return
	}
	s.n.repairReverseIndex(ctx)
}

// repairCounts is what one database's pass did.
type repairCounts struct {
	restored, skipped int
	firstSkip         error
}

// repairReverseIndex re-publishes the missing reverse documents of every replication-factor-1
// database for the declarations this node holds, and reports what it could not do.
func (n *Node) repairReverseIndex(ctx context.Context) {
	for _, database := range n.raft.State().Databases {
		if database.RF != 1 {
			continue
		}
		counts, err := n.repairDatabaseReverse(ctx, database.Name, uint64(database.ID))
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			n.reportReverse(fmt.Errorf("rebuilding the reverse-index documents of database %q stopped after %d restored: %w. The pages after it were not read. Run 'nodes' to see whether every member is up; a member that starts while a replace is in progress runs the rebuild again", database.Name, counts.restored, err))
		}
		if counts.skipped > 0 {
			n.reportReverse(fmt.Errorf("rebuilding the reverse-index documents of database %q left %d declarations without one (the first: %w). Run 'nodes' to see whether every member is up; an entry is also rebuilt when a member that has the bucket cached serves a catch-up of its pairs", database.Name, counts.skipped, counts.firstSkip))
		}
	}
}

// repairDatabaseReverse scans this node's declarations of one database and restores what is
// missing. A page that cannot be read is retried from its cursor; the failure budget counts in a
// row and starts again after a page succeeds, so one bad stretch does not spend it for the rest.
func (n *Node) repairDatabaseReverse(ctx context.Context, dbName string, dbID uint64) (repairCounts, error) {
	var cursor []byte
	var total repairCounts
	var lastErr error
	for failures := 0; failures < reverseRepairAttempts; {
		next, done, counts, err := n.repairPage(ctx, dbName, dbID, cursor)
		if err != nil {
			lastErr = err
			failures++
			select {
			case <-ctx.Done():
				return total, fmt.Errorf("stopped: %w", ctx.Err())
			case <-time.After(reverseRepairBackoff):
			}
			continue
		}
		failures = 0
		total.restored += counts.restored
		total.skipped += counts.skipped
		if total.firstSkip == nil {
			total.firstSkip = counts.firstSkip
		}
		if done {
			return total, nil
		}
		cursor = next
	}
	return total, fmt.Errorf("giving up after %d failures in a row, the last: %w", reverseRepairAttempts, lastErr)
}

// repairPage reads one page of the declarations this node holds and restores their reverse
// documents. A declaration that cannot be restored is skipped and counted, not a failure of the
// page. It returns the cursor of the next page, or done when this was the last.
func (n *Node) repairPage(ctx context.Context, dbName string, dbID uint64, cursor []byte) (next []byte, done bool, counts repairCounts, err error) {
	system, err := n.bucket(ctx, dbName, systemBucketName)
	if err != nil {
		return nil, false, counts, err
	}
	page, err := n.listPage(ctx, pageRequest{ref: system, limit: reverseRepairPage, cursor: cursor, ceiling: pageBytes})
	if err != nil {
		return nil, false, counts, err
	}
	deps := n.reverseDeps(dbName)
	for _, entry := range page.Entries {
		bucket, isDeclaration, err := declaredBucket(entry.Body)
		if err == nil && isDeclaration {
			var outcome reverseOutcome
			if outcome, err = restoreEntry(ctx, deps, dbID, bucket.Name, bucket.BucketID); err == nil && outcome == reverseRestored {
				counts.restored++
			}
		}
		if err != nil {
			if ctx.Err() != nil {
				return nil, false, counts, ctx.Err()
			}
			counts.skipped++
			if counts.firstSkip == nil {
				counts.firstSkip = err
			}
		}
	}
	return page.Cursor, !page.More, counts, nil
}

// reverseOutcome is what ensuring one reverse document did.
type reverseOutcome int

const (
	// reverseRestored: the document was missing and was written.
	reverseRestored reverseOutcome = iota + 1
	// reversePresent: the ring already holds the document.
	reversePresent
	// reverseGone: the declaration is gone or names another id; nothing was written (a drop or a
	// re-create raced, or the declaration was lost with the bucket's member).
	reverseGone
	// reverseNotCached: this node's declaration cache does not know the id, so there is no name
	// to write and nothing was guessed.
	reverseNotCached
)

// reverseDeps are the reads and the write the repair makes, so the decision logic can be tested
// without a ring.
type reverseDeps struct {
	// cachedName is the name this node's declaration cache holds for a bucket id.
	cachedName func(dbID, bucketID uint64) (string, bool)
	// nameOf reads the reverse document of a bucket id from its owner.
	nameOf func(ctx context.Context, dbID, bucketID uint64) (name string, found bool, err error)
	// declaration reads the declaration of name from its owner, never from the cache.
	declaration func(ctx context.Context, dbID uint64, name string) (decl machine.Declaration, found bool, err error)
	// insert writes the reverse document exclusively; a document that exists is not an error.
	insert func(ctx context.Context, dbID uint64, name string, bucketID uint64, state string) error
	// remove deletes the reverse document of bucketID again.
	remove func(ctx context.Context, dbID, bucketID uint64) error
}

// reverseDeps are this node's.
func (n *Node) reverseDeps(dbName string) reverseDeps {
	return reverseDeps{
		cachedName: func(dbID, bucketID uint64) (string, bool) {
			entry, ok := n.fetcher.peekByID(dbID, bucketID)
			return entry.Name, ok && entry.Name != ""
		},
		nameOf: n.fetcher.readName,
		declaration: func(ctx context.Context, dbID uint64, name string) (machine.Declaration, bool, error) {
			decl, _, found, err := n.fetcher.Read(ctx, dbID, name)
			return decl, found, err
		},
		insert: func(ctx context.Context, dbID uint64, name string, bucketID uint64, state string) error {
			return n.insertReverse(ctx, dbID, dbName, name, bucketID, state)
		},
		remove: func(ctx context.Context, dbID, bucketID uint64) error {
			return n.deleteReverse(ctx, dbID, dbName, bucketID)
		},
	}
}

// restoreEntry writes the reverse document of declaration name with id bucketID when the ring
// holds none. A document that exists is left alone, and a declaration that is gone or now names
// another id is skipped, so a mapping is never written that the declaration does not confirm; a
// drop or a re-create raced the caller, and a reverse document written then would be an orphan.
// The state is the one of the declaration just read.
func restoreEntry(ctx context.Context, deps reverseDeps, dbID uint64, name string, bucketID uint64) (reverseOutcome, error) {
	if _, found, err := deps.nameOf(ctx, dbID, bucketID); err != nil {
		return 0, err
	} else if found {
		return reversePresent, nil
	}
	decl, found, err := deps.declaration(ctx, dbID, name)
	if err != nil {
		return 0, err
	}
	if !found || decl.BucketID != bucketID {
		return reverseGone, nil
	}
	if err := deps.insert(ctx, dbID, name, bucketID, decl.State); err != nil {
		return 0, err
	}
	// A drop that finished between the read and the insert deleted the declaration and its reverse
	// document before this one existed: the document just written would be an orphan nothing reclaims.
	after, stillDeclared, err := deps.declaration(ctx, dbID, name)
	if err != nil {
		return 0, err
	}
	if !stillDeclared || after.BucketID != bucketID {
		if err := deps.remove(ctx, dbID, bucketID); err != nil {
			return 0, fmt.Errorf("removing the reverse document of bucket %s that a drop left without a declaration: %w", id16(bucketID), err)
		}
		return reverseGone, nil
	}
	return reverseRestored, nil
}

// ensureReverse makes sure bucketID has a reverse document, from this node's declaration cache: a
// stand-in that acknowledged writes under the id holds its declaration. A cold cache writes
// nothing.
func ensureReverse(ctx context.Context, deps reverseDeps, dbID, bucketID uint64) (reverseOutcome, error) {
	name, ok := deps.cachedName(dbID, bucketID)
	if !ok {
		return reverseNotCached, nil
	}
	return restoreEntry(ctx, deps, dbID, name, bucketID)
}

// insertReverse orders the reverse document of one bucket.
func (n *Node) insertReverse(ctx context.Context, dbID uint64, dbName, name string, bucketID uint64, state string) error {
	encID, err := store.EncodeComponent(idBytes(bucketID))
	if err != nil {
		return fmt.Errorf("encoding bucket id %s: %w", id16(bucketID), err)
	}
	hash := sha256.New()
	hash.Write([]byte("reverse-repair"))
	hash.Write(binary.BigEndian.AppendUint64(nil, dbID))
	hash.Write(idBytes(bucketID))
	hash.Write([]byte(name))
	var requestID [16]byte
	copy(requestID[:], hash.Sum(nil))
	slot := storage.SlotOf(storage.PlacementKey(dbName, systemBucketName, encID))
	answer, err := nodeSender{node: n}.Write(ctx, WriteRequest{
		Slot: slot, DBID: dbID, Concern: machine.ConcernMajority, RequestID: requestID,
		Op: cluster.Op{
			Class: cluster.OpInsert, BucketID: store.BucketsBucketID, SchemaVersionSeen: n.topology.Published(dbID),
			EncID: encID, IDValue: bucketIDValue(bucketID),
			Fields: []cluster.FieldOp{
				{FieldID: createFieldState, Value: stringValue(state)},
				{FieldID: createFieldName, Value: stringValue(name)},
			},
		},
	})
	switch {
	case isDocumentExists(err):
		return nil
	case err != nil:
		return fmt.Errorf("writing the reverse document of bucket %q: %w", name, err)
	case answer.Held || answer.Forward:
		return fmt.Errorf("the reverse document of bucket %q was not ordered because %s", name, answer.notOrderedBecause())
	case answer.ApplyFailure != nil:
		return fmt.Errorf("the reverse document of bucket %q is durable but applying it failed: %w", name, answer.ApplyFailure)
	}
	return nil
}

// reverseEnsureTTL is how long a bucket id is left alone after it was looked at, so a catch-up
// that is retried every second spends one keyed read per bucket id per interval, not one per try.
const reverseEnsureTTL = 10 * time.Second

// reverseEnsureMax bounds the remembered ids; expired ones are dropped first when it is reached.
const reverseEnsureMax = 1024

// reverseSeen remembers when each (database, bucket id) was last looked at. It is bounded by
// reverseEnsureMax and holds nothing for an id nobody asked about.
type reverseSeen struct {
	mu   sync.Mutex
	seen map[[2]uint64]time.Time
}

// claim reports whether the id is due, and marks it looked at.
func (r *reverseSeen) claim(dbID, bucketID uint64, now time.Time) bool {
	return r.claimFor(dbID, bucketID, now, reverseEnsureTTL)
}

// claimFor is claim with an interval of its own.
func (r *reverseSeen) claimFor(dbID, bucketID uint64, now time.Time, ttl time.Duration) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.seen == nil {
		r.seen = map[[2]uint64]time.Time{}
	}
	key := [2]uint64{dbID, bucketID}
	if at, ok := r.seen[key]; ok && now.Sub(at) < ttl {
		return false
	}
	if len(r.seen) >= reverseEnsureMax {
		for k, at := range r.seen {
			if now.Sub(at) >= ttl {
				delete(r.seen, k)
			}
		}
		if len(r.seen) >= reverseEnsureMax {
			return false
		}
	}
	r.seen[key] = now
	return true
}

// deleteReverse orders the delete of one reverse document, the way a create reclaims its own.
func (n *Node) deleteReverse(ctx context.Context, dbID uint64, dbName string, bucketID uint64) error {
	encID, err := store.EncodeComponent(idBytes(bucketID))
	if err != nil {
		return fmt.Errorf("encoding bucket id %s: %w", id16(bucketID), err)
	}
	hash := sha256.New()
	hash.Write([]byte("reverse-repair-reclaim"))
	hash.Write(binary.BigEndian.AppendUint64(nil, dbID))
	hash.Write(idBytes(bucketID))
	var requestID [16]byte
	copy(requestID[:], hash.Sum(nil))
	answer, err := nodeSender{node: n}.Write(ctx, WriteRequest{
		Slot: storage.SlotOf(storage.PlacementKey(dbName, systemBucketName, encID)), DBID: dbID, Concern: machine.ConcernMajority, RequestID: requestID,
		Op: cluster.Op{Class: cluster.OpDelete, BucketID: store.BucketsBucketID, SchemaVersionSeen: n.topology.Published(dbID), EncID: encID},
	})
	if err != nil {
		return err
	}
	if answer.Held || answer.Forward {
		return fmt.Errorf("the delete was not ordered because %s", answer.notOrderedBecause())
	}
	return nil
}

// peerStoreLookupTTL is how long a bucket id is left alone between two reads of the other members'
// stores: short, because the entry may be written at any moment and the owner retries each second.
const peerStoreLookupTTL = time.Second

// fillFromPeerStores resolves bucketID for a copy that is applying a record of it: it reads the
// reverse document from the other members' own stores, which a raw keyed read answers whether or
// not the member still owns the slot, and fills the declaration cache from the declaration the
// name names, after checking that the declaration holds this id. It writes nothing. An error means
// the id could not be resolved here, and the caller refuses the record.
func (n *Node) fillFromPeerStores(ctx context.Context, dbID, bucketID uint64) error {
	if !n.peerLookups.claimFor(dbID, bucketID, time.Now(), peerStoreLookupTTL) {
		return fmt.Errorf("the other members' stores were read a moment ago for bucket id %s", id16(bucketID))
	}
	others := peerStoreMembers(n.raft.State(), n.cfg.NodeID)
	return resolveFromPeers(ctx, others, bucketID, peerReverse{
		nameAt: func(ctx context.Context, member cluster.Member) (string, bool, error) {
			return n.fetcher.readNameAt(ctx, member, dbID, bucketID)
		},
		declaredID: func(ctx context.Context, name string) (uint64, error) {
			entry, err := n.fetcher.Lookup(ctx, dbID, name, n.topology.Published(dbID))
			return entry.Decl.BucketID, err
		},
	})
}

// peerReverse is what resolveFromPeers asks of the node.
type peerReverse struct {
	// nameAt reads the reverse document of the bucket id from one member's own store.
	nameAt func(ctx context.Context, member cluster.Member) (name string, found bool, err error)
	// declaredID reads the declaration of name (filling the cache) and returns the id it holds.
	declaredID func(ctx context.Context, name string) (uint64, error)
}

// peerStoreMembers lists the members whose store may hold a reverse document and that can answer:
// every member but this node, and but the ones that are down, dead or removed. A joining member is
// kept, because it holds the copies it has seeded; a down one is not, because a dial to it can hang
// for the whole budget. The catch-up source is not singled out: asking everyone at once costs the
// same as asking it first.
func peerStoreMembers(state cluster.ClusterState, self string) []cluster.Member {
	var members []cluster.Member
	for _, member := range state.Members {
		switch member.State {
		case cluster.MemberDown, cluster.MemberDead, cluster.MemberRemoved:
			continue
		}
		if member.ID != self {
			members = append(members, member)
		}
	}
	return members
}

// resolveFromPeers asks every member at once, under one context, and takes the first answer that
// is confirmed: the name found is accepted only when the declaration it names holds the same id,
// so a stale or wrong entry is passed over and never used. The asks that are left are cancelled
// when it returns; each writes to a buffered channel and ends with its context, so none outlives
// the call. No member knowing the id is ErrReverseMissing; when members could not answer and none
// confirmed, the last error (a declaration with another id included) is returned.
func resolveFromPeers(ctx context.Context, members []cluster.Member, bucketID uint64, ask peerReverse) error {
	// The wait is registered first so it runs last: the cancel comes before it, and every ask has
	// ended when the call returns. An ask must honour its context, as the peer reads do.
	var asks sync.WaitGroup
	defer asks.Wait()
	askCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	type answer struct {
		member cluster.Member
		name   string
		found  bool
		err    error
	}
	answers := make(chan answer, len(members))
	for _, member := range members {
		asks.Add(1)
		go func() {
			defer asks.Done()
			name, found, err := ask.nameAt(askCtx, member)
			answers <- answer{member: member, name: name, found: found, err: err}
		}()
	}
	var lastErr error
	for range members {
		var got answer
		select {
		case got = <-answers:
		case <-askCtx.Done():
			if lastErr == nil {
				lastErr = askCtx.Err()
			}
			return fmt.Errorf("reading the reverse document of bucket id %s from the other members: %w", id16(bucketID), lastErr)
		}
		if got.err != nil {
			lastErr = got.err
			continue
		}
		if !got.found {
			continue
		}
		id, err := ask.declaredID(askCtx, got.name)
		if err != nil {
			lastErr = err
			continue
		}
		if id != bucketID {
			lastErr = fmt.Errorf("member %s names bucket id %s %q, whose declaration holds id %s", got.member.ID, id16(bucketID), got.name, id16(id))
			continue
		}
		return nil
	}
	if lastErr != nil {
		return lastErr
	}
	return ErrReverseMissing
}

// ensureJob is one catch-up chunk's due bucket ids of one database.
type ensureJob struct {
	dbID    uint64
	dbName  string
	buckets []uint64
}

// ensureQueueDepth bounds the jobs waiting for the worker; a job that finds the queue full is
// dropped, and its ids are looked at again after the limiter's interval by the next catch-up.
const ensureQueueDepth = 64

// ensureReverseForCatchUp runs after this member served a catch-up chunk of a replication-factor-1
// database: for each bucket id the records carry that is due, it queues an ensure for the worker.
// It never delays or fails the catch-up, starts no goroutine and never blocks.
func (n *Node) ensureReverseForCatchUp(dbID uint64, records []PairRecord) {
	row, ok := n.topology.Database(dbID)
	if !ok || row.RF != 1 || n.cl == nil || n.cl.super == nil {
		return
	}
	dbName, ok := n.topology.DatabaseName(dbID)
	if !ok {
		return
	}
	var due []uint64
	now := time.Now()
	for _, record := range records {
		op, err := cluster.DecodeOp(record.Record.Body)
		if err != nil || op.BucketID == 0 || op.BucketID == store.BucketsBucketID || slices.Contains(due, op.BucketID) {
			continue
		}
		if n.reverseSeen.claim(dbID, op.BucketID, now) {
			due = append(due, op.BucketID)
		}
	}
	if len(due) == 0 {
		return
	}
	select {
	case n.cl.super.ensureJobs <- ensureJob{dbID: dbID, dbName: dbName, buckets: due}:
	default:
	}
}

// runEnsureWorker is the one goroutine that works the queue; it ends with ctx. The supervisor's run
// starts it before that run waits, like every other goroutine the supervisor owns.
func (s *supervisor) runEnsureWorker(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case job := <-s.ensureJobs:
			s.processEnsure(ctx, job)
		}
	}
}

func (s *supervisor) processEnsure(ctx context.Context, job ensureJob) {
	if s.ensureFn != nil {
		s.ensureFn(ctx, job)
		return
	}
	deps := s.n.reverseDeps(job.dbName)
	for _, bucketID := range job.buckets {
		if _, err := ensureReverse(ctx, deps, job.dbID, bucketID); err != nil && ctx.Err() == nil {
			s.n.reportReverse(fmt.Errorf("making sure bucket %s of database %q has a reverse-index document: %w", id16(bucketID), job.dbName, err))
		}
	}
}

// reportReverseEvery is the least time between two reports of a repair failure; the failures in
// between are counted in the next report.
const reportReverseEvery = 10 * time.Second

// reportReverse reports a repair failure at most once per interval.
func (n *Node) reportReverse(err error) {
	n.reverseReport.mu.Lock()
	now := time.Now()
	if now.Sub(n.reverseReport.at) < reportReverseEvery {
		n.reverseReport.suppressed++
		n.reverseReport.mu.Unlock()
		return
	}
	suppressed := n.reverseReport.suppressed
	n.reverseReport.at, n.reverseReport.suppressed = now, 0
	n.reverseReport.mu.Unlock()
	if suppressed > 0 {
		err = fmt.Errorf("%w (and %d like it in the last %s)", err, suppressed, reportReverseEvery)
	}
	n.cl.report(err)
}

// reverseReports is the state of reportReverse.
type reverseReports struct {
	mu         sync.Mutex
	at         time.Time
	suppressed int
}

// bucketIDNotFound readies the arguments of the refusal for a bucket id nothing declares and
// returns its condition. The owner path holds ids, not names, so the bucket placeholder is left
// out and stays visible in the quoted command, never filled with the number.
func bucketIDNotFound(args map[string]string, bucketID uint64) cluster.Condition {
	delete(args, "bucket")
	args["id"] = id16(bucketID)
	return cluster.CondBucketIndexLostRead
}
