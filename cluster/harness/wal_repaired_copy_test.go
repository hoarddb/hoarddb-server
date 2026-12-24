package harness_test

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/cluster/harness"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
	"github.com/hoarddb/hoarddb-server/config"
	"github.com/hoarddb/hoarddb-server/server"
	"github.com/hoarddb/hoarddb-server/storage"
)

const repairDB, repairBucket = "repaired", "User"

// TestRepairedCopyCatchesUpFromItsPeers: three nodes, one database at RF 3, one pair. One copy
// (the lagging one) is cut off while writes are acknowledged at concern one and at majority, so
// it lags. The damaged node then loses power: its store goes back to an earlier sync
// (RestoreStore) and an entry in the middle of its active log segment is damaged, with whole
// entries after it. Its restart is refused, -repair-log (through server.RepairRingLog, what the
// flag runs) discards the entries from the damage on, and the node restarts; then the lagging
// copy is let back in and more writes follow. Every acknowledged document must be read back from
// every holder, the three copies of the pair must hold the same position and the same keys, and
// the repaired node's log must give no discarded sequence to a new entry. It runs with the
// damaged node as the pair's owner and as one of its copies. [BREAK: drop step 7 (the skip) from
// storage.RepairWAL: the repaired node's log reuses a discarded sequence]
func TestRepairedCopyCatchesUpFromItsPeers(t *testing.T) {
	for _, role := range []string{"owner", "copy"} {
		t.Run("damaged "+role, func(t *testing.T) {
			repairedCopyLeg(t, role == "owner")
		})
	}
}

// repairWorld is one leg's cluster, its pair and the roles of its three nodes.
type repairWorld struct {
	c       *harness.Cluster
	slot    uint16
	dbID    uint64
	owner   string
	damaged string // the node whose log is damaged and repaired
	lagging string // the copy cut off while the writes it misses are acknowledged
	acked   []string
	next    int
}

func repairedCopyLeg(t *testing.T, damagedIsOwner bool) {
	w := newRepairWorld(t, damagedIsOwner)
	c := w.c

	w.write(t, "warm", 4, 0)
	w.awaitHoldersHoldEveryAck(t, "the warm writes", c.IDs())

	// The store copy stands for the damaged node's last store sync: everything after it is
	// lost from its store at the power cut, and only its log still has it.
	c.Kill(w.damaged)
	c.CopyStore(w.damaged)
	c.Restart(w.damaged)
	// The restarted node proves each pair at its first use while every copy answers; the
	// declaration's pair too, which a write reads.
	w.write(t, "rewarm", 2, 0)
	w.awaitHoldersHoldEveryAck(t, "the writes after the store copy", c.IDs())

	c.Pause(w.lagging)
	beforeLag := w.logLast(t, w.damaged)
	w.write(t, "one", 6, machine.ConcernOne)
	w.write(t, "majority", 6, machine.ConcernMajority)
	w.awaitHoldersHoldEveryAck(t, "the writes the lagging copy misses", w.holdersBut(w.lagging))
	for _, id := range w.acked {
		if strings.HasPrefix(id, "warm") || strings.HasPrefix(id, "rewarm") {
			continue
		}
		if _, found, err := c.Node(w.lagging).LocalDocument(proofCtx(t), repairDB, repairBucket, id); err == nil && found {
			t.Fatalf("SCENARIO NOT REACHED: the paused copy %s holds %s", w.lagging, id)
		}
	}

	c.Kill(w.damaged)
	c.RestoreStore(w.damaged)
	damagedAt, damagedSeq := damageActiveSegmentMiddle(t, c.DataDir(w.damaged), beforeLag)

	refusal := c.TryRestart(w.damaged)
	var damaged *storage.WALDamagedError
	if !errors.As(refusal, &damaged) {
		t.Fatalf("the restart of %s on a log damaged at %s returned %v, want a *storage.WALDamagedError", w.damaged, damagedAt, refusal)
	}
	if damaged.Whole == 0 || damaged.FirstWholeSeq <= damagedSeq {
		t.Fatalf("the refusal found %d whole entries after the damage (sequences %d to %d), want whole entries above %d", damaged.Whole, damaged.FirstWholeSeq, damaged.LastWholeSeq, damagedSeq)
	}
	at := fmt.Sprintf("%s:%d", damaged.Segment, damaged.Offset)
	if want := "-repair-log " + at; !strings.Contains(refusal.Error(), want) {
		t.Fatalf("the refusal does not name %q: %v", want, refusal)
	}
	discardedThrough := repairThroughServerFlag(t, c.DataDir(w.damaged), at)
	if discardedThrough < damaged.LastWholeSeq {
		t.Fatalf("the repair passes over sequences through %d, below the last discarded whole entry %d", discardedThrough, damaged.LastWholeSeq)
	}
	t.Logf("%s refused at %s (last good %d, whole %d..%d); the repair passes over through %d", w.damaged, at, damaged.LastGoodSeq, damaged.FirstWholeSeq, damaged.LastWholeSeq, discardedThrough)

	c.RestartUnsynced(w.damaged)
	c.Heal()
	c.AwaitConverged(time.Minute)
	c.AwaitLeases(time.Minute)

	w.write(t, "after", 4, 0)
	w.awaitHoldersHoldEveryAck(t, "every acknowledged write after the repair", c.IDs())
	w.awaitPairAgrees(t)

	// The repaired node's log: every entry it wrote after the repair is above every
	// sequence the repair discarded.
	c.Kill(w.damaged)
	assertNoDiscardedSequenceReused(t, c.DataDir(w.damaged), damaged.LastGoodSeq, discardedThrough)
}

func newRepairWorld(t *testing.T, damagedIsOwner bool) *repairWorld {
	t.Helper()
	c := harness.NewCluster(t, 3, harness.Options{NoDetection: true})
	leader := c.Node(c.AwaitLeader(10 * time.Second))
	if _, err := leader.CreateDatabaseRF(proofCtx(t), repairDB, 3); err != nil {
		t.Fatalf("creating the RF 3 database: %v", err)
	}
	c.AwaitConverged(10 * time.Second)
	err := harness.RetryThroughDeclarationHold(func() error {
		_, createErr := leader.CreateBucket(proofCtx(t), repairDB, repairBucket, wire.Field{Name: "name", Type: "string"})
		return createErr
	})
	if err != nil {
		t.Fatalf("creating the bucket: %v", err)
	}
	c.AwaitLeases(30 * time.Second)

	w := &repairWorld{c: c}
	for _, db := range leader.State().Databases {
		if db.Name == repairDB {
			w.dbID = uint64(db.ID)
		}
	}
	slot, err := wire.PlacementOf(repairDB, repairBucket, "probe")
	if err != nil {
		t.Fatalf("placing the probe id: %v", err)
	}
	w.slot = slot
	owner, copies, err := leader.Owner(proofCtx(t), repairDB, repairBucket, "probe")
	if err != nil {
		t.Fatalf("finding the owner of slot %d: %v", slot, err)
	}
	if len(copies) != 3 {
		t.Fatalf("SCENARIO NOT REACHED: slot %d has copies %v, want three at RF 3", slot, copies)
	}
	w.owner = owner
	nonOwners := w.holdersBut(owner)
	w.lagging = nonOwners[0]
	w.damaged = nonOwners[1]
	if damagedIsOwner {
		w.damaged = owner
	}
	t.Logf("slot %d of database %d: owner %s, damaged %s, lagging %s", w.slot, w.dbID, w.owner, w.damaged, w.lagging)
	return w
}

// idInSlot is the next id of the leg's one pair: all writes land in one pair so that its
// positions on the three nodes can be compared.
func (w *repairWorld) idInSlot(t *testing.T, prefix string) string {
	t.Helper()
	for range 1 << 20 {
		w.next++
		id := fmt.Sprintf("%s-%d", prefix, w.next)
		slot, err := wire.PlacementOf(repairDB, repairBucket, id)
		if err != nil {
			t.Fatalf("placing %s: %v", id, err)
		}
		if slot == w.slot {
			return id
		}
	}
	t.Fatalf("no id lands in slot %d", w.slot)
	return ""
}

// write inserts count documents through the owner at level (0 is the database's default) and
// records every acknowledged one.
func (w *repairWorld) write(t *testing.T, prefix string, count int, level machine.Concern) {
	t.Helper()
	var options []wire.WriteOption
	if level != 0 {
		options = append(options, wire.WithConcern(level))
	}
	for range count {
		id := w.idInSlot(t, prefix)
		var got wire.Inserted
		err := harness.RetryThroughDeclarationHold(func() error {
			return proofRetryTransient(w.c, func() (insertErr error) {
				got, insertErr = w.c.Node(w.owner).Insert(proofCtx(t), repairDB, repairBucket, bson.D{{Key: "_id_", Value: id}, {Key: "name", Value: prefix}}, options...)
				return insertErr
			})
		})
		if err != nil {
			t.Fatalf("insert of %s through the owner %s: %v (background: %v)", id, w.owner, err, w.c.BackgroundErrors())
		}
		if got.Outcome != machine.OutcomeApplied {
			t.Fatalf("insert of %s answered %v with %d copies, want applied", id, got.Outcome, got.CopiesConfirmed)
		}
		w.acked = append(w.acked, id)
	}
}

func (w *repairWorld) holdersBut(skip string) []string {
	var holders []string
	for _, id := range w.c.IDs() {
		if id != skip {
			holders = append(holders, id)
		}
	}
	return holders
}

// awaitHoldersHoldEveryAck waits until every acknowledged document is in the store of every
// node named, and names what is missing where when it gives up.
func (w *repairWorld) awaitHoldersHoldEveryAck(t *testing.T, what string, holders []string) {
	t.Helper()
	var missing []string
	deadline := time.Now().Add(90 * time.Second)
	for {
		missing = missing[:0]
		for _, node := range holders {
			for _, id := range w.acked {
				_, found, err := w.c.Node(node).LocalDocument(proofCtx(t), repairDB, repairBucket, id)
				if err != nil || !found {
					missing = append(missing, fmt.Sprintf("%s on %s (err %v)", id, node, err))
				}
			}
		}
		if len(missing) == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s: %d acknowledged documents are missing from a holder: %v%s", what, len(missing), missing, w.pairLine())
		}
		// sleep-lint:allow polls the holders' stores, which the harness cannot signal
		time.Sleep(200 * time.Millisecond)
	}
}

// awaitPairAgrees waits until the three copies of the pair are at one position with the same
// keys and values: a copy left behind, or a pair that diverged, never gets there.
func (w *repairWorld) awaitPairAgrees(t *testing.T) {
	t.Helper()
	deadline := time.Now().Add(90 * time.Second)
	for {
		why := w.pairDisagreement()
		if why == "" {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("the copies of slot %d do not agree: %s%s", w.slot, why, w.pairLine())
		}
		// sleep-lint:allow polls the copies' positions, which the harness cannot signal
		time.Sleep(200 * time.Millisecond)
	}
}

func (w *repairWorld) pairDisagreement() string {
	ids := w.c.IDs()
	refPos, refKeys, err := w.c.Node(ids[0]).PairDump(w.slot, w.dbID)
	if err != nil {
		return fmt.Sprintf("dumping the pair on %s: %v", ids[0], err)
	}
	for _, node := range ids[1:] {
		pos, keys, err := w.c.Node(node).PairDump(w.slot, w.dbID)
		if err != nil {
			return fmt.Sprintf("dumping the pair on %s: %v", node, err)
		}
		if pos != refPos {
			return fmt.Sprintf("%s is at %s, %s at %s", node, pos, ids[0], refPos)
		}
		if len(keys) != len(refKeys) {
			return fmt.Sprintf("%s holds %d keys, %s %d", node, len(keys), ids[0], len(refKeys))
		}
		for i := range keys {
			if !bytes.Equal(keys[i].Key, refKeys[i].Key) || !bytes.Equal(keys[i].Value, refKeys[i].Value) {
				return fmt.Sprintf("key %x differs between %s and %s at the same position %s", keys[i].Key, node, ids[0], pos)
			}
		}
	}
	return ""
}

func (w *repairWorld) pairLine() string {
	line := fmt.Sprintf("\nslot %d:", w.slot)
	for _, node := range w.c.Running() {
		pos, keys, err := w.c.Node(node).PairDump(w.slot, w.dbID)
		line += fmt.Sprintf(" %s=%s/%dkeys/%v", node, pos, len(keys), err)
	}
	return line
}

func (w *repairWorld) logLast(t *testing.T, node string) uint64 {
	t.Helper()
	report, err := w.c.Node(node).LogRetention()
	if err != nil {
		t.Fatalf("reading the log figures of %s: %v", node, err)
	}
	return report.LastSequence
}

// damageActiveSegmentMiddle flips a byte in the body of an entry of the newest log segment
// under dataDir. The entry is the middle one of those above sequence after, so whole entries
// follow it. It returns where it damaged and the damaged entry's sequence.
func damageActiveSegmentMiddle(t *testing.T, dataDir string, after uint64) (string, uint64) {
	t.Helper()
	segments, err := filepath.Glob(filepath.Join(dataDir, "wal", "wal_*.log"))
	if err != nil || len(segments) == 0 {
		t.Fatalf("listing the log segments under %s: %v (%d found)", dataDir, err, len(segments))
	}
	sort.Strings(segments)
	active := segments[len(segments)-1]
	raw, err := os.ReadFile(active)
	if err != nil {
		t.Fatalf("reading %s: %v", active, err)
	}
	type frame struct {
		offset int
		seq    uint64
	}
	var above []frame
	if !storage.IsPlainWALSegmentHeader(raw) {
		t.Fatalf("SCENARIO NOT REACHED: %s is not a plain segment with a header", active)
	}
	// After the header, frames of an 8-byte word (the body length in its low 32 bits) and a
	// body that starts with the big-endian sequence.
	pos := 24
	if raw[6]&0x04 != 0 { // segment format 3
		pos = storage.WALSegmentHeaderLen
	}
	for pos+16 <= len(raw) {
		length := int(uint32(binary.BigEndian.Uint64(raw[pos:])))
		if length == 0 || pos+8+length > len(raw) {
			break
		}
		if seq := binary.BigEndian.Uint64(raw[pos+8:]); seq > after {
			above = append(above, frame{offset: pos, seq: seq})
		}
		pos += 8 + length
	}
	if len(above) < 4 {
		t.Fatalf("SCENARIO NOT REACHED: the active segment %s holds %d entries above sequence %d, want at least 4", filepath.Base(active), len(above), after)
	}
	target := above[len(above)/2]
	raw[target.offset+20] ^= 0xff
	if err := os.WriteFile(active, raw, 0o600); err != nil {
		t.Fatalf("writing the damaged %s: %v", active, err)
	}
	return fmt.Sprintf("%s:%d (sequence %d)", filepath.Base(active), target.offset, target.seq), target.seq
}

// repairThroughServerFlag runs what 'hoarddb-server -repair-log <at>' runs on the node whose
// ring directory is nodeDir, and returns the last sequence the repair passes over.
func repairThroughServerFlag(t *testing.T, nodeDir, at string) uint64 {
	t.Helper()
	dataDir := t.TempDir()
	if err := os.Symlink(nodeDir, filepath.Join(dataDir, "ring")); err != nil {
		t.Fatalf("pointing a data directory at %s: %v", nodeDir, err)
	}
	cfg := config.DefaultConfig()
	cfg.Storage.DataDir = dataDir
	var out bytes.Buffer
	if err := server.RepairRingLog(cfg, at, &out); err != nil {
		t.Fatalf("-repair-log %s: %v\n%s", at, err, out.String())
	}
	summary := out.String()
	t.Logf("-repair-log %s:\n%s", at, summary)
	const marker = "No sequence up to "
	i := strings.Index(summary, marker)
	if i < 0 {
		t.Fatalf("the repair summary does not say which sequences are passed over:\n%s", summary)
	}
	var through uint64
	if _, err := fmt.Sscanf(summary[i+len(marker):], "%d", &through); err != nil {
		t.Fatalf("reading the passed-over sequence from the summary: %v\n%s", err, summary)
	}
	return through
}

// assertNoDiscardedSequenceReused opens the stopped node's log and fails on any entry with a
// sequence in (lastGood, through]: such an entry is a write given a number the repair discarded,
// which a peer holding the discarded entry would read as a different write.
func assertNoDiscardedSequenceReused(t *testing.T, nodeDir string, lastGood, through uint64) {
	t.Helper()
	log, err := storage.OpenWAL(filepath.Join(nodeDir, "wal"), nil)
	if err != nil {
		t.Fatalf("opening the repaired node's log: %v", err)
	}
	defer func() {
		if err := log.Close(); err != nil {
			t.Errorf("closing the repaired node's log: %v", err)
		}
	}()
	entries, err := log.ReadFrom(lastGood + 1)
	if err != nil {
		t.Fatalf("reading the repaired node's log from %d: %v", lastGood+1, err)
	}
	if len(entries) == 0 {
		t.Fatalf("SCENARIO NOT REACHED: the repaired node wrote no log entry after its repair")
	}
	var reused []uint64
	for _, entry := range entries {
		if entry.Seq <= through {
			reused = append(reused, entry.Seq)
		}
	}
	if len(reused) > 0 {
		t.Fatalf("the repaired node gave %d discarded sequences (%d to %d were discarded) to new entries: %v", len(reused), lastGood+1, through, reused)
	}
	t.Logf("the repaired node's first entry after the repair is sequence %d, above %d", entries[0].Seq, through)
}
