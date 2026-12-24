package wire_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/harness"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
	"github.com/hoarddb/hoarddb-server/storage"
	"github.com/hoarddb/hoarddb-server/transport"
)

const (
	s4Database = "wal_u0_s4"
	s4Bucket   = "users"
)

// TestCopyBehindAnOwnersSkipEndsReseededOrCaughtUp: an RF 2 pair (the product
// refuses RF 2 below three voters, so a third non-holder voter keeps the
// cluster quorate), the copy's data channel paused while the owner writes,
// then the owner loses its log tail and creates a skip (once by
// fast-forwarding past the store's witness, once by an offline repair), then
// the copy resumes. The owner must answer the copy's catch-up
// LOG_BELOW_HORIZON and the copy must reseed and hold every acknowledged
// document. If the copy loops or stays behind, the catch-up is broken, not
// this test.
func TestCopyBehindAnOwnersSkipEndsReseededOrCaughtUp(t *testing.T) {
	t.Run("the owner fast-forwards past its lost tail", func(t *testing.T) {
		runCopyBehindOwnerSkip(t, "fast-forward")
	})
	t.Run("the owner is repaired past its lost tail", func(t *testing.T) {
		runCopyBehindOwnerSkip(t, "repair")
	})
}

func runCopyBehindOwnerSkip(t *testing.T, mode string) {
	t.Helper()
	c, seed, owner, copyNode, dbID, slot := newS4Cluster(t)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	initial := s4RetryInsert(t, c, owner, seed, "initial")
	if initial.Outcome != machine.OutcomeApplied || initial.CopiesConfirmed != 2 {
		t.Fatalf("the initial write answered %v/%d, want applied/2", initial.Outcome, initial.CopiesConfirmed)
	}
	ids := s4IDsInSlot(t, seed, slot, 5)

	// Pause the copy's data channel so the next writes are applied by the owner alone.
	c.DropChannel(owner, copyNode, transport.ChannelData, 1<<20)

	var prePauseSegment string
	var prePauseSize int64
	if mode == "fast-forward" {
		// Rotate on the next append so every missed record lands in one new highest segment.
		c.Node(owner).SetLogSegmentBytes(1)
	} else {
		prePauseSegment, prePauseSize = s4HighestWALSegment(t, c.DataDir(owner))
	}

	missedIDs := make([]string, 0, 3)
	for i := 1; i <= 3; i++ {
		id := ids[i]
		got := s4RetryInsert(t, c, owner, id, fmt.Sprintf("missed-%d", i), wire.WithConcern(machine.ConcernOne))
		if got.Outcome != machine.OutcomeApplied || got.CopiesConfirmed != 1 {
			t.Fatalf("missed write %s answered %v/%d, want applied/1", id, got.Outcome, got.CopiesConfirmed)
		}
		missedIDs = append(missedIDs, id)
		if mode == "fast-forward" && i == 1 {
			c.Node(owner).SetLogSegmentBytes(1 << 20)
		}
	}
	acknowledged := append([]string{seed}, missedIDs...)

	switch mode {
	case "fast-forward":
		c.Kill(owner)
		segmentPath, _ := s4HighestWALSegment(t, c.DataDir(owner))
		aside := filepath.Join(t.TempDir(), filepath.Base(segmentPath))
		if err := os.Rename(segmentPath, aside); err != nil {
			t.Fatalf("moving the owner's highest WAL segment %s out: %v", filepath.Base(segmentPath), err)
		}
		c.Restart(owner)
	case "repair":
		c.Kill(owner)
		segmentPath, segmentSize := s4HighestWALSegment(t, c.DataDir(owner))
		if segmentPath != prePauseSegment || segmentSize <= prePauseSize {
			t.Fatalf("SCENARIO NOT REACHED: the owner's active segment changed from %s (%d bytes) to %s (%d bytes) during the missed writes",
				filepath.Base(prePauseSegment), prePauseSize, filepath.Base(segmentPath), segmentSize)
		}
		raw, err := os.ReadFile(segmentPath)
		if err != nil {
			t.Fatalf("reading the owner's active segment %s: %v", segmentPath, err)
		}
		if !storage.IsPlainWALSegmentHeader(raw) {
			t.Fatalf("SCENARIO NOT REACHED: %s is not a plain segment with a header", segmentPath)
		}
		damageAt := int(prePauseSize)
		if damageAt+20 >= len(raw) {
			t.Fatalf("SCENARIO NOT REACHED: the first missed entry at offset %d is too short to damage at +20 (segment %d bytes)", damageAt, len(raw))
		}
		damaged := append([]byte(nil), raw...)
		damaged[damageAt+20] ^= 0xff
		if err := os.WriteFile(segmentPath, damaged, 0o600); err != nil {
			t.Fatalf("writing the damaged owner segment %s: %v", segmentPath, err)
		}
		if _, err := storage.RepairWAL(filepath.Join(c.DataDir(owner), "wal"), nil, storage.RepairRequest{
			Segment: filepath.Base(segmentPath),
			Offset:  int64(damageAt),
			Output:  io.Discard,
		}); err != nil {
			t.Fatalf("repairing the owner's log at %s:%d: %v", filepath.Base(segmentPath), damageAt, err)
		}
		c.Restart(owner)
	default:
		t.Fatalf("unknown S4 mode %q", mode)
	}

	from := cluster.Position{Epoch: initial.Pos.Epoch, Seq: initial.Pos.Seq + 1}
	req := wire.CatchUpRequest{
		Slot:  slot,
		DB:    dbID,
		Node:  copyNode,
		Epoch: initial.Pos.Epoch,
		From:  from,
	}
	chunk, catchErr := c.Node(owner).ServeCatchUpForTest(ctx, req)
	var refusal *cluster.Error
	if !errors.As(catchErr, &refusal) || refusal.Code != cluster.CodeLogBelowHorizon {
		t.Fatalf("the owner answered a copy behind its skip with chunk %+v and error %v (%T), want LOG_BELOW_HORIZON", chunk, catchErr, catchErr)
	}

	seedBytesBefore := c.Node(copyNode).SeedCounts().BytesTotal
	catchUpsBefore := c.CatchUpRequests(copyNode, owner)
	c.DropChannel(owner, copyNode, transport.ChannelData, 0)

	probeID := ids[4]
	var probeErr error
	c.Await("the restarted owner to accept the probe write after its restart hold clears", 30*time.Second, func() bool {
		_, probeErr = c.Node(owner).Insert(ctx, s4Database, s4Bucket,
			bson.D{{Key: "_id_", Value: probeID}, {Key: "name", Value: "probe"}}, wire.WithConcern(machine.ConcernOne))
		if probeErr == nil {
			return true
		}
		var coded *cluster.Error
		return errors.As(probeErr, &coded) && coded.Code == cluster.CodeDocumentExists
	})
	if probeErr != nil {
		var coded *cluster.Error
		if !errors.As(probeErr, &coded) || coded.Code != cluster.CodeDocumentExists {
			t.Fatalf("probe write %s through %s: %v (background: %v)", probeID, owner, probeErr, c.BackgroundErrors())
		}
	}
	acknowledged = append(acknowledged, probeID)

	c.Await("the copy behind the owner's skip to become ready and hold every acknowledged document", 60*time.Second, func() bool {
		if c.Node(copyNode).SlotRecordState(slot, dbID) != machine.SlotReady {
			return false
		}
		for _, id := range acknowledged {
			_, found, err := c.Node(copyNode).LocalDocument(context.Background(), s4Database, s4Bucket, id)
			if err != nil || !found {
				return false
			}
		}
		return true
	})
	if got := c.Node(copyNode).SeedCounts().BytesTotal; got <= seedBytesBefore {
		t.Fatalf("the copy holds the documents without a seed pull (seed bytes %d before, %d after): want a reseed", seedBytesBefore, got)
	}
	if got := c.CatchUpRequests(copyNode, owner); got <= catchUpsBefore {
		t.Fatalf("the copy sent %d catch-up request(s) to %s after resuming, want at least one", got, owner)
	}
}

func newS4Cluster(t *testing.T) (c *harness.Cluster, seed, owner, copyNode string, dbID uint64, slot uint16) {
	t.Helper()
	c = harness.NewCluster(t, 3, harness.Options{NoDetection: true, NoProbes: true})
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	leader := c.Node(c.AwaitLeader(10 * time.Second))
	if _, err := leader.CreateDatabaseRF(ctx, s4Database, 2); err != nil {
		t.Fatalf("creating database %q at RF 2: %v", s4Database, err)
	}
	c.AwaitConverged(10 * time.Second)
	var createErr error
	for attempt := 0; attempt < 10; attempt++ {
		_, createErr = leader.CreateBucket(ctx, s4Database, s4Bucket, wire.Field{Name: "name", Type: "string"})
		if createErr == nil {
			break
		}
		var coded *cluster.Error
		if !errors.As(createErr, &coded) || (coded.Code != cluster.CodeUnavailable && coded.Code != cluster.CodeDeclUnavailable) {
			break
		}
		c.AwaitLeases(30 * time.Second)
	}
	if createErr != nil {
		t.Fatalf("creating bucket %q in %q: %v", s4Bucket, s4Database, createErr)
	}
	c.AwaitLeases(30 * time.Second)

	probe := c.Node(c.IDs()[0])
	for i := 0; i < 2000; i++ {
		candidate := fmt.Sprintf("s4-doc-%d", i)
		gotOwner, copies, err := probe.Owner(ctx, s4Database, s4Bucket, candidate)
		if err != nil {
			t.Fatalf("placing %s: %v", candidate, err)
		}
		if gotOwner != "" && len(copies) >= 2 && copies[0] != copies[1] {
			seed, owner, copyNode = candidate, gotOwner, copies[0]
			if copyNode == owner {
				copyNode = copies[1]
			}
			if copyNode != owner {
				break
			}
		}
	}
	if seed == "" {
		t.Fatal("SCENARIO NOT REACHED: no document id could be placed on an owner and copy")
	}
	for _, row := range c.Node(owner).State().Databases {
		if row.Name == s4Database {
			dbID = uint64(row.ID)
		}
	}
	if dbID == 0 {
		t.Fatalf("database %q is not in %s's committed state", s4Database, owner)
	}
	var err error
	slot, err = wire.PlacementOf(s4Database, s4Bucket, seed)
	if err != nil {
		t.Fatalf("placement of %s: %v", seed, err)
	}
	return c, seed, owner, copyNode, dbID, slot
}

func s4RetryInsert(t *testing.T, c *harness.Cluster, via, id, name string, options ...wire.WriteOption) wire.Inserted {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	var inserted wire.Inserted
	var last error
	for attempt := 0; attempt < 20; attempt++ {
		inserted, last = c.Node(via).Insert(ctx, s4Database, s4Bucket, bson.D{{Key: "_id_", Value: id}, {Key: "name", Value: name}}, options...)
		if last == nil || !harness.IsTransientRefusal(last) {
			break
		}
		c.AwaitLeases(30 * time.Second)
	}
	if last != nil {
		t.Fatalf("inserting %s through %s: %v (background: %v)", id, via, last, c.BackgroundErrors())
	}
	return inserted
}

func s4IDsInSlot(t *testing.T, seed string, slot uint16, count int) []string {
	t.Helper()
	ids := []string{seed}
	for i := 0; len(ids) < count && i < 200000; i++ {
		candidate := fmt.Sprintf("s4-same-%d", i)
		placed, err := wire.PlacementOf(s4Database, s4Bucket, candidate)
		if err == nil && placed == slot {
			ids = append(ids, candidate)
		}
	}
	if len(ids) < count {
		t.Fatalf("found %d ids in slot %d, want %d", len(ids), slot, count)
	}
	return ids
}

func s4HighestWALSegment(t *testing.T, dir string) (string, int64) {
	t.Helper()
	segments, err := filepath.Glob(filepath.Join(dir, "wal", "wal_*.log"))
	if err != nil {
		t.Fatalf("listing WAL segments under %s: %v", filepath.Join(dir, "wal"), err)
	}
	if len(segments) == 0 {
		t.Fatalf("no WAL segments under %s", filepath.Join(dir, "wal"))
	}
	sort.Strings(segments)
	highest := segments[len(segments)-1]
	stat, err := os.Stat(highest)
	if err != nil {
		t.Fatalf("stat WAL segment %s: %v", highest, err)
	}
	return highest, stat.Size()
}
