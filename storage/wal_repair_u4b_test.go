package storage

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestWALRepairRefusalsNameTheExactCommand pins the repair's own refusals to
// the rule that a refusal names the thing, the segment and offset, and the
// exact command to run next: an operator at 3am copies the command, so "run
// -repair-log again" without the argument is not enough. Every case also checks
// the repair changed nothing, because each text says so.
func TestWALRepairRefusalsNameTheExactCommand(t *testing.T) {
	t.Run("wrong offset names the full command to run instead", func(t *testing.T) {
		ringDir, dir := newRepairRingDir(t)
		raw, offsets, _, _, _ := writeRepairTestLog(t, dir, nil)
		damageSecondEntry(t, dir, raw, offsets)
		before := u2SnapshotAll(t, dir)
		_, err := RepairWAL(dir, nil, RepairRequest{Segment: segmentFileName(1), Offset: int64(offsets[2])})
		if err == nil {
			t.Fatal("RepairWAL accepted an offset that is not the first damage")
		}
		for _, want := range []string{
			fmt.Sprintf("the first damaged entry is %s:%d, not %s:%d", segmentFileName(1), offsets[1], segmentFileName(1), offsets[2]),
			"nothing was changed",
			fmt.Sprintf("with the same -config and environment the node starts with: hoarddb-server -repair-log %s:%d", segmentFileName(1), offsets[1]),
		} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("RepairWAL error = %q, want it to contain %q", err, want)
			}
		}
		u2RequireSnapshotUnchanged(t, dir, before)
		requireNoRepairAside(t, ringDir)
	})

	t.Run("missing earlier aside names the command to run after restoring it", func(t *testing.T) {
		ringDir, dir := newRepairRingDir(t)
		raw, offsets, _, _, _ := writeRepairTestLog(t, dir, nil)
		damageSecondEntry(t, dir, raw, offsets)
		u3WriteMarker(t, dir, segmentFileName(1), int64(offsets[3]), filepath.Join(ringDir, "wal-repair-20260101T000000Z"))
		before := u2SnapshotAll(t, dir)
		_, err := RepairWAL(dir, nil, RepairRequest{Segment: segmentFileName(1), Offset: int64(offsets[1])})
		if err == nil {
			t.Fatal("RepairWAL accepted a marker whose aside directory is missing")
		}
		want := fmt.Sprintf("then run the same command again: hoarddb-server -repair-log %s:%d", segmentFileName(1), offsets[1])
		if !strings.Contains(err.Error(), want) {
			t.Errorf("RepairWAL error = %q, want it to contain %q", err, want)
		}
		u2RequireSnapshotUnchanged(t, dir, before)
		requireNoRepairAside(t, ringDir)
	})

	t.Run("unreadable marker names the command to run after restoring it", func(t *testing.T) {
		ringDir, dir := newRepairRingDir(t)
		raw, offsets, _, _, _ := writeRepairTestLog(t, dir, nil)
		damageSecondEntry(t, dir, raw, offsets)
		if err := os.WriteFile(filepath.Join(dir, u3RepairMarkerName), []byte("garbage\n"), 0o600); err != nil {
			t.Fatalf("writing the unreadable marker: %v", err)
		}
		before := u2SnapshotAll(t, dir)
		_, err := RepairWAL(dir, nil, RepairRequest{Segment: segmentFileName(1), Offset: int64(offsets[1])})
		if err == nil {
			t.Fatal("RepairWAL accepted an unreadable marker")
		}
		want := fmt.Sprintf("then run the same command again: hoarddb-server -repair-log %s:%d", segmentFileName(1), offsets[1])
		if !strings.Contains(err.Error(), want) {
			t.Errorf("RepairWAL error = %q, want it to contain %q", err, want)
		}
		u2RequireSnapshotUnchanged(t, dir, before)
		requireNoRepairAside(t, ringDir)
	})

	t.Run("missing incarnation chain says nothing changed and names the command", func(t *testing.T) {
		ringDir, dir := newRepairRingDir(t)
		raw, offsets, _, _, _ := writeRepairTestLog(t, dir, nil)
		damageSecondEntry(t, dir, raw, offsets)
		if err := os.Remove(filepath.Join(dir, walIncarnationFile)); err != nil {
			t.Fatalf("removing the incarnation chain: %v", err)
		}
		before := u2SnapshotAll(t, dir)
		_, err := RepairWAL(dir, nil, RepairRequest{Segment: segmentFileName(1), Offset: int64(offsets[1])})
		if err == nil {
			t.Fatal("RepairWAL repaired a log with no incarnation chain")
		}
		for _, want := range []string{
			walIncarnationFile,
			"nothing was changed",
			fmt.Sprintf("then run the same command again: hoarddb-server -repair-log %s:%d", segmentFileName(1), offsets[1]),
		} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("RepairWAL error = %q, want it to contain %q", err, want)
			}
		}
		u2RequireSnapshotUnchanged(t, dir, before)
		requireNoRepairAside(t, ringDir)
	})

	t.Run("sealed log without keys names the command to run with the node's config", func(t *testing.T) {
		ringDir, dir := newRepairRingDir(t)
		keys := newSealedTestKeySource(t)
		raw, offsets, _, _, _ := writeRepairTestLog(t, dir, keys)
		damageSecondEntry(t, dir, raw, offsets)
		before := u2SnapshotAll(t, dir)
		_, err := RepairWAL(dir, nil, RepairRequest{Segment: segmentFileName(1), Offset: int64(offsets[1])})
		if err == nil {
			t.Fatal("RepairWAL listed a sealed log without keys")
		}
		for _, want := range []string{
			segmentFileName(1),
			"nothing was changed",
			fmt.Sprintf("with the same -config and environment the node starts with: hoarddb-server -repair-log %s:%d", segmentFileName(1), offsets[1]),
		} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("RepairWAL error = %q, want it to contain %q", err, want)
			}
		}
		u2RequireSnapshotUnchanged(t, dir, before)
		requireNoRepairAside(t, ringDir)
	})
}
