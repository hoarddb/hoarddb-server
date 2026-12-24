package server

import (
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"

	"github.com/hoarddb/hoarddb-server/config"
	"github.com/hoarddb/hoarddb-server/storage"
)

// RepairRingLog repairs the damaged middle entry named by at
// ("<segment>:<offset>", as the refusal printed) in the ring log under
// cfg.Storage.DataDir. The node must be stopped: a running node holds the lock
// on <ring>/wal, so the repair takes the same lock and holds it to the end,
// refusing a running node and making a node started during the repair fail its
// open. Log keys are resolved for the configured encryption mode without
// creating any key.
func RepairRingLog(cfg *config.Config, at string, out io.Writer) error {
	segment, offset, err := parseRepairLogAt(at)
	if err != nil {
		return err
	}
	command := "hoarddb-server -repair-log " + at
	ringDir := filepath.Join(cfg.Storage.DataDir, ringDirName)
	ringInfo, err := os.Stat(ringDir)
	if errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("the ring directory %s does not exist: there is no ring log to repair; nothing was changed. Check that storage.data_dir (or HOARDDB_DATA_DIR) names this node's data directory, then run the same command again: %s", ringDir, command)
	}
	if err != nil {
		return fmt.Errorf("checking the ring directory %s: %w", ringDir, err)
	}
	if !ringInfo.IsDir() {
		return fmt.Errorf("the ring path %s is not a directory: there is no ring log to repair; nothing was changed. Check that storage.data_dir (or HOARDDB_DATA_DIR) names this node's data directory, then run the same command again: %s", ringDir, command)
	}

	walDir := filepath.Join(ringDir, ringLogDirName)
	walInfo, err := os.Stat(walDir)
	if errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("%s has no wal directory, so there is no log to repair; nothing was changed. If the directory was moved, put it back and run the same command again: %s", ringDir, command)
	}
	if err != nil {
		return fmt.Errorf("checking the log directory %s: %w", walDir, err)
	}
	if !walInfo.IsDir() {
		return fmt.Errorf("the log path %s is not a directory, so there is no log to repair; nothing was changed. If the node's wal directory was moved, move %s aside, put the directory back, then run the same command again: %s", walDir, walDir, command)
	}
	release, held, err := storage.LockLogDirectory(walDir)
	if err != nil {
		if runtime.GOOS != "linux" {
			return fmt.Errorf("-repair-log runs only on Linux, where it can prove with a file lock that the node is stopped; nothing was changed. On this platform, restore a dump into a new data directory with 'hoarddb restore <dump file>', or copy %s to a Linux host and run %s there", ringDir, command)
		}
		return fmt.Errorf("cannot lock %s: %w. Run -repair-log as the user that runs the node (the owner of %s), with the same -config: %s", walDir, err, ringDir, command)
	}
	if held {
		return fmt.Errorf("a hoardDB node is running on %s (it holds the lock on %s). Stop that hoarddb-server process, then run the same command again: %s", ringDir, walDir, command)
	}
	defer release()

	keys, err := repairRingLogKeys(cfg)
	if err != nil {
		return err
	}
	repaired, err := storage.RepairWAL(walDir, keys, storage.RepairRequest{
		Segment: segment,
		Offset:  offset,
		Output:  out,
	})
	if errors.Is(err, storage.ErrWALNothingToRepair) {
		if out == nil {
			return nil
		}
		if _, writeErr := io.WriteString(out, err.Error()+"\n"); writeErr != nil {
			return fmt.Errorf("writing the repair result: %w", writeErr)
		}
		return nil
	}
	if err != nil {
		return err
	}
	if out != nil {
		if _, writeErr := io.WriteString(out, repairLogSummary(repaired)); writeErr != nil {
			return fmt.Errorf("writing the repair summary: %w", writeErr)
		}
	}
	return nil
}

// repairLogSummary is the closing line of a successful -repair-log run: what
// was cut, what was kept, where the copies are and how to start the node.
func repairLogSummary(repaired storage.RepairResult) string {
	kept := "every entry up to it is kept"
	if repaired.LastGoodSeq == 0 {
		kept = "the log keeps no entry"
	}
	unreadable := repaired.UnreadableBytes
	discarded := "discarded 0 whole entries"
	if repaired.DiscardedFrames > 0 {
		discarded = fmt.Sprintf("discarded %d whole entries (sequences %d to %d)", repaired.DiscardedFrames, repaired.FirstDiscardedSeq, repaired.LastDiscardedSeq)
	}
	currentAside := filepath.Dir(repaired.DiscardedFile)
	if repaired.DiscardedFile != "" && filepath.Clean(currentAside) != filepath.Clean(repaired.AsideDir) {
		return fmt.Sprintf("repair-log: cut %s at offset %d, after sequence %d (%s); moved %d later segments; %s and %d unreadable bytes. No sequence up to %d will be used again. The original files are in %s/ (keep them until the node is healthy); this run's copies and the list of discarded entries (plaintext, no values) are in %s/. Start the node as usual, with the same -config and environment.\n",
			repaired.Segment, repaired.Offset, repaired.LastGoodSeq, kept, repaired.LaterSegments, discarded, unreadable, repaired.SkipThrough,
			strings.TrimRight(repaired.AsideDir, string(filepath.Separator)), currentAside)
	}
	return fmt.Sprintf("repair-log: cut %s at offset %d, after sequence %d (%s); moved %d later segments; %s and %d unreadable bytes. No sequence up to %d will be used again. The original files and the list of discarded entries (plaintext, no values) are in %s/ (keep them until the node is healthy). Start the node as usual, with the same -config and environment.\n",
		repaired.Segment, repaired.Offset, repaired.LastGoodSeq, kept, repaired.LaterSegments, discarded, unreadable, repaired.SkipThrough, repaired.AsideDir)
}

// parseRepairLogAt splits the operator's "<segment>:<offset>" argument.
func parseRepairLogAt(at string) (string, int64, error) {
	segment, offsetText, ok := strings.Cut(at, ":")
	if !ok || segment == "" || offsetText == "" {
		return "", 0, fmt.Errorf("-repair-log takes <segment>:<offset> from the refusal, for example wal_00014.log:66925270, not %q", at)
	}
	offset, err := strconv.ParseInt(offsetText, 10, 64)
	if err != nil || offset < 0 {
		return "", 0, fmt.Errorf("-repair-log takes the non-negative byte offset after the colon (for example wal_00014.log:66925270), not %q", at)
	}
	return segment, offset, nil
}

// repairRingLogKeys resolves the log key source as Node.open does, without
// creating a node master or log key file on a repair.
func repairRingLogKeys(cfg *config.Config) (storage.WALKeySource, error) {
	ks, err := OpenKeystore(cfg)
	if err != nil {
		return nil, &KeyUnwrapFailure{Class: "keystore", err: fmt.Errorf("opening keystore: %w", err)}
	}
	var nm *NodeMaster
	if ks != nil {
		nm, err = loadNodeMaster(cfg.Storage.DataDir, ks)
		if errors.Is(err, errNoNodeMaster) {
			found, findErr := findSealedMaterial(cfg.Storage.DataDir)
			if findErr != nil {
				return nil, fmt.Errorf("deciding whether the ring log is sealed under a missing node master: %w", findErr)
			}
			if len(found) > 0 {
				return nil, missingNodeMasterError(cfg.Storage.DataDir, found)
			}
			nm = nil
		} else if err != nil {
			return nil, &KeyUnwrapFailure{Class: "node-master", err: fmt.Errorf("loading node master: %w", adviseRingMember(err, ringAdviser(cfg)))}
		}
	}
	ringKeys, err := loadRingAtRest(cfg, nm)
	if err != nil {
		return nil, err
	}
	if ringKeys == nil {
		return nil, nil
	}
	return ringKeys.logKeys, nil
}
