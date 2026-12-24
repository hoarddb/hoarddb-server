package wire

import (
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

// Arming the log cut. The operator creates ring/CUT_LOG_ONCE; the node looks for it on each retention tick
// and attempts the cut while it exists. The sentinel is the operator's: the node reads its metadata and,
// once, removes it, and never writes it. What the node has to say goes into ring/CUT_LOG_STATUS, one line,
// which nothing reads to decide anything.

const (
	cutSentinelName = "CUT_LOG_ONCE"       // the operator's: the node stats it and, once, removes it
	cutStatusName   = "CUT_LOG_STATUS"     // the node's: one line
	cutStatusTemp   = "CUT_LOG_STATUS.tmp" // transient, a fixed name so a crash leaves at most one
	cutArmedFor     = 24 * time.Hour       // how long a sentinel arms the cut
	cutClockSkew    = 5 * time.Minute      // a modification time further ahead than this is expired
	cutPinPoll      = 50 * time.Millisecond
	cutPinWait      = 5 * time.Second // how long one attempt waits for a pin that holds the oldest segment
	cutSyncTries    = 3               // store syncs one attempt makes to get a sync marker at or above the cut point

	cutDisarmedLine = "disarmed: ring/CUT_LOG_ONCE was removed"
	cutDisarmed     = "log cut: disarmed. ring/CUT_LOG_ONCE was removed, so nothing was cut."
)

// cutFiles is the file calls the cutter makes under the ring directory, as a table so a test records their
// order or fails one (the pattern of storage's walSyscalls). The zero value is not usable; realCutFiles is.
type cutFiles struct {
	stat     func(path string) (os.FileInfo, error)
	create   func(path string) (*os.File, error) // create or truncate, for writing
	syncFile func(file *os.File) error
	rename   func(oldPath, newPath string) error
	syncDir  func(dir string) error
	remove   func(path string) error
}

// realCutFiles is the table of the operating system's calls.
func realCutFiles() cutFiles {
	return cutFiles{
		stat: os.Stat,
		create: func(path string) (*os.File, error) {
			return os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
		},
		syncFile: (*os.File).Sync,
		rename:   os.Rename,
		syncDir:  syncCutDir,
		remove:   os.Remove,
	}
}

// writeTemp creates or truncates path, writes line and syncs the file before it closes it, so the rename that
// follows never publishes an empty file after a power cut.
func (f cutFiles) writeTemp(path string, line []byte) error {
	file, err := f.create(path)
	if err != nil {
		return err
	}
	if _, err := file.Write(line); err != nil {
		return errors.Join(err, file.Close())
	}
	if err := f.syncFile(file); err != nil {
		return errors.Join(err, file.Close())
	}
	return file.Close()
}

// syncCutDir makes a rename or a removal in dir durable.
func syncCutDir(dir string) error {
	handle, err := os.Open(dir)
	if err != nil {
		return err
	}
	if err := handle.Sync(); err != nil {
		return errors.Join(err, handle.Close())
	}
	return handle.Close()
}

// cutClock is the cutter's two clocks: the wall clock a modification time is compared with, and a monotonic
// reading a clock step cannot move. A test injects both.
type cutClock struct {
	now  func() time.Time
	mono func() time.Duration
}

// realCutClock reads the wall clock and the time since the cutter was made, which Go measures on the
// monotonic clock.
func realCutClock() cutClock {
	started := time.Now()
	return cutClock{now: time.Now, mono: func() time.Duration { return time.Since(started) }}
}

// logCutter owns the armed cut of one node: the sentinel's metadata, the status line, the expiry and the one
// attempt that may run at a time. It holds no per-pair and no per-bucket state at rest.
//
// Lock order: mu is a leaf and is never held across a pair lock, a store sync, a removal, a peer or a file
// call. statusMu covers the status file's three calls and nothing else. The fields below mu change only on
// the tick while no attempt runs, or on the running attempt's goroutine, so the two never interleave.
type logCutter struct {
	node  *Node
	files cutFiles
	clock cutClock
	sync  func() error // the store sync of the sequence; the node store's Sync in production
	// markerFloor reads the log floor of the store's sync marker on disk; the node store's
	// VouchedMarkerFloor in production.
	markerFloor func() (floor uint64, vouched bool)
	pinWait     time.Duration // cutPinWait; a test shortens it
	// walkMessage and walkAttempt bound one question of the walk and the whole walk; a test shortens them.
	walkMessage, walkAttempt time.Duration

	mu       sync.Mutex
	running  bool
	closed   bool
	finished chan struct{}   // closed when the running attempt ends
	ended    uint64          // claims released so far: a tick's stat is stale once this has moved
	seenMod  time.Time       // the sentinel modification time the monotonic age belongs to
	seenAt   time.Duration   // clock.mono() when seenMod was first seen
	wasArmed bool            // the sentinel existed at the previous tick and the node has not removed it
	stuck    bool            // the sentinel could not be removed: no armed cut again in this process (the automatic pass still runs)
	waiting  string          // the last reason an armed attempt gave for not finishing
	statErr  string          // the last stat failure logged, so it is logged once
	logged   map[string]bool // the stop keys the automatic pass logged in this episode
	overCap  bool            // the log was over replication.log_max_bytes at the last pass

	statusMu sync.Mutex
	status   string // the last line written, without its timestamp
}

func newLogCutter(n *Node) *logCutter {
	return &logCutter{node: n, files: realCutFiles(), clock: realCutClock(), sync: n.kv.Sync, markerFloor: n.kv.VouchedMarkerFloor, pinWait: cutPinWait,
		walkMessage: cutWalkMessageTimeout, walkAttempt: cutWalkAttemptTimeout}
}

// sentinelPath is ring/CUT_LOG_ONCE of this node.
func (c *logCutter) sentinelPath() string { return filepath.Join(c.node.cfg.Dir, cutSentinelName) }

// begin claims the one attempt that may run. It reports false when one runs already or the node is closing.
func (c *logCutter) begin() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.beginLocked()
}

func (c *logCutter) beginLocked() bool {
	if c.running || c.closed {
		return false
	}
	c.running, c.finished = true, make(chan struct{})
	return true
}

// end releases the claim begin took.
func (c *logCutter) end() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.running = false
	c.ended++
	close(c.finished)
}

// close refuses every later attempt and waits for the running one, which ends at its next check because the
// node's stop context is done by now. After it no attempt touches the log or the store.
func (c *logCutter) close() {
	c.mu.Lock()
	c.closed = true
	running, finished := c.running, c.finished
	c.mu.Unlock()
	if running {
		<-finished
	}
}

// cutExpired applies the three rules and names the one that fired (0 for none): the modification time is more
// than 24 hours old by the wall clock; it is more than five minutes ahead of the wall clock; or 24 hours of the
// monotonic clock passed since this modification time was first seen. Every rule fails towards expired.
func cutExpired(mod, now time.Time, seenAt, mono time.Duration) (rule int) {
	switch {
	case now.Sub(mod) > cutArmedFor:
		return 1
	case mod.Sub(now) > cutClockSkew:
		return 2
	case mono-seenAt >= cutArmedFor:
		return 3
	}
	return 0
}

// tick is the retention tick's call: one stat, then at most the start of one attempt in a goroutine of the
// cutter's own. It never blocks on a pair lock, a store sync, a peer or a removal, so a slow cut cannot hold the
// dedupe, expiry or retire sweeps.
func (c *logCutter) tick() {
	c.mu.Lock()
	ended := c.ended
	c.mu.Unlock()
	info, err := c.files.stat(c.sentinelPath())
	absent := errors.Is(err, fs.ErrNotExist)

	c.mu.Lock()
	if c.running || c.closed || c.ended != ended {
		// A running attempt checks the sentinel itself before its first removal and reports what it found.
		// An attempt that ended since the stat may have removed the sentinel the stat saw: acting on that
		// stat would start a second attempt on a cut that is done, so the next tick reads the file again.
		c.mu.Unlock()
		return
	}
	if err != nil && !absent {
		logIt := c.statErr != err.Error()
		c.statErr = err.Error()
		c.mu.Unlock()
		if logIt {
			slog.Error(fmt.Sprintf("log cut: reading %s failed: %v. The cut does not run while the file cannot be read. Check the permissions of %s.", c.sentinelPath(), err, c.node.cfg.Dir))
		}
		return
	}
	c.statErr = ""
	// No sentinel to act on, because there is none or the node could not remove the one it had (stuck): the tick
	// starts the automatic pass when the node has a policy. A stuck sentinel stops only the armed cut.
	if absent || c.stuck {
		disarmed := absent && c.wasArmed
		if absent {
			c.wasArmed, c.seenMod, c.waiting = false, time.Time{}, ""
		}
		// It cannot fail: running and closed were read false under this lock hold.
		startPass := c.node.cfg.LogPolicy != nil && c.beginLocked()
		c.mu.Unlock()
		if disarmed {
			c.reportStatus(cutDisarmedLine)
		}
		if startPass {
			go func() {
				defer c.end()
				c.runPass()
			}()
		}
		return
	}
	c.wasArmed = true
	if mod := info.ModTime(); !mod.Equal(c.seenMod) {
		// A new sentinel, or a touch: the age starts again.
		c.seenMod, c.seenAt = mod, c.clock.mono()
	}
	rule := cutExpired(c.seenMod, c.clock.now(), c.seenAt, c.clock.mono())
	// The claim covers the expiry too, so no attempt starts while the sentinel is being removed. It cannot
	// fail: running and closed were read false under this lock hold.
	c.beginLocked()
	c.mu.Unlock()

	if rule != 0 {
		c.expire(rule)
		c.end()
		return
	}
	go func() {
		defer c.end()
		c.runArmed()
	}()
}

// runArmed is one attempt started on the sentinel, and what it leaves in the status file.
func (c *logCutter) runArmed() {
	outcome, line := c.node.attemptLogCut(c.node.stopCtx, cutRequest{armed: true})
	switch {
	case c.node.stopCtx.Err() != nil:
		// The node is closing: the sentinel stays, and the next start tries again.
	case outcome.Done:
		// The status first, then the sentinel: a crash between the two leaves an armed sentinel beside a done
		// line, and the next tick finds nothing below the cut point. "Once" is "at least once".
		c.reportStatus("done: " + line)
		c.forget()
		c.removeSentinel()
	case outcome.Refusal == cutDisarmed:
		c.reportStatus(cutDisarmedLine)
		c.forget()
	default:
		c.mu.Lock()
		changed := c.waiting != line
		c.waiting = line
		c.mu.Unlock()
		if changed {
			slog.Info(line)
		}
		c.reportStatus("waiting: " + line)
	}
}

// forget ends what the cutter remembers of a sentinel it is done with, so the tick that finds it gone does not
// report a disarming.
func (c *logCutter) forget() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.wasArmed, c.seenMod, c.waiting = false, time.Time{}, ""
}

// expire disarms a cut that was armed for too long, so one armed during an outage cannot fire weeks later.
func (c *logCutter) expire(rule int) {
	c.mu.Lock()
	reason := c.waiting
	c.mu.Unlock()
	if reason == "" {
		reason = "the cut never ran"
	}
	reason = strings.TrimSuffix(reason, ".")
	why := "this node has seen ring/CUT_LOG_ONCE for 24 hours"
	switch rule {
	case 1:
		why = "ring/CUT_LOG_ONCE is more than 24 hours old"
	case 2:
		why = "the modification time of ring/CUT_LOG_ONCE is more than 5 minutes ahead of this node's clock"
	}
	const rearm = "Run 'touch ring/CUT_LOG_ONCE' under the data directory to arm it again."
	c.reportStatus("expired: " + reason + ". " + rearm)
	c.forget()
	slog.Warn(fmt.Sprintf("log cut: the armed cut expired (%s) and nothing more is cut. Its last state: %s. %s", why, reason, rearm))
	c.removeSentinel()
}

// removeSentinel removes ring/CUT_LOG_ONCE and makes the removal durable. When it cannot, the node does not
// cut again in this process: a sentinel that stays would arm a second cut nobody asked for.
func (c *logCutter) removeSentinel() {
	err := c.files.remove(c.sentinelPath())
	if errors.Is(err, fs.ErrNotExist) {
		err = nil // the operator removed it first
	}
	if err == nil {
		err = c.files.syncDir(c.node.cfg.Dir)
	}
	if err == nil {
		return
	}
	c.mu.Lock()
	c.stuck = true
	c.mu.Unlock()
	slog.Error(fmt.Sprintf("log cut: removing %s failed: %v. The armed cut does not run again until the node restarts; the automatic retention goes on. Remove the file by hand and check the permissions of %s.",
		c.sentinelPath(), err, c.node.cfg.Dir))
}

// reportStatus writes the status line and logs a failure at ERROR, naming the file. The status is advice:
// nothing decides anything on it, so the caller goes on either way.
func (c *logCutter) reportStatus(line string) {
	if err := c.writeStatus(line); err != nil {
		slog.Error(fmt.Sprintf("log cut: %v. The cut itself is not affected: the file only reports its state. Check the permissions of %s.", err, c.node.cfg.Dir))
	}
}

// writeStatus replaces ring/CUT_LOG_STATUS with "<RFC 3339 time> <line>" when line differs from the last one
// written: temp file written and synced, renamed, directory synced.
func (c *logCutter) writeStatus(line string) error {
	c.statusMu.Lock()
	defer c.statusMu.Unlock()
	if line == c.status {
		return nil
	}
	dir := c.node.cfg.Dir
	temp, final := filepath.Join(dir, cutStatusTemp), filepath.Join(dir, cutStatusName)
	text := c.clock.now().UTC().Format(time.RFC3339) + " " + line + "\n"
	err := c.files.writeTemp(temp, []byte(text))
	if err == nil {
		err = c.files.rename(temp, final)
	}
	if err == nil {
		err = c.files.syncDir(dir)
	}
	if err != nil {
		return fmt.Errorf("writing %s failed: %w", final, err)
	}
	c.status = line
	return nil
}
